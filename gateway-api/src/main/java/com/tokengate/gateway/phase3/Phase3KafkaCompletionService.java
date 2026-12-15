package com.tokengate.gateway.phase3;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.ChatCompletionResponse;
import com.tokengate.gateway.api.GatewayException;
import com.tokengate.gateway.common.logging.RequestIdMdcFilter;
import com.tokengate.gateway.domain.GatewayCalculations;
import com.tokengate.gateway.domain.ModelPricing;
import com.tokengate.gateway.phase2.RedisPromptCacheService;
import com.tokengate.gateway.phase2.RedisQuotaAndCreditService;
import com.tokengate.gateway.strategy.ApiKeyAuthStrategy;
import com.tokengate.gateway.strategy.GatewayCompletionService;
import com.tokengate.gateway.strategy.UpstreamClientStrategy;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.slf4j.MDC;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/**
 * Phase 3+ Completion Service:
 * - Zero MySQL writes on the request path!
 * - Redis static auth cache + Prompt Cache + Lua atomic quota/credit reserve & settle
 * - Publishes UsageEventPayload asynchronously to Kafka (llm.usage.events)
 * - Ledger persistence (usage_logs + api_keys.credit_balance_micros) is fully owned by billing-worker
 */
@Service
@Profile({"phase3", "phase4", "phase5"})
public class Phase3KafkaCompletionService implements GatewayCompletionService {

    private final ApiKeyAuthStrategy authStrategy;
    private final RedisQuotaAndCreditService quotaService;
    private final RedisPromptCacheService promptCacheService;
    private final RedisIdempotencyService idempotencyService;
    private final UpstreamClientStrategy upstreamClient;
    private final KafkaUsageEventPublisher eventPublisher;

    public Phase3KafkaCompletionService(
            ApiKeyAuthStrategy authStrategy,
            RedisQuotaAndCreditService quotaService,
            RedisPromptCacheService promptCacheService,
            RedisIdempotencyService idempotencyService,
            UpstreamClientStrategy upstreamClient,
            KafkaUsageEventPublisher eventPublisher) {
        this.authStrategy = authStrategy;
        this.quotaService = quotaService;
        this.promptCacheService = promptCacheService;
        this.idempotencyService = idempotencyService;
        this.upstreamClient = upstreamClient;
        this.eventPublisher = eventPublisher;
    }

    @Override
    public CompletionResult completeJson(
            String rawApiKey,
            String requestId,
            String idempotencyKey,
            ChatCompletionRequest request) {
        long startNanos = System.nanoTime();

        if (request.isStream()) {
            throw GatewayException.badRequest("SSE streaming (stream=true) is introduced in Phase 4");
        }

        ModelPricing pricing = ModelPricing.findByName(request.model())
                .orElseThrow(() -> GatewayException.badRequest("Unsupported model: " + request.model()));

        // 1. Redis-cached static API key authentication
        ApiKeyAuthStrategy.ApiKeyInfo keyInfo = authStrategy.authenticate(rawApiKey);
        MDC.put(RequestIdMdcFilter.MDC_API_KEY_ID, String.valueOf(keyInfo.id()));

        // 1.5. T3-6 Client Idempotency-Key deduplication (scoped per api_key_id)
        String idemRedisKey = null;
        if (idempotencyKey != null) {
            RedisIdempotencyService.AcquireOutcome outcome =
                    idempotencyService.acquireOrReplay(keyInfo.id(), idempotencyKey);
            if (outcome.replayed().isPresent()) {
                return outcome.replayed().get();
            }
            idemRedisKey = outcome.redisKey();
        }

        try {
            CompletionResult result = executeUncachedOrCached(keyInfo, pricing, requestId, request, startNanos);
            idempotencyService.storeCompleted(idemRedisKey, result);
            return result;
        } catch (RuntimeException ex) {
            idempotencyService.releaseOnFailure(idemRedisKey);
            throw ex;
        }
    }

    private CompletionResult executeUncachedOrCached(
            ApiKeyAuthStrategy.ApiKeyInfo keyInfo,
            ModelPricing pricing,
            String requestId,
            ChatCompletionRequest request,
            long startNanos) {

        // 2. Prompt Cache lookup BEFORE TPM/Credit reservation
        boolean cacheEligible = promptCacheService.isEligible(request);
        String cacheKey = cacheEligible ? promptCacheService.computeCacheKey(request) : null;

        if (cacheEligible) {
            Optional<ChatCompletionResponse> cachedOpt = promptCacheService.get(cacheKey);
            if (cachedOpt.isPresent()) {
                quotaService.consumeRpmOnly(keyInfo);
                ChatCompletionResponse cached = cachedOpt.get();
                int latencyMs = (int) ((System.nanoTime() - startNanos) / 1_000_000L);

                eventPublisher.publish(UsageEventPayload.v1(
                        requestId,
                        keyInfo.id(),
                        request.model(),
                        "CACHE_HIT",
                        cached.usage() != null ? cached.usage().promptTokens() : 0,
                        cached.usage() != null ? cached.usage().completionTokens() : 0,
                        cached.usage() != null ? cached.usage().totalTokens() : 0,
                        0L,
                        latencyMs,
                        false,
                        "cache",
                        Instant.now()
                ));
                return new CompletionResult(cached, "HIT", "cache");
            }
        }

        // 3. Atomic Lua RPM/TPM/Credit reservation
        List<GatewayCalculations.MessagePart> parts = request.messages().stream()
                .map(m -> new GatewayCalculations.MessagePart(m.role(), m.content()))
                .toList();
        int promptTokens = GatewayCalculations.estimatePromptTokens(parts);
        int maxTokens = request.resolvedMaxTokens();
        int reservedTokens = promptTokens + maxTokens;
        long reservedCostMicros = pricing.calculateCostMicros(promptTokens, maxTokens);

        RedisQuotaAndCreditService.Reservation reservation =
                quotaService.reserve(keyInfo, requestId, reservedTokens, reservedCostMicros);

        // 4. Upstream HTTP call
        UpstreamClientStrategy.UpstreamJsonResult upstream;
        try {
            upstream = upstreamClient.completeJson(requestId, request, promptTokens);
        } catch (RuntimeException ex) {
            quotaService.settle(reservation, 0, 0L);
            throw ex;
        }

        ChatCompletionResponse response = upstream.response();
        int actualPromptTokens = response.usage().promptTokens();
        int actualCompletionTokens = response.usage().completionTokens();
        int actualTotalTokens = response.usage().totalTokens();
        long actualCostMicros = pricing.calculateCostMicros(actualPromptTokens, actualCompletionTokens);

        // 5. Idempotent post-settlement in Redis
        quotaService.settle(reservation, actualTotalTokens, actualCostMicros);

        // 6. Store in Prompt Cache if eligible and <= 16KB
        if (cacheEligible) {
            promptCacheService.putIfWithinSizeLimit(cacheKey, response);
        }

        // 7. Async Kafka publish (Zero DB write on request path!)
        int latencyMs = (int) ((System.nanoTime() - startNanos) / 1_000_000L);
        eventPublisher.publish(UsageEventPayload.v1(
                requestId,
                keyInfo.id(),
                request.model(),
                "COMPLETED",
                actualPromptTokens,
                actualCompletionTokens,
                actualTotalTokens,
                actualCostMicros,
                latencyMs,
                false,
                upstream.upstreamNode(),
                Instant.now()
        ));

        return new CompletionResult(response, cacheEligible ? "MISS" : "BYPASS", upstream.upstreamNode());
    }
}
