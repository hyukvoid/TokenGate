package com.tokengate.gateway.phase2;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.ChatCompletionResponse;
import com.tokengate.gateway.api.GatewayException;
import com.tokengate.gateway.common.logging.RequestIdMdcFilter;
import com.tokengate.gateway.domain.GatewayCalculations;
import com.tokengate.gateway.domain.ModelPricing;
import com.tokengate.gateway.domain.UsageLogEntity;
import com.tokengate.gateway.domain.UsageLogRepository;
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
 * Phase 2 Completion Service:
 * - Static API key auth via Redis cache (Stampede guard + Bulkhead DB fallback)
 * - Prompt Cache (temperature == 0, <= 16KB): checked before TPM/credit reserve; HIT consumes RPM only, cost=0
 * - Atomic Lua RPM/TPM/Credit pre-deduction & idempotent post-settlement
 * - 10s periodic Write-Back batch for api_keys.credit_balance_micros (zero Hot Key row locks on request path)
 * - Synchronous usage_logs INSERT retained in Phase 2 to isolate Phase 3 Kafka/Bulk-Insert gain
 */
@Service
@Profile("phase2")
public class Phase2RedisCompletionService implements GatewayCompletionService {

    private final ApiKeyAuthStrategy authStrategy;
    private final RedisQuotaAndCreditService quotaService;
    private final RedisPromptCacheService promptCacheService;
    private final Phase2BalanceWriteBackScheduler writeBackScheduler;
    private final UpstreamClientStrategy upstreamClient;
    private final UsageLogRepository usageLogRepository;

    public Phase2RedisCompletionService(
            ApiKeyAuthStrategy authStrategy,
            RedisQuotaAndCreditService quotaService,
            RedisPromptCacheService promptCacheService,
            Phase2BalanceWriteBackScheduler writeBackScheduler,
            UpstreamClientStrategy upstreamClient,
            UsageLogRepository usageLogRepository) {
        this.authStrategy = authStrategy;
        this.quotaService = quotaService;
        this.promptCacheService = promptCacheService;
        this.writeBackScheduler = writeBackScheduler;
        this.upstreamClient = upstreamClient;
        this.usageLogRepository = usageLogRepository;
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

        // 2. Prompt Cache lookup (temperature == 0.0 && !stream) BEFORE TPM/Credit reservation
        boolean cacheEligible = promptCacheService.isEligible(request);
        String cacheKey = cacheEligible ? promptCacheService.computeCacheKey(request) : null;

        if (cacheEligible) {
            Optional<ChatCompletionResponse> cachedOpt = promptCacheService.get(cacheKey);
            if (cachedOpt.isPresent()) {
                quotaService.consumeRpmOnly(keyInfo);
                ChatCompletionResponse cached = cachedOpt.get();
                int latencyMs = (int) ((System.nanoTime() - startNanos) / 1_000_000L);

                usageLogRepository.save(new UsageLogEntity(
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

        // 4. Upstream HTTP call (NO DB connection or lock held!)
        UpstreamClientStrategy.UpstreamJsonResult upstream;
        try {
            upstream = upstreamClient.completeJson(requestId, request, promptTokens);
        } catch (RuntimeException ex) {
            // Full refund on upstream failure
            quotaService.settle(reservation, 0, 0L);
            throw ex;
        }

        ChatCompletionResponse response = upstream.response();
        int actualPromptTokens = response.usage().promptTokens();
        int actualCompletionTokens = response.usage().completionTokens();
        int actualTotalTokens = response.usage().totalTokens();
        long actualCostMicros = pricing.calculateCostMicros(actualPromptTokens, actualCompletionTokens);

        // 5. Idempotent post-settlement in Redis + enqueue Write-Back delta for MySQL
        quotaService.settle(reservation, actualTotalTokens, actualCostMicros);
        writeBackScheduler.recordDeduction(keyInfo.id(), actualCostMicros);

        // 6. Store in Prompt Cache if eligible and <= 16KB
        if (cacheEligible) {
            promptCacheService.putIfWithinSizeLimit(cacheKey, response);
        }

        // 7. Synchronous usage_logs INSERT (retained in Phase 2 to isolate Phase 3 Kafka/Bulk gain)
        int latencyMs = (int) ((System.nanoTime() - startNanos) / 1_000_000L);
        usageLogRepository.save(new UsageLogEntity(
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
