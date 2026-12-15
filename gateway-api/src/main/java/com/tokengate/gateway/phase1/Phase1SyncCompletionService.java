package com.tokengate.gateway.phase1;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.ChatCompletionResponse;
import com.tokengate.gateway.api.GatewayException;
import com.tokengate.gateway.common.logging.RequestIdMdcFilter;
import com.tokengate.gateway.domain.ApiKeyEntity;
import com.tokengate.gateway.domain.ApiKeyRepository;
import com.tokengate.gateway.domain.GatewayCalculations;
import com.tokengate.gateway.domain.ModelPricing;
import com.tokengate.gateway.domain.UsageLogEntity;
import com.tokengate.gateway.domain.UsageLogRepository;
import com.tokengate.gateway.strategy.GatewayCompletionService;
import com.tokengate.gateway.strategy.UpstreamClientStrategy;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import org.slf4j.MDC;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Phase 1 Baseline (Intentionally Synchronous RDB / Pessimistic Row Lock):
 * - No cache, no @Async, no Kafka.
 * - Acquires SELECT ... FOR UPDATE on api_keys and holds the DB connection + InnoDB row lock
 *   across RPM/TPM aggregation, balance check, synchronous mock-llm HTTP call, balance deduction,
 *   and single-row usage_logs INSERT.
 */
@Service
@Profile({"phase1", "default"})
public class Phase1SyncCompletionService implements GatewayCompletionService {

    private final ApiKeyRepository apiKeyRepository;
    private final UsageLogRepository usageLogRepository;
    private final UpstreamClientStrategy upstreamClient;

    public Phase1SyncCompletionService(
            ApiKeyRepository apiKeyRepository,
            UsageLogRepository usageLogRepository,
            UpstreamClientStrategy upstreamClient) {
        this.apiKeyRepository = apiKeyRepository;
        this.usageLogRepository = usageLogRepository;
        this.upstreamClient = upstreamClient;
    }

    @Override
    @Transactional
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

        if (rawApiKey == null || rawApiKey.isBlank()) {
            throw GatewayException.unauthorized("Missing API key");
        }

        // 1. Synchronous RDB lookup by key_hash (no cache)
        String keyHash = GatewayCalculations.sha256Hex(rawApiKey);
        ApiKeyEntity lookup = apiKeyRepository.findByKeyHash(keyHash)
                .orElseThrow(() -> GatewayException.unauthorized("Invalid API key"));
        if (!lookup.isActive()) {
            throw GatewayException.unauthorized("API key is not active");
        }

        MDC.put(RequestIdMdcFilter.MDC_API_KEY_ID, String.valueOf(lookup.getId()));

        // 2. Intentional Pessimistic Row Lock (SELECT ... FOR UPDATE) on api_keys
        ApiKeyEntity lockedKey = apiKeyRepository.findByIdForUpdate(lookup.getId())
                .orElseThrow(() -> GatewayException.unauthorized("Invalid API key"));

        // 3. Synchronous 1-minute window RPM/TPM aggregation on usage_logs
        List<GatewayCalculations.MessagePart> parts = request.messages().stream()
                .map(m -> new GatewayCalculations.MessagePart(m.role(), m.content()))
                .toList();
        int promptTokens = GatewayCalculations.estimatePromptTokens(parts);
        int maxTokens = request.resolvedMaxTokens();
        int estimatedTotalTokens = promptTokens + maxTokens;

        Instant oneMinuteAgo = Instant.now().minus(60, ChronoUnit.SECONDS);
        UsageLogRepository.WindowUsageProjection recent =
                usageLogRepository.aggregateRecentUsage(lockedKey.getId(), oneMinuteAgo);

        long currentRpm = recent != null ? recent.getRequestCount() : 0L;
        long currentTpm = recent != null ? recent.getTotalTokens() : 0L;
        long retryAfter = Math.max(1L, 60L - (Instant.now().getEpochSecond() % 60L));

        if (currentRpm + 1 > lockedKey.getRpmLimit()) {
            throw GatewayException.rateLimited(
                    "RPM limit exceeded for api_key_id=" + lockedKey.getId(), retryAfter);
        }
        if (currentTpm + estimatedTotalTokens > lockedKey.getTpmLimit()) {
            throw GatewayException.rateLimited(
                    "TPM limit exceeded for api_key_id=" + lockedKey.getId(), retryAfter);
        }

        // 4. Credit balance check against reserved worst-case cost
        long reservedCostMicros = pricing.calculateCostMicros(promptTokens, maxTokens);
        if (lockedKey.getCreditBalanceMicros() < reservedCostMicros) {
            throw GatewayException.insufficientCredit(
                    "Insufficient credit balance for api_key_id=" + lockedKey.getId());
        }

        // 5. Synchronous HTTP call to mock-llm while holding DB connection & row lock
        UpstreamClientStrategy.UpstreamJsonResult upstream =
                upstreamClient.completeJson(requestId, request, promptTokens);
        ChatCompletionResponse response = upstream.response();

        int actualPromptTokens = response.usage().promptTokens();
        int actualCompletionTokens = response.usage().completionTokens();
        int actualTotalTokens = response.usage().totalTokens();
        long actualCostMicros = pricing.calculateCostMicros(actualPromptTokens, actualCompletionTokens);

        // 6. Deduct balance on locked api_keys row
        lockedKey.deductCredit(actualCostMicros);
        apiKeyRepository.save(lockedKey);

        // 7. Single-row synchronous JPA INSERT into usage_logs
        int latencyMs = (int) ((System.nanoTime() - startNanos) / 1_000_000L);
        UsageLogEntity usageLog = new UsageLogEntity(
                requestId,
                lockedKey.getId(),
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
        );
        usageLogRepository.save(usageLog);

        return new CompletionResult(response, "BYPASS", upstream.upstreamNode());
    }
}
