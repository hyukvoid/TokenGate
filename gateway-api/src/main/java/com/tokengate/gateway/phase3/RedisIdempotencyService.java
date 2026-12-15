package com.tokengate.gateway.phase3;

import com.tokengate.gateway.api.ChatCompletionResponse;
import com.tokengate.gateway.api.GatewayException;
import com.tokengate.gateway.domain.GatewayCalculations;
import com.tokengate.gateway.strategy.GatewayCompletionService;
import java.time.Duration;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * T3-6: Client Idempotency-Key deduplication backed by Redis.
 * Key: tg:idem:{api_key_id}:{sha256(idempotencyKey)}
 * - In-flight state: "__IN_PROGRESS__" with SET NX EX 30 (concurrent duplicate -> 409 Conflict)
 * - Completed state: serialized CachedResult with EX 600 (replay -> 200 OK + X-Idempotency-Replayed: true, zero billing)
 * - Failure state: key deleted immediately so client can safely retry
 */
@Component
@Profile({"phase3", "phase4", "phase5"})
public class RedisIdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(RedisIdempotencyService.class);

    static final String IDEM_KEY_PREFIX = "tg:idem:";
    private static final String IN_PROGRESS = "__IN_PROGRESS__";
    private static final Duration IN_PROGRESS_TTL = Duration.ofSeconds(30);
    private static final Duration COMPLETED_TTL = Duration.ofSeconds(600);

    public record CachedResult(
            ChatCompletionResponse response,
            String cacheStatus,
            String upstreamNode
    ) {
    }

    public record AcquireOutcome(
            String redisKey,
            Optional<GatewayCompletionService.CompletionResult> replayed
    ) {
    }

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public RedisIdempotencyService(StringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
    }

    public AcquireOutcome acquireOrReplay(long apiKeyId, String idempotencyKey) {
        String redisKey = IDEM_KEY_PREFIX + apiKeyId + ":" + GatewayCalculations.sha256Hex(idempotencyKey);
        try {
            Boolean acquired = redisTemplate.opsForValue().setIfAbsent(redisKey, IN_PROGRESS, IN_PROGRESS_TTL);
            if (Boolean.TRUE.equals(acquired)) {
                return new AcquireOutcome(redisKey, Optional.empty());
            }

            String existing = redisTemplate.opsForValue().get(redisKey);
            if (existing == null) {
                // Rare race: key expired/deleted between setIfAbsent and get; try once more
                Boolean retryAcquired = redisTemplate.opsForValue().setIfAbsent(redisKey, IN_PROGRESS, IN_PROGRESS_TTL);
                if (Boolean.TRUE.equals(retryAcquired)) {
                    return new AcquireOutcome(redisKey, Optional.empty());
                }
                existing = redisTemplate.opsForValue().get(redisKey);
            }

            if (existing == null || IN_PROGRESS.equals(existing)) {
                throw GatewayException.conflict(
                        "A request with this Idempotency-Key is currently in progress");
            }

            CachedResult cached = objectMapper.readValue(existing, CachedResult.class);
            GatewayCompletionService.CompletionResult replayed = new GatewayCompletionService.CompletionResult(
                    cached.response(),
                    cached.cacheStatus(),
                    cached.upstreamNode(),
                    true
            );
            return new AcquireOutcome(redisKey, Optional.of(replayed));
        } catch (GatewayException ex) {
            throw ex;
        } catch (DataAccessException ex) {
            log.warn("Redis unavailable during Idempotency-Key check (Fail-Open): {}", ex.getMessage());
            return new AcquireOutcome(null, Optional.empty());
        } catch (Exception ex) {
            log.warn("Corrupted Idempotency-Key entry for key={}: {}", redisKey, ex.getMessage());
            return new AcquireOutcome(redisKey, Optional.empty());
        }
    }

    public void storeCompleted(String redisKey, GatewayCompletionService.CompletionResult result) {
        if (redisKey == null) {
            return;
        }
        try {
            String json = objectMapper.writeValueAsString(
                    new CachedResult(result.response(), result.cacheStatus(), result.upstreamNode()));
            redisTemplate.opsForValue().set(redisKey, json, COMPLETED_TTL);
        } catch (Exception ex) {
            log.warn("Failed to store completed Idempotency-Key result for {}: {}", redisKey, ex.getMessage());
        }
    }

    public void releaseOnFailure(String redisKey) {
        if (redisKey == null) {
            return;
        }
        try {
            redisTemplate.delete(redisKey);
        } catch (Exception ex) {
            log.warn("Failed to release Idempotency-Key {} on failure: {}", redisKey, ex.getMessage());
        }
    }
}
