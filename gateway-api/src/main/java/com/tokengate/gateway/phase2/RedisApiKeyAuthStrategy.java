package com.tokengate.gateway.phase2;

import com.tokengate.gateway.api.GatewayException;
import com.tokengate.gateway.domain.ApiKeyEntity;
import com.tokengate.gateway.domain.ApiKeyRepository;
import com.tokengate.gateway.domain.GatewayCalculations;
import com.tokengate.gateway.strategy.ApiKeyAuthStrategy;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * T2-1: Static API key metadata cache (tg:apikey:meta:{key_hash}) with:
 * - Jittered TTL (300s + 0~30s) and negative caching ("__NULL__", 30s)
 * - Cache Stampede protection (SET NX PX 3000 single-flight lock + 50ms x 3 retries)
 * - DB Fallback guarded by Semaphore(20) Bulkhead when Redis is unavailable or lock contention times out
 */
@Component
@Profile({"phase2", "phase3", "phase4", "phase5"})
public class RedisApiKeyAuthStrategy implements ApiKeyAuthStrategy {

    private static final Logger log = LoggerFactory.getLogger(RedisApiKeyAuthStrategy.class);

    static final String META_KEY_PREFIX = "tg:apikey:meta:";
    static final String CREDIT_KEY_PREFIX = "tg:apikey:credit:";
    private static final String LOCK_KEY_PREFIX = "tg:lock:hydrate:meta:";
    private static final String NULL_SENTINEL = "__NULL__";

    private static final long BASE_META_TTL_SEC = 300L;
    private static final int META_TTL_JITTER_SEC = 30;
    private static final long NULL_TTL_SEC = 30L;
    private static final long LOCK_TTL_MS = 3000L;
    private static final int STAMPEDE_MAX_RETRIES = 3;
    private static final long STAMPEDE_RETRY_SLEEP_MS = 50L;

    private final StringRedisTemplate redisTemplate;
    private final ApiKeyRepository apiKeyRepository;
    private final ObjectMapper objectMapper;
    private final DefaultRedisScript<Long> releaseLockScript;
    private final Semaphore dbFallbackBulkhead = new Semaphore(20);

    public RedisApiKeyAuthStrategy(
            StringRedisTemplate redisTemplate,
            ApiKeyRepository apiKeyRepository,
            ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.apiKeyRepository = apiKeyRepository;
        this.objectMapper = objectMapper;
        this.releaseLockScript = new DefaultRedisScript<>();
        this.releaseLockScript.setLocation(new ClassPathResource("redis/release_lock.lua"));
        this.releaseLockScript.setResultType(Long.class);
    }

    @Override
    public ApiKeyInfo authenticate(String rawApiKey) {
        if (rawApiKey == null || rawApiKey.isBlank()) {
            throw GatewayException.unauthorized("Missing API key");
        }
        String keyHash = GatewayCalculations.sha256Hex(rawApiKey);
        String metaKey = META_KEY_PREFIX + keyHash;

        try {
            String cached = redisTemplate.opsForValue().get(metaKey);
            if (cached != null) {
                return parseAndValidate(cached);
            }
            return hydrateWithStampedeGuard(keyHash, metaKey);
        } catch (DataAccessException ex) {
            log.warn("Redis unavailable during API key auth; falling back to MySQL with bulkhead: {}", ex.getMessage());
            return loadFromDbWithBulkhead(keyHash);
        }
    }

    @Override
    public long getRemainingCreditMicros(long apiKeyId) {
        try {
            String val = redisTemplate.opsForValue().get(CREDIT_KEY_PREFIX + apiKeyId);
            if (val != null) {
                return Long.parseLong(val);
            }
        } catch (DataAccessException | NumberFormatException ex) {
            log.warn("Redis credit read failed for api_key_id={}, falling back to MySQL", apiKeyId);
        }
        return apiKeyRepository.findById(apiKeyId)
                .map(ApiKeyEntity::getCreditBalanceMicros)
                .orElse(0L);
    }

    private ApiKeyInfo hydrateWithStampedeGuard(String keyHash, String metaKey) {
        String lockKey = LOCK_KEY_PREFIX + keyHash;
        String token = UUID.randomUUID().toString();

        Boolean acquired = redisTemplate.opsForValue()
                .setIfAbsent(lockKey, token, Duration.ofMillis(LOCK_TTL_MS));

        if (Boolean.TRUE.equals(acquired)) {
            try {
                // Double-check after acquiring lock
                String cached = redisTemplate.opsForValue().get(metaKey);
                if (cached != null) {
                    return parseAndValidate(cached);
                }
                Optional<ApiKeyEntity> entityOpt = apiKeyRepository.findByKeyHash(keyHash);
                if (entityOpt.isEmpty()) {
                    redisTemplate.opsForValue().set(metaKey, NULL_SENTINEL, Duration.ofSeconds(NULL_TTL_SEC));
                    throw GatewayException.unauthorized("Invalid API key");
                }
                ApiKeyInfo info = toInfo(entityOpt.get());
                long ttl = BASE_META_TTL_SEC + ThreadLocalRandom.current().nextInt(META_TTL_JITTER_SEC + 1);
                redisTemplate.opsForValue().set(metaKey, serialize(info), Duration.ofSeconds(ttl));
                return validateActive(info);
            } finally {
                try {
                    redisTemplate.execute(releaseLockScript, List.of(lockKey), token);
                } catch (DataAccessException ignored) {
                    // Lock expires naturally in 3s
                }
            }
        }

        // Wait & retry for single-flight winner to populate cache
        for (int attempt = 0; attempt < STAMPEDE_MAX_RETRIES; attempt++) {
            try {
                Thread.sleep(STAMPEDE_RETRY_SLEEP_MS);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
            String cached = redisTemplate.opsForValue().get(metaKey);
            if (cached != null) {
                return parseAndValidate(cached);
            }
        }

        // Final fallback guarded by Bulkhead(20)
        return loadFromDbWithBulkhead(keyHash);
    }

    private ApiKeyInfo loadFromDbWithBulkhead(String keyHash) {
        boolean acquired = false;
        try {
            acquired = dbFallbackBulkhead.tryAcquire(500, TimeUnit.MILLISECONDS);
            if (!acquired) {
                throw GatewayException.serviceUnavailable("Auth DB fallback bulkhead saturated", 5L);
            }
            ApiKeyEntity entity = apiKeyRepository.findByKeyHash(keyHash)
                    .orElseThrow(() -> GatewayException.unauthorized("Invalid API key"));
            return validateActive(toInfo(entity));
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw GatewayException.serviceUnavailable("Auth fallback interrupted", 5L);
        } finally {
            if (acquired) {
                dbFallbackBulkhead.release();
            }
        }
    }

    private ApiKeyInfo parseAndValidate(String cached) {
        if (NULL_SENTINEL.equals(cached)) {
            throw GatewayException.unauthorized("Invalid API key");
        }
        try {
            ApiKeyInfo info = objectMapper.readValue(cached, ApiKeyInfo.class);
            return validateActive(info);
        } catch (Exception ex) {
            throw GatewayException.unauthorized("Corrupted API key metadata cache");
        }
    }

    private static ApiKeyInfo validateActive(ApiKeyInfo info) {
        if (!"ACTIVE".equals(info.status())) {
            throw GatewayException.unauthorized("API key is not active");
        }
        return info;
    }

    private static ApiKeyInfo toInfo(ApiKeyEntity e) {
        return new ApiKeyInfo(
                e.getId(),
                e.getKeyHash(),
                e.getKeyPrefix(),
                e.getStatus(),
                e.getRpmLimit(),
                e.getTpmLimit()
        );
    }

    private String serialize(ApiKeyInfo info) {
        return objectMapper.writeValueAsString(info);
    }
}
