package com.tokengate.gateway.phase2;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.ChatCompletionResponse;
import com.tokengate.gateway.domain.GatewayCalculations;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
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
 * T2-4: Prompt response cache (tg:cache:prompt:{sha256}, TTL 600s).
 * Eligible only when temperature == 0.0, stream == false, and serialized response <= 16,384 bytes.
 * Strictly Fail-Open on Redis outage.
 */
@Component
@Profile({"phase2", "phase3", "phase4", "phase5"})
public class RedisPromptCacheService {

    private static final Logger log = LoggerFactory.getLogger(RedisPromptCacheService.class);

    static final String PROMPT_CACHE_PREFIX = "tg:cache:prompt:";
    static final int MAX_CACHEABLE_BYTES = 16_384;
    private static final Duration PROMPT_CACHE_TTL = Duration.ofSeconds(600);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final Counter hitCounter;
    private final Counter missCounter;
    private final Counter oversizeSkipCounter;

    public RedisPromptCacheService(
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.hitCounter = Counter.builder("tokengate_prompt_cache_hits_total").register(meterRegistry);
        this.missCounter = Counter.builder("tokengate_prompt_cache_misses_total").register(meterRegistry);
        this.oversizeSkipCounter = Counter.builder("tokengate_prompt_cache_skipped_oversize_total").register(meterRegistry);
    }

    public boolean isEligible(ChatCompletionRequest request) {
        return !request.isStream() && Double.compare(request.resolvedTemperature(), 0.0) == 0;
    }

    public String computeCacheKey(ChatCompletionRequest request) {
        StringBuilder canonical = new StringBuilder(256);
        canonical.append(request.model()).append('|').append(request.resolvedMaxTokens()).append('|');
        for (ChatCompletionRequest.Message msg : request.messages()) {
            canonical.append(msg.role()).append(':').append(msg.content()).append('\u001F');
        }
        return PROMPT_CACHE_PREFIX + GatewayCalculations.sha256Hex(canonical.toString());
    }

    public Optional<ChatCompletionResponse> get(String cacheKey) {
        try {
            String json = redisTemplate.opsForValue().get(cacheKey);
            if (json == null) {
                missCounter.increment();
                return Optional.empty();
            }
            ChatCompletionResponse cached = objectMapper.readValue(json, ChatCompletionResponse.class);
            hitCounter.increment();
            return Optional.of(cached);
        } catch (DataAccessException ex) {
            log.warn("Prompt cache GET failed (Fail-Open): {}", ex.getMessage());
            return Optional.empty();
        } catch (Exception ex) {
            log.warn("Failed to deserialize prompt cache entry for key={}: {}", cacheKey, ex.getMessage());
            return Optional.empty();
        }
    }

    public boolean putIfWithinSizeLimit(String cacheKey, ChatCompletionResponse response) {
        try {
            String json = objectMapper.writeValueAsString(response);
            byte[] utf8 = json.getBytes(StandardCharsets.UTF_8);
            if (utf8.length > MAX_CACHEABLE_BYTES) {
                oversizeSkipCounter.increment();
                return false;
            }
            redisTemplate.opsForValue().set(cacheKey, json, PROMPT_CACHE_TTL);
            return true;
        } catch (DataAccessException ex) {
            log.warn("Prompt cache SET failed (Fail-Open): {}", ex.getMessage());
            return false;
        } catch (Exception ex) {
            log.warn("Failed to serialize prompt cache entry: {}", ex.getMessage());
            return false;
        }
    }
}
