package com.tokengate.gateway.verification;

import static org.assertj.core.api.Assertions.assertThat;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.ChatCompletionResponse;
import com.tokengate.gateway.api.GatewayException;
import com.tokengate.gateway.domain.ApiKeyRepository;
import com.tokengate.gateway.phase2.RedisApiKeyAuthStrategy;
import com.tokengate.gateway.phase2.RedisPromptCacheService;
import com.tokengate.gateway.phase2.RedisQuotaAndCreditService;
import com.tokengate.gateway.phase3.RedisIdempotencyService;
import com.tokengate.gateway.strategy.ApiKeyAuthStrategy;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Domain 4: Redis Prompt Cache Boundaries, Dedicated 16MB volatile-lru Eviction, and Fail-Open/Closed (TC-031 ~ TC-040).
 */
class RedisCacheEvictionVerificationTest extends AbstractPhase5VerificationTest {

    @Autowired
    private ApiKeyRepository apiKeyRepository;

    @Autowired
    private RedisPromptCacheService promptCacheService;

    @Test
    void tc031_promptCacheExact16384BytesIsCachedAndHit() {
        ChatCompletionResponse exact16k = buildExactSizeResponse(16_384);
        assertThat(objectMapper.writeValueAsString(exact16k).getBytes(StandardCharsets.UTF_8).length)
                .isEqualTo(16_384);

        PRIMARY.rawBodyOverride = objectMapper.writeValueAsString(exact16k);

        ResponseEntity<Map> r1 = post("tg_bench_user_0401", "gpt-4o-mini-mock", "exact-16384", 64, 0.0);
        ResponseEntity<Map> r2 = post("tg_bench_user_0401", "gpt-4o-mini-mock", "exact-16384", 64, 0.0);

        assertThat(r1.getHeaders().getFirst("X-Cache-Status")).isEqualTo("MISS");
        assertThat(r2.getHeaders().getFirst("X-Cache-Status")).isEqualTo("HIT");
        assertThat(PRIMARY.hitCount.get()).isEqualTo(1);
    }

    @Test
    void tc032_promptCache16385BytesSkipsCachingAndMissesAgain() {
        ChatCompletionResponse over16k = buildExactSizeResponse(16_385);
        assertThat(objectMapper.writeValueAsString(over16k).getBytes(StandardCharsets.UTF_8).length)
                .isEqualTo(16_385);

        PRIMARY.rawBodyOverride = objectMapper.writeValueAsString(over16k);

        ResponseEntity<Map> r1 = post("tg_bench_user_0402", "gpt-4o-mini-mock", "over-16385", 64, 0.0);
        ResponseEntity<Map> r2 = post("tg_bench_user_0402", "gpt-4o-mini-mock", "over-16385", 64, 0.0);

        assertThat(r1.getHeaders().getFirst("X-Cache-Status")).isEqualTo("MISS");
        assertThat(r2.getHeaders().getFirst("X-Cache-Status")).isEqualTo("MISS");
        assertThat(PRIMARY.hitCount.get()).isEqualTo(2);
    }

    @Test
    void tc033_nonEligibleTemperatureAndStreamBypassPromptCache() {
        ResponseEntity<Map> r1 = post("tg_bench_user_0403", "gpt-4o-mini-mock", "temp-0001", 32, 0.0001);
        ResponseEntity<Map> r2 = post("tg_bench_user_0403", "gpt-4o-mini-mock", "temp-07", 32, 0.7);

        assertThat(r1.getHeaders().getFirst("X-Cache-Status")).isEqualTo("BYPASS");
        assertThat(r2.getHeaders().getFirst("X-Cache-Status")).isEqualTo("BYPASS");
        assertThat(promptCacheService.isEligible(new ChatCompletionRequest(
                "gpt-4o-mini-mock",
                List.of(new ChatCompletionRequest.Message("user", "stream")),
                32, 0.0, true, null))).isFalse();
    }

    @Test
    void tc034_promptCacheKeyDifferentiatesModelMaxTokensAndMessageChanges() {
        ResponseEntity<Map> base = post("tg_bench_user_0404", "gpt-4o-mini-mock", "hello world", 32, 0.0);
        ResponseEntity<Map> diffModel = post("tg_bench_user_0404", "gpt-4o-mock", "hello world", 32, 0.0);
        ResponseEntity<Map> diffMax = post("tg_bench_user_0404", "gpt-4o-mini-mock", "hello world", 33, 0.0);
        ResponseEntity<Map> diffMsg = post("tg_bench_user_0404", "gpt-4o-mini-mock", "hello world!", 32, 0.0);
        ResponseEntity<Map> hitBase = post("tg_bench_user_0404", "gpt-4o-mini-mock", "hello world", 32, 0.0);

        assertThat(base.getHeaders().getFirst("X-Cache-Status")).isEqualTo("MISS");
        assertThat(diffModel.getHeaders().getFirst("X-Cache-Status")).isEqualTo("MISS");
        assertThat(diffMax.getHeaders().getFirst("X-Cache-Status")).isEqualTo("MISS");
        assertThat(diffMsg.getHeaders().getFirst("X-Cache-Status")).isEqualTo("MISS");
        assertThat(hitBase.getHeaders().getFirst("X-Cache-Status")).isEqualTo("HIT");
        assertThat(PRIMARY.hitCount.get()).isEqualTo(4);
    }

    @Test
    void tc035_dedicated16MbVolatileLruRedisEvictsPromptCacheWhilePreservingCreditAndFallbackKeys() {
        // Dedicated 16MB volatile-lru Redis container (isolated from Singleton Redis!)
        try (GenericContainer<?> tinyRedis = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
                .withExposedPorts(6379)
                .withCommand("redis-server", "--maxmemory", "16mb", "--maxmemory-policy", "volatile-lru", "--save", "")) {
            tinyRedis.start();

            LettuceConnectionFactory factory = new LettuceConnectionFactory(
                    new RedisStandaloneConfiguration(tinyRedis.getHost(), tinyRedis.getMappedPort(6379)));
            factory.afterPropertiesSet();
            try {
                StringRedisTemplate tinyTpl = new StringRedisTemplate(factory);

                // Seed 50 TTL-less critical credit keys + Kafka fallback list
                for (int i = 1; i <= 50; i++) {
                    tinyTpl.opsForValue().set("tg:apikey:credit:" + i, String.valueOf(1_000_000L + i));
                }
                for (int i = 1; i <= 20; i++) {
                    tinyTpl.opsForList().rightPush("tg:fallback:usage_events", "{\"request_id\":\"fb-" + i + "\"}");
                }

                // Flood > 24MB of 15KB TTL-bearing prompt cache entries into the 16MB Redis
                String payload15k = "P".repeat(15_000);
                for (int i = 0; i < 1800; i++) {
                    tinyTpl.opsForValue().set("tg:cache:prompt:flood-" + i, payload15k, Duration.ofSeconds(600));
                }

                // Verify evictions actually occurred under memory saturation
                Properties stats = tinyTpl.getConnectionFactory().getConnection().serverCommands().info("stats");
                long evicted = Long.parseLong(stats.getProperty("evicted_keys", "0"));
                assertThat(evicted).isGreaterThan(0L);

                // Verify 100% of TTL-less credit keys AND Kafka fallback list survived!
                for (int i = 1; i <= 50; i++) {
                    assertThat(tinyTpl.opsForValue().get("tg:apikey:credit:" + i))
                            .isEqualTo(String.valueOf(1_000_000L + i));
                }
                assertThat(tinyTpl.opsForList().size("tg:fallback:usage_events")).isEqualTo(20L);
            } finally {
                factory.destroy();
            }
        }
    }

    @Test
    void tc036_creditKeyMiss30ConcurrentHydrationNeverCorruptsBalance() throws Exception {
        long keyId = findApiKeyId("tg_bench_user_0405");
        long initialCredit = 1_000_000L;
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", initialCredit, keyId);
        redisTemplate.delete("tg:apikey:credit:" + keyId);

        PRIMARY.promptTokens = 16;
        PRIMARY.completionTokens = 20;
        long costPerReq = com.tokengate.gateway.domain.ModelPricing.GPT_4O_MINI_MOCK.calculateCostMicros(16, 20);

        int threads = 30;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger ok = new AtomicInteger();

        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            final int idx = i;
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    if (post("tg_bench_user_0405", "gpt-4o-mini-mock", "hydrate-" + idx, 20, 0.7).getStatusCode() == HttpStatus.OK) {
                        ok.incrementAndGet();
                    }
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }));
        }
        ready.await();
        start.countDown();
        for (Future<?> f : futures) f.get();
        pool.shutdown();

        assertThat(ok.get()).isEqualTo(30);
        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(initialCredit - (costPerReq * 30L));
    }

    @Test
    void tc037_redisOutageFailClosedReturns503WithRetryAfter() {
        StringRedisTemplate downRedis = brokenRedisTemplate();
        RedisQuotaAndCreditService failClosed =
                new RedisQuotaAndCreditService(downRedis, apiKeyRepository, "FAIL_CLOSED");

        ApiKeyAuthStrategy.ApiKeyInfo keyInfo = new ApiKeyAuthStrategy.ApiKeyInfo(1L, "h", "p", "ACTIVE", 100, 10000);
        try {
            failClosed.reserve(keyInfo, "req-tc037", 50, 100L);
            throw new AssertionError("Expected 503 GatewayException");
        } catch (GatewayException ex) {
            assertThat(ex.getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
            assertThat(ex.getRetryAfterSeconds()).isEqualTo(5L);
        }
    }

    @Test
    void tc038_redisOutageFailOpenBypassesQuotaAndAllowsRequest() {
        StringRedisTemplate downRedis = brokenRedisTemplate();
        RedisQuotaAndCreditService failOpen =
                new RedisQuotaAndCreditService(downRedis, apiKeyRepository, "FAIL_OPEN");

        ApiKeyAuthStrategy.ApiKeyInfo keyInfo = new ApiKeyAuthStrategy.ApiKeyInfo(1L, "h", "p", "ACTIVE", 100, 10000);
        RedisQuotaAndCreditService.Reservation res = failOpen.reserve(keyInfo, "req-tc038", 50, 100L);
        assertThat(res.bypassedByFailOpen()).isTrue();
    }

    @Test
    void tc039_redisOutagePromptCacheAndIdempotencyFailOpenGracefully() {
        StringRedisTemplate downRedis = brokenRedisTemplate();
        RedisPromptCacheService cacheSvc = new RedisPromptCacheService(downRedis, objectMapper, new SimpleMeterRegistry());
        RedisIdempotencyService idemSvc = new RedisIdempotencyService(downRedis, objectMapper);

        assertThat(cacheSvc.get("tg:cache:prompt:any")).isEmpty();
        assertThat(cacheSvc.putIfWithinSizeLimit("tg:cache:prompt:any", buildExactSizeResponse(500))).isFalse();

        RedisIdempotencyService.AcquireOutcome outcome = idemSvc.acquireOrReplay(1L, "idem-redis-down");
        assertThat(outcome.redisKey()).isNull();
        assertThat(outcome.replayed()).isEmpty();
    }

    @Test
    void tc040_redisOutageAuthFallsBackToMysqlAndRejectsUnknownKeyWith401() {
        StringRedisTemplate downRedis = brokenRedisTemplate();
        RedisApiKeyAuthStrategy authStrategy =
                new RedisApiKeyAuthStrategy(downRedis, apiKeyRepository, objectMapper);

        ApiKeyAuthStrategy.ApiKeyInfo valid = authStrategy.authenticate("tg_bench_user_0406");
        assertThat(valid.keyPrefix()).isEqualTo("tg_bench_user_0406");
        assertThat(valid.status()).isEqualTo("ACTIVE");

        try {
            authStrategy.authenticate("tg_does_not_exist_tc040");
            throw new AssertionError("Expected 401");
        } catch (GatewayException ex) {
            assertThat(ex.getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED);
        }
    }

    private ResponseEntity<Map> post(String key, String model, String content, int maxTokens, double temp) {
        return restClient.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + key)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of(
                        "model", model,
                        "messages", List.of(Map.of("role", "user", "content", content)),
                        "max_tokens", maxTokens,
                        "temperature", temp,
                        "stream", false
                ))
                .retrieve()
                .toEntity(Map.class);
    }

    private ChatCompletionResponse buildExactSizeResponse(int targetBytes) {
        ChatCompletionResponse shell = new ChatCompletionResponse(
                "chatcmpl-size", "chat.completion", 1765770000L, "gpt-4o-mini-mock",
                List.of(new ChatCompletionResponse.Choice(
                        0, new ChatCompletionResponse.Message("assistant", ""), "stop")),
                new ChatCompletionResponse.Usage(16, 20, 36));
        int overhead = objectMapper.writeValueAsString(shell).getBytes(StandardCharsets.UTF_8).length;
        int pad = Math.max(0, targetBytes - overhead);
        return new ChatCompletionResponse(
                "chatcmpl-size", "chat.completion", 1765770000L, "gpt-4o-mini-mock",
                List.of(new ChatCompletionResponse.Choice(
                        0, new ChatCompletionResponse.Message("assistant", "A".repeat(pad)), "stop")),
                new ChatCompletionResponse.Usage(16, 20, 36));
    }

    private static StringRedisTemplate brokenRedisTemplate() {
        StringRedisTemplate mock = Mockito.mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        ValueOperations<String, String> ops = Mockito.mock(ValueOperations.class);
        Mockito.when(mock.opsForValue()).thenReturn(ops);
        Mockito.when(ops.get(Mockito.anyString())).thenThrow(new QueryTimeoutException("Simulated Redis down"));
        Mockito.when(ops.setIfAbsent(Mockito.anyString(), Mockito.anyString(), Mockito.any(Duration.class)))
                .thenThrow(new QueryTimeoutException("Simulated Redis down"));
        Mockito.doThrow(new QueryTimeoutException("Simulated Redis down"))
                .when(ops).set(Mockito.anyString(), Mockito.anyString(), Mockito.any(Duration.class));
        Mockito.when(mock.execute(Mockito.any(), Mockito.anyList(), Mockito.any(Object[].class)))
                .thenThrow(new QueryTimeoutException("Simulated Redis down"));
        return mock;
    }
}
