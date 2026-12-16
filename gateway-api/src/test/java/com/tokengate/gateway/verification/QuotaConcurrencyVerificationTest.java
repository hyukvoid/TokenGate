package com.tokengate.gateway.verification;

import static org.assertj.core.api.Assertions.assertThat;

import com.tokengate.gateway.api.GatewayException;
import com.tokengate.gateway.domain.ApiKeyEntity;
import com.tokengate.gateway.domain.ApiKeyRepository;
import com.tokengate.gateway.phase2.RedisApiKeyAuthStrategy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.HttpClientErrorException;

/**
 * Domain 2: RPM/TPM Quota, Concurrency, Stampede, Bulkhead, and Lua NOSCRIPT Recovery (TC-011 ~ TC-020).
 */
class QuotaConcurrencyVerificationTest extends AbstractPhase5VerificationTest {

    @Test
    void tc011_exactRpmBoundaryReturns429WithRetryAfter() {
        for (int i = 0; i < 5; i++) {
            ResponseEntity<Map> ok = postJson("tg_bench_low_quota", 16, 0.7, "rpm-" + i);
            assertThat(ok.getStatusCode()).isEqualTo(HttpStatus.OK);
        }
        try {
            postJson("tg_bench_low_quota", 16, 0.7, "rpm-overflow");
            throw new AssertionError("Expected 429");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
            assertThat(ex.getResponseBodyAsString()).contains("RATE_LIMIT_EXCEEDED");
            long retryAfter = Long.parseLong(ex.getResponseHeaders().getFirst(HttpHeaders.RETRY_AFTER));
            assertThat(retryAfter).isGreaterThanOrEqualTo(1L).isLessThanOrEqualTo(60L);
        }
    }

    @Test
    void tc012_exactTpmBoundaryBlocksReservationOverflow() {
        long keyId = findApiKeyId("tg_bench_user_0201");
        try {
            jdbcTemplate.update("UPDATE api_keys SET tpm_limit = 1000 WHERE id = ?", keyId);
            PRIMARY.promptTokens = 10;
            PRIMARY.completionTokens = 600;

            // 1st call reserves ~609 tokens -> OK
            assertThat(postJson("tg_bench_user_0201", 600, 0.7, "tpm-1").getStatusCode()).isEqualTo(HttpStatus.OK);
            // 2nd call reserves ~509 tokens (610 + 509 > 1000) -> 429
            try {
                postJson("tg_bench_user_0201", 500, 0.7, "tpm-2");
                throw new AssertionError("Expected 429 TPM exceeded");
            } catch (HttpClientErrorException ex) {
                assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
                assertThat(ex.getResponseBodyAsString()).contains("TPM limit exceeded");
            }
        } finally {
            jdbcTemplate.update("UPDATE api_keys SET tpm_limit = 5000000 WHERE id = ?", keyId);
        }
    }

    @Test
    void tc013_tpmPostSettlementRefundsUnusedTokensImmediately() {
        long keyId = findApiKeyId("tg_bench_user_0202");
        try {
            jdbcTemplate.update("UPDATE api_keys SET tpm_limit = 600 WHERE id = ?", keyId);
            PRIMARY.promptTokens = 10;
            PRIMARY.completionTokens = 50; // actual total = 60, reserved = ~510 -> refund 450!

            assertThat(postJson("tg_bench_user_0202", 500, 0.7, "settle-1").getStatusCode()).isEqualTo(HttpStatus.OK);
            // Because 450 unused tokens were refunded, next call reserving ~410 tokens MUST pass (60 + 410 <= 600)
            assertThat(postJson("tg_bench_user_0202", 400, 0.7, "settle-2").getStatusCode()).isEqualTo(HttpStatus.OK);
        } finally {
            jdbcTemplate.update("UPDATE api_keys SET tpm_limit = 5000000 WHERE id = ?", keyId);
        }
    }

    @Test
    void tc014_rpmAndTpmWindowKeysHavePositiveBoundedTtl() {
        long keyId = findApiKeyId("tg_bench_user_0203");
        assertThat(postJson("tg_bench_user_0203", 32, 0.7, "ttl-check").getStatusCode()).isEqualTo(HttpStatus.OK);

        long epochMin = Instant.now().getEpochSecond() / 60L;
        Long rpmTtl = redisTemplate.getExpire("tg:rl:rpm:" + keyId + ":" + epochMin);
        Long tpmTtl = redisTemplate.getExpire("tg:rl:tpm:" + keyId + ":" + epochMin);
        assertThat(rpmTtl).isGreaterThan(0L).isLessThanOrEqualTo(120L);
        assertThat(tpmTtl).isGreaterThan(0L).isLessThanOrEqualTo(120L);
    }

    @Test
    void tc015_100ConcurrentThreadsRpmContentionNeverExceedsLimit() throws Exception {
        long keyId = findApiKeyId("tg_bench_user_0204");
        try {
            jdbcTemplate.update("UPDATE api_keys SET rpm_limit = 20 WHERE id = ?", keyId);
            int threads = 100;
            AtomicInteger ok = new AtomicInteger();
            AtomicInteger limited = new AtomicInteger();
            AtomicInteger other = new AtomicInteger();

            runConcurrent(threads, i -> {
                try {
                    if (postJson("tg_bench_user_0204", 16, 0.7, "rpm100-" + i).getStatusCode() == HttpStatus.OK) {
                        ok.incrementAndGet();
                    } else {
                        other.incrementAndGet();
                    }
                } catch (HttpClientErrorException ex) {
                    if (ex.getStatusCode() == HttpStatus.TOO_MANY_REQUESTS) {
                        limited.incrementAndGet();
                    } else {
                        other.incrementAndGet();
                    }
                }
            });

            assertThat(other.get()).isZero();
            assertThat(ok.get()).isEqualTo(20);
            assertThat(limited.get()).isEqualTo(80);
        } finally {
            jdbcTemplate.update("UPDATE api_keys SET rpm_limit = 6000 WHERE id = ?", keyId);
        }
    }

    @Test
    void tc016_100ConcurrentThreadsTpmContentionNeverExceedsLimit() throws Exception {
        long keyId = findApiKeyId("tg_bench_user_0205");
        try {
            // prompt="hi" (2) + role="user"(4) = 6 chars -> ((6+3)/4)+4+3 = 9 prompt tokens; max_tokens=91 -> exact 100 reserved tokens
            jdbcTemplate.update("UPDATE api_keys SET rpm_limit = 1000, tpm_limit = 1000 WHERE id = ?", keyId);
            PRIMARY.promptTokens = 9;
            PRIMARY.completionTokens = 91;

            int threads = 100;
            AtomicInteger ok = new AtomicInteger();
            AtomicInteger limited = new AtomicInteger();
            AtomicInteger other = new AtomicInteger();

            runConcurrent(threads, i -> {
                try {
                    if (postJson("tg_bench_user_0205", 91, 0.7, "hi").getStatusCode() == HttpStatus.OK) {
                        ok.incrementAndGet();
                    } else {
                        other.incrementAndGet();
                    }
                } catch (HttpClientErrorException ex) {
                    if (ex.getStatusCode() == HttpStatus.TOO_MANY_REQUESTS) {
                        limited.incrementAndGet();
                    } else {
                        other.incrementAndGet();
                    }
                }
            });

            assertThat(other.get()).isZero();
            assertThat(ok.get()).isEqualTo(10);
            assertThat(limited.get()).isEqualTo(90);
        } finally {
            jdbcTemplate.update("UPDATE api_keys SET rpm_limit = 6000, tpm_limit = 5000000 WHERE id = ?", keyId);
        }
    }

    @Test
    void tc017_cacheStampedeGuardSuppressesDbQueriesUnder50ConcurrentMisses() throws Exception {
        ApiKeyRepository spyRepo = Mockito.mock(ApiKeyRepository.class);
        ApiKeyEntity mockEntity = Mockito.mock(ApiKeyEntity.class);
        Mockito.when(mockEntity.getId()).thenReturn(206L);
        Mockito.when(mockEntity.getKeyHash()).thenReturn(
                com.tokengate.gateway.domain.GatewayCalculations.sha256Hex("tg_stampede_test"));
        Mockito.when(mockEntity.getKeyPrefix()).thenReturn("tg_stampede_test");
        Mockito.when(mockEntity.getStatus()).thenReturn("ACTIVE");
        Mockito.when(mockEntity.getRpmLimit()).thenReturn(6000);
        Mockito.when(mockEntity.getTpmLimit()).thenReturn(5000000);

        AtomicInteger dbHits = new AtomicInteger(0);
        Mockito.when(spyRepo.findByKeyHash(Mockito.anyString())).thenAnswer(inv -> {
            dbHits.incrementAndGet();
            Thread.sleep(60L); // Simulate DB latency during stampede window
            return Optional.of(mockEntity);
        });

        RedisApiKeyAuthStrategy authStrategy =
                new RedisApiKeyAuthStrategy(redisTemplate, spyRepo, objectMapper);

        AtomicInteger ok = new AtomicInteger();
        runConcurrent(50, i -> {
            var info = authStrategy.authenticate("tg_stampede_test");
            if (info.id() == 206L) {
                ok.incrementAndGet();
            }
        });

        assertThat(ok.get()).isEqualTo(50);
        assertThat(dbHits.get()).isLessThanOrEqualTo(3);
    }

    @Test
    void tc018_dbFallbackBulkhead20RejectsExcessWith503UnderRedisOutage() throws Exception {
        StringRedisTemplate failingRedis = Mockito.mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        ValueOperations<String, String> failingOps = Mockito.mock(ValueOperations.class);
        Mockito.when(failingRedis.opsForValue()).thenReturn(failingOps);
        Mockito.when(failingOps.get(Mockito.anyString())).thenThrow(new QueryTimeoutException("Redis down"));

        ApiKeyRepository slowRepo = Mockito.mock(ApiKeyRepository.class);
        ApiKeyEntity entity = Mockito.mock(ApiKeyEntity.class);
        Mockito.when(entity.getId()).thenReturn(207L);
        Mockito.when(entity.getStatus()).thenReturn("ACTIVE");
        Mockito.when(slowRepo.findByKeyHash(Mockito.anyString())).thenAnswer(inv -> {
            Thread.sleep(1000L); // Longer than bulkhead 500ms acquire timeout
            return Optional.of(entity);
        });

        RedisApiKeyAuthStrategy strategy = new RedisApiKeyAuthStrategy(failingRedis, slowRepo, objectMapper);

        AtomicInteger ok = new AtomicInteger();
        AtomicInteger rejected503 = new AtomicInteger();
        runConcurrent(40, i -> {
            try {
                strategy.authenticate("tg_bulkhead_test");
                ok.incrementAndGet();
            } catch (GatewayException ex) {
                if (ex.getStatus() == HttpStatus.SERVICE_UNAVAILABLE) {
                    rejected503.incrementAndGet();
                }
            }
        });

        assertThat(ok.get()).isEqualTo(20);
        assertThat(rejected503.get()).isEqualTo(20);
    }

    @Test
    void tc019_redisScriptFlushNoscriptRecoversAutomatically() {
        // 1. Prime Lua script SHA1 cache
        assertThat(postJson("tg_bench_user_0208", 16, 0.7, "before-flush").getStatusCode()).isEqualTo(HttpStatus.OK);
        // 2. Evict all cached Lua scripts in Redis (SCRIPT FLUSH -> triggers NOSCRIPT on EVALSHA)
        redisTemplate.getConnectionFactory().getConnection().scriptingCommands().scriptFlush();
        // 3. Immediate request must recover transparently without error
        ResponseEntity<Map> after = postJson("tg_bench_user_0208", 16, 0.7, "after-flush");
        assertThat(after.getStatusCode()).isEqualTo(HttpStatus.OK);
    }

    @Test
    void tc020_promptCacheHitStillEnforcesRpmLimitAgainstDos() {
        int hits = 0;
        int misses = 0;
        int limited = 0;
        for (int i = 0; i < 10; i++) {
            try {
                ResponseEntity<Map> resp = postJson("tg_bench_low_quota", 16, 0.0, "same cacheable dos prompt");
                String cacheStatus = resp.getHeaders().getFirst("X-Cache-Status");
                if ("HIT".equals(cacheStatus)) hits++;
                else if ("MISS".equals(cacheStatus)) misses++;
            } catch (HttpClientErrorException ex) {
                if (ex.getStatusCode() == HttpStatus.TOO_MANY_REQUESTS) {
                    limited++;
                }
            }
        }
        assertThat(misses).isEqualTo(1);
        assertThat(hits).isEqualTo(4);
        assertThat(limited).isEqualTo(5);
    }

    private ResponseEntity<Map> postJson(String rawKey, int maxTokens, double temp, String content) {
        return restClient.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + rawKey)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of(
                        "model", "gpt-4o-mini-mock",
                        "messages", List.of(Map.of("role", "user", "content", content)),
                        "max_tokens", maxTokens,
                        "temperature", temp,
                        "stream", false
                ))
                .retrieve()
                .toEntity(Map.class);
    }

    private static void runConcurrent(int threads, java.util.function.IntConsumer task) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(threads);
        for (int i = 0; i < threads; i++) {
            final int idx = i;
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    task.accept(idx);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }));
        }
        ready.await();
        start.countDown();
        for (Future<?> f : futures) {
            f.get();
        }
        pool.shutdown();
    }
}
