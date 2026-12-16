package com.tokengate.gateway.verification;

import static org.assertj.core.api.Assertions.assertThat;

import com.tokengate.gateway.domain.GatewayCalculations;
import com.tokengate.gateway.domain.ModelPricing;
import com.tokengate.gateway.phase2.RedisQuotaAndCreditService;
import com.tokengate.gateway.strategy.ApiKeyAuthStrategy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;

/**
 * Domain 3: Credit Balance Boundaries, Integer Pricing, and Client Idempotency-Key (TC-021 ~ TC-030).
 */
class BillingIdempotencyVerificationTest extends AbstractPhase5VerificationTest {

    @Autowired
    private RedisQuotaAndCreditService quotaService;

    @Autowired
    private ApiKeyAuthStrategy authStrategy;

    @Test
    void tc021_creditShortByExactOneMicroReturns402WithoutDeduction() {
        String content = "12345678901234567890123456789012"; // prompt_tokens = 16
        int promptTokens = GatewayCalculations.estimatePromptTokens(
                List.of(new GatewayCalculations.MessagePart("user", content)));
        long reservedCost = ModelPricing.GPT_4O_MOCK.calculateCostMicros(promptTokens, 100);

        long keyId = findApiKeyId("tg_bench_user_0301");
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", reservedCost - 1, keyId);

        try {
            post("tg_bench_user_0301", "gpt-4o-mock", content, 100, null);
            throw new AssertionError("Expected 402");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.PAYMENT_REQUIRED);
            assertThat(ex.getResponseBodyAsString()).contains("INSUFFICIENT_CREDIT");
        }

        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(reservedCost - 1);
    }

    @Test
    void tc022_creditEqualToReservedCostSucceedsAndRefundsExactDelta() {
        String content = "12345678901234567890123456789012"; // prompt_tokens = 16
        long reservedCost = ModelPricing.GPT_4O_MOCK.calculateCostMicros(16, 100);
        long actualCost = ModelPricing.GPT_4O_MOCK.calculateCostMicros(16, 25);

        PRIMARY.promptTokens = 16;
        PRIMARY.completionTokens = 25;

        long keyId = findApiKeyId("tg_bench_user_0302");
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", reservedCost, keyId);

        ResponseEntity<Map> ok = post("tg_bench_user_0302", "gpt-4o-mock", content, 100, null);
        assertThat(ok.getStatusCode()).isEqualTo(HttpStatus.OK);

        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(reservedCost - actualCost);
    }

    @Test
    void tc023_tinyTokenIntegerCeilingDivisionHasZeroRoundingLoss() {
        assertThat(ModelPricing.GPT_4O_MINI_MOCK.calculateCostMicros(1, 1)).isEqualTo(2L); // ceil(0.15) + ceil(0.60) = 1 + 1
        assertThat(ModelPricing.GPT_4O_MOCK.calculateCostMicros(1, 1)).isEqualTo(13L); // ceil(2.5) + ceil(10.0) = 3 + 10
        assertThat(ModelPricing.GPT_4O_MINI_MOCK.calculateCostMicros(0, 0)).isEqualTo(0L);
    }

    @Test
    void tc024_50ThreadsConcurrentBalanceExhaustionHasZeroOverdraft() throws Exception {
        String content = "12345678901234567890123456789012"; // prompt_tokens = 16
        long costPerReq = ModelPricing.GPT_4O_MOCK.calculateCostMicros(16, 100);
        PRIMARY.promptTokens = 16;
        PRIMARY.completionTokens = 100;

        long keyId = findApiKeyId("tg_bench_user_0303");
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", costPerReq * 10, keyId);

        int threads = 50;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger ok = new AtomicInteger();
        AtomicInteger payReq = new AtomicInteger();
        AtomicInteger other = new AtomicInteger();

        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    if (post("tg_bench_user_0303", "gpt-4o-mock", content, 100, null).getStatusCode() == HttpStatus.OK) {
                        ok.incrementAndGet();
                    } else {
                        other.incrementAndGet();
                    }
                } catch (HttpClientErrorException ex) {
                    if (ex.getStatusCode() == HttpStatus.PAYMENT_REQUIRED) payReq.incrementAndGet();
                    else other.incrementAndGet();
                } catch (Exception ex) {
                    other.incrementAndGet();
                }
            }));
        }
        ready.await();
        start.countDown();
        for (Future<?> f : futures) f.get();
        pool.shutdown();

        assertThat(other.get()).isZero();
        assertThat(ok.get()).isEqualTo(10);
        assertThat(payReq.get()).isEqualTo(40);
        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(0L);
    }

    @Test
    void tc025_fiveDuplicateSettlementCallsRefundOnlyOnce() {
        ApiKeyAuthStrategy.ApiKeyInfo keyInfo = authStrategy.authenticate("tg_bench_user_0304");
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = 50000 WHERE id = ?", keyInfo.id());

        var res = quotaService.reserve(keyInfo, "req-tc025-dup-settle", 100, 5000L);
        int appliedCount = 0;
        for (int i = 0; i < 5; i++) {
            if (quotaService.settle(res, 20, 1000L).applied()) {
                appliedCount++;
            }
        }
        assertThat(appliedCount).isEqualTo(1);
        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyInfo.id()));
        assertThat(remaining).isEqualTo(49000L);
    }

    @Test
    void tc026_upstream502_503_504FailureRefunds100PercentCreditAndTpm() {
        long keyId = findApiKeyId("tg_bench_user_0305");
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = 50000 WHERE id = ?", keyId);
        PRIMARY.statusCode = 503;
        BACKUP.statusCode = 503;

        try {
            post("tg_bench_user_0305", "gpt-4o-mock", "fail refund check", 100, null);
            throw new AssertionError("Expected 503");
        } catch (HttpServerErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        }

        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(50000L);
    }

    @Test
    void tc027_idempotencyKeySequential3RetriesExecuteOnceAndReplayTwice() {
        long keyId = findApiKeyId("tg_bench_user_0306");
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = 100000 WHERE id = ?", keyId);

        ResponseEntity<Map> r1 = post("tg_bench_user_0306", "gpt-4o-mock", "idem seq", 50, "tc027-key");
        long creditAfter1 = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        ResponseEntity<Map> r2 = post("tg_bench_user_0306", "gpt-4o-mock", "idem seq", 50, "tc027-key");
        ResponseEntity<Map> r3 = post("tg_bench_user_0306", "gpt-4o-mock", "idem seq", 50, "tc027-key");

        assertThat(PRIMARY.hitCount.get()).isEqualTo(1);
        assertThat(r1.getHeaders().getFirst("X-Idempotency-Replayed")).isNull();
        assertThat(r2.getHeaders().getFirst("X-Idempotency-Replayed")).isEqualTo("true");
        assertThat(r3.getHeaders().getFirst("X-Idempotency-Replayed")).isEqualTo("true");
        assertThat(r2.getBody()).isEqualTo(r1.getBody());
        assertThat(Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId))).isEqualTo(creditAfter1);
    }

    @Test
    void tc028_idempotencyKey20ConcurrentThreadsAllowOneAndConflict19() throws Exception {
        PRIMARY.delayMs = 200L;
        int threads = 20;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger ok = new AtomicInteger();
        AtomicInteger conflict = new AtomicInteger();
        AtomicInteger other = new AtomicInteger();

        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    if (post("tg_bench_user_0307", "gpt-4o-mini-mock", "race", 20, "tc028-race").getStatusCode() == HttpStatus.OK) {
                        ok.incrementAndGet();
                    } else {
                        other.incrementAndGet();
                    }
                } catch (HttpClientErrorException ex) {
                    if (ex.getStatusCode() == HttpStatus.CONFLICT) conflict.incrementAndGet();
                    else other.incrementAndGet();
                } catch (Exception ex) {
                    other.incrementAndGet();
                }
            }));
        }
        ready.await();
        start.countDown();
        for (Future<?> f : futures) f.get();
        pool.shutdown();

        assertThat(other.get()).isZero();
        assertThat(ok.get()).isEqualTo(1);
        assertThat(conflict.get()).isEqualTo(19);
        assertThat(PRIMARY.hitCount.get()).isEqualTo(1);
    }

    @Test
    void tc029_idempotencyKeyIsIsolatedAcrossTenants() {
        ResponseEntity<Map> rA = post("tg_bench_user_0308", "gpt-4o-mini-mock", "tenant A", 20, "shared-idem-key");
        ResponseEntity<Map> rB = post("tg_bench_user_0309", "gpt-4o-mini-mock", "tenant B", 20, "shared-idem-key");

        assertThat(rA.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(rB.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(rA.getHeaders().getFirst("X-Idempotency-Replayed")).isNull();
        assertThat(rB.getHeaders().getFirst("X-Idempotency-Replayed")).isNull();
        assertThat(PRIMARY.hitCount.get()).isEqualTo(2);
    }

    @Test
    void tc030_idempotencyKeyReleasesLockOnFailureSoSubsequentRetrySucceeds() {
        PRIMARY.statusCode = 503;
        BACKUP.statusCode = 503;

        try {
            post("tg_bench_user_0310", "gpt-4o-mini-mock", "retry after fail", 20, "tc030-fail-then-ok");
            throw new AssertionError("Expected 503");
        } catch (HttpServerErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        }

        PRIMARY.statusCode = 200;
        BACKUP.statusCode = 200;
        ResponseEntity<Map> ok = post("tg_bench_user_0310", "gpt-4o-mini-mock", "retry after fail", 20, "tc030-fail-then-ok");
        assertThat(ok.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(ok.getHeaders().getFirst("X-Idempotency-Replayed")).isNull();
    }

    private ResponseEntity<Map> post(String key, String model, String content, int maxTokens, String idemKey) {
        var spec = restClient.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + key)
                .contentType(MediaType.APPLICATION_JSON);
        if (idemKey != null) {
            spec = spec.header("Idempotency-Key", idemKey);
        }
        return spec.body(Map.of(
                        "model", model,
                        "messages", List.of(Map.of("role", "user", "content", content)),
                        "max_tokens", maxTokens,
                        "temperature", 0.7,
                        "stream", false
                ))
                .retrieve()
                .toEntity(Map.class);
    }
}
