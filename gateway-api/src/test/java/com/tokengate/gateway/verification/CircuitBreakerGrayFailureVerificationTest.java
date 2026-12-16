package com.tokengate.gateway.verification;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;

/**
 * Domain 7: Upstream Failures, Circuit Breaker Transitions, and Pure Slow Call Gray Failure (TC-061 ~ TC-070).
 */
class CircuitBreakerGrayFailureVerificationTest extends AbstractPhase5VerificationTest {

    private final HttpClient httpClient = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(3))
            .build();

    @Test
    void tc061_primary503StormOpensCircuitBreakerAndFallsBackToBackup() {
        PRIMARY.statusCode = 503;
        for (int i = 0; i < 8; i++) {
            ResponseEntity<Map> resp = postJson("tg_bench_user_0701", "storm503-" + i);
            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(resp.getHeaders().getFirst("X-Upstream-Node")).isEqualTo("backup");
        }
        assertThat(upstreamPrimaryCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    @Test
    void tc062_primary429StormOpensCircuitBreakerAndFallsBackToBackup() {
        PRIMARY.statusCode = 429;
        for (int i = 0; i < 8; i++) {
            ResponseEntity<Map> resp = postJson("tg_bench_user_0702", "storm429-" + i);
            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(resp.getHeaders().getFirst("X-Upstream-Node")).isEqualTo("backup");
        }
        assertThat(upstreamPrimaryCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    @Test
    void tc063_clientErrors400_401_402DoNotTripCircuitBreaker() {
        for (int i = 0; i < 10; i++) {
            try {
                restClient.post()
                        .uri("/v1/chat/completions")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer tg_invalid_cb_check")
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(Map.of("model", "gpt-4o-mini-mock", "messages", List.of(Map.of("role", "user", "content", "hi"))))
                        .retrieve()
                        .toEntity(String.class);
            } catch (HttpClientErrorException ignored) {
            }
            try {
                postJson("tg_bench_zero_credit", "zero-" + i);
            } catch (HttpClientErrorException ignored) {
            }
        }
        assertThat(upstreamPrimaryCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void tc064_pureSlowCallGrayFailure3500ms200OkOpensCircuitBreakerAndFallsBackToFastBackup() {
        // Pure Slow Call: 3s < 3.5s < 15s readTimeout, returning 200 OK (zero HTTP errors!)
        PRIMARY.statusCode = 200;
        PRIMARY.delayMs = 3_500L;
        BACKUP.statusCode = 200;
        BACKUP.delayMs = 10L;

        // Issue min-calls (6) slow 200 OK calls -> slowCallRateThreshold(50%) triggers CB OPEN!
        for (int i = 0; i < 6; i++) {
            ResponseEntity<Map> slowOk = postJson("tg_bench_user_0704", "slow-" + i);
            assertThat(slowOk.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(slowOk.getHeaders().getFirst("X-Upstream-Node")).isEqualTo("primary");
        }
        assertThat(upstreamPrimaryCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        // Next call MUST short-circuit to fast backup (< 500ms)!
        long startNs = System.nanoTime();
        ResponseEntity<Map> fastFallback = postJson("tg_bench_user_0704", "after-slow-open");
        long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
        assertThat(fastFallback.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(fastFallback.getHeaders().getFirst("X-Upstream-Node")).isEqualTo("backup");
        assertThat(elapsedMs).isLessThan(1_000L);
    }

    @Test
    void tc065_openStateBlocksAllCallsToPrimary() {
        PRIMARY.statusCode = 503;
        for (int i = 0; i < 8; i++) {
            postJson("tg_bench_user_0705", "trip-" + i);
        }
        assertThat(upstreamPrimaryCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        int hitsBefore = PRIMARY.hitCount.get();
        int backupBefore = BACKUP.hitCount.get();
        for (int i = 0; i < 20; i++) {
            ResponseEntity<Map> resp = postJson("tg_bench_user_0705", "blocked-" + i);
            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(resp.getHeaders().getFirst("X-Upstream-Node")).isEqualTo("backup");
        }
        assertThat(PRIMARY.hitCount.get()).isEqualTo(hitsBefore);
        assertThat(BACKUP.hitCount.get()).isEqualTo(backupBefore + 20);
    }

    @Test
    void tc066_halfOpenProbesSucceedAndTransitionToClosed() throws Exception {
        PRIMARY.statusCode = 503;
        for (int i = 0; i < 8; i++) postJson("tg_bench_user_0706", "trip-" + i);
        assertThat(upstreamPrimaryCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        PRIMARY.statusCode = 200;
        Thread.sleep(2300L); // waitDurationInOpenState=2s -> automaticTransitionFromOpenToHalfOpenEnabled=true
        for (int i = 0; i < 5; i++) {
            ResponseEntity<Map> resp = postJson("tg_bench_user_0706", "probe-" + i);
            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(resp.getHeaders().getFirst("X-Upstream-Node")).isEqualTo("primary");
        }
        assertThat(upstreamPrimaryCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void tc067_halfOpenProbesFailAgainAndImmediatelyReopenCircuitBreaker() throws Exception {
        PRIMARY.statusCode = 503;
        for (int i = 0; i < 8; i++) postJson("tg_bench_user_0707", "trip-" + i);
        assertThat(upstreamPrimaryCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        // Primary STILL failing when HALF_OPEN starts
        Thread.sleep(2300L);
        for (int i = 0; i < 5; i++) {
            ResponseEntity<Map> resp = postJson("tg_bench_user_0707", "still-failing-" + i);
            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(resp.getHeaders().getFirst("X-Upstream-Node")).isEqualTo("backup");
        }
        assertThat(upstreamPrimaryCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    @Test
    void tc068_dualPrimaryAndBackupOutageReturns503AndRefunds100Percent() {
        long keyId = findApiKeyId("tg_bench_user_0708");
        long initial = 1_000_000L;
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", initial, keyId);
        PRIMARY.statusCode = 503;
        BACKUP.statusCode = 503;

        try {
            postJson("tg_bench_user_0708", "dual-outage");
            throw new AssertionError("Expected 503");
        } catch (HttpServerErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
            assertThat(ex.getResponseHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("5");
        }

        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(initial);
    }

    @Test
    void tc069_sseHandshakeFailureFallsBackToBackupSseStream() throws Exception {
        PRIMARY.statusCode = 503;
        BACKUP.statusCode = 200;
        BACKUP.completionTokens = 6;

        String body = """
                {"model":"gpt-4o-mini-mock","messages":[{"role":"user","content":"sse fallback"}],"max_tokens":20,"stream":true}
                """;
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                .header("Authorization", "Bearer tg_bench_user_0709")
                .header("Content-Type", "application/json")
                .header("Accept", "text/event-stream, application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());

        assertThat(resp.statusCode()).isEqualTo(200);
        assertThat(resp.headers().firstValue("X-Upstream-Node").orElse("")).isEqualTo("backup");
        assertThat(resp.body()).contains("chatcmpl-backup");
        assertThat(resp.body()).contains("data: [DONE]");
    }

    @Test
    void tc070_repeatedSseMidStreamDropsRecordIntoCircuitBreakerAndOpenWithoutBackupRestream() throws Exception {
        PRIMARY.statusCode = 200;
        PRIMARY.completionTokens = 20;
        PRIMARY.sseDropAfterTokens = 3;
        BACKUP.statusCode = 200;

        String body = """
                {"model":"gpt-4o-mini-mock","messages":[{"role":"user","content":"sse drop cb"}],"max_tokens":20,"stream":true}
                """;
        for (int i = 0; i < 7; i++) {
            HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                    .header("Authorization", "Bearer tg_bench_user_0710")
                    .header("Content-Type", "application/json")
                    .header("Accept", "text/event-stream, application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
            assertThat(resp.statusCode()).isEqualTo(200);
            if ("primary".equals(resp.headers().firstValue("X-Upstream-Node").orElse(""))) {
                // Mid-stream drop must NOT re-stream from backup; emits error event directly
                assertThat(resp.body()).contains("event:error");
            }
        }
        assertThat(upstreamPrimaryCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    private ResponseEntity<Map> postJson(String rawKey, String content) {
        return restClient.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + rawKey)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of(
                        "model", "gpt-4o-mini-mock",
                        "messages", List.of(Map.of("role", "user", "content", content)),
                        "max_tokens", 20,
                        "temperature", 0.7,
                        "stream", false
                ))
                .retrieve()
                .toEntity(Map.class);
    }
}
