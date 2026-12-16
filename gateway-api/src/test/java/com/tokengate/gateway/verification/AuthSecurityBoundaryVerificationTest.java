package com.tokengate.gateway.verification;

import static org.assertj.core.api.Assertions.assertThat;

import com.tokengate.gateway.common.logging.RequestIdMdcFilter;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.HttpClientErrorException;

/**
 * Domain 1: Authentication, Security, and Input Boundary Verification (TC-001 ~ TC-010).
 */
class AuthSecurityBoundaryVerificationTest extends AbstractPhase5VerificationTest {

    @Test
    void tc001_missingAuthorizationHeaderReturns401WithRequestId() {
        try {
            restClient.post()
                    .uri("/v1/chat/completions")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(validReq("hello"))
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 401");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
            assertThat(ex.getResponseBodyAsString()).contains("INVALID_API_KEY");
            assertThat(ex.getResponseHeaders().getFirst(RequestIdMdcFilter.REQUEST_ID_HEADER)).isNotBlank();
        }
    }

    @Test
    void tc002_invalidAuthSchemesAndBlankBearerReturn401() {
        for (String header : List.of("Basic dGVzdDp0ZXN0", "Bearer ", "Bearer", "Token tg_bench_user_0001")) {
            try {
                restClient.post()
                        .uri("/v1/chat/completions")
                        .header(HttpHeaders.AUTHORIZATION, header)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(validReq("hello"))
                        .retrieve()
                        .toEntity(String.class);
                throw new AssertionError("Expected 401 for header: " + header);
            } catch (HttpClientErrorException ex) {
                assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
                assertThat(ex.getResponseBodyAsString()).contains("INVALID_API_KEY");
            }
        }
    }

    @Test
    void tc003_suspendedAndRevokedApiKeysAreRejectedWith401() {
        long key1 = findApiKeyId("tg_bench_user_0101");
        long key2 = findApiKeyId("tg_bench_user_0102");
        try {
            jdbcTemplate.update("UPDATE api_keys SET status = 'SUSPENDED' WHERE id = ?", key1);
            jdbcTemplate.update("UPDATE api_keys SET status = 'REVOKED' WHERE id = ?", key2);

            for (String rawKey : List.of("tg_bench_user_0101", "tg_bench_user_0102")) {
                try {
                    restClient.post()
                            .uri("/v1/chat/completions")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + rawKey)
                            .contentType(MediaType.APPLICATION_JSON)
                            .body(validReq("status test"))
                            .retrieve()
                            .toEntity(String.class);
                    throw new AssertionError("Expected 401 for " + rawKey);
                } catch (HttpClientErrorException ex) {
                    assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
                }
            }
        } finally {
            jdbcTemplate.update("UPDATE api_keys SET status = 'ACTIVE' WHERE id IN (?, ?)", key1, key2);
        }
    }

    @Test
    void tc004_randomNonExistentKeyFloodAndNegativeCaching() {
        // 1,000 random non-existent keys -> all 401
        for (int i = 0; i < 1000; i++) {
            try {
                restClient.post()
                        .uri("/v1/chat/completions")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer tg_invalid_flood_" + i)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(validReq("flood"))
                        .retrieve()
                        .toEntity(String.class);
                throw new AssertionError("Expected 401");
            } catch (HttpClientErrorException ex) {
                assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
            }
        }

        // Same non-existent key repeated 50 times -> negative cache (__NULL__) TTL <= 30s
        String repeatedInvalid = "tg_invalid_repeat_check";
        for (int i = 0; i < 50; i++) {
            try {
                restClient.post()
                        .uri("/v1/chat/completions")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + repeatedInvalid)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(validReq("repeat"))
                        .retrieve()
                        .toEntity(String.class);
                throw new AssertionError("Expected 401");
            } catch (HttpClientErrorException ex) {
                assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
            }
        }
        String negHash = com.tokengate.gateway.domain.GatewayCalculations.sha256Hex(repeatedInvalid);
        String cachedVal = redisTemplate.opsForValue().get("tg:apikey:meta:" + negHash);
        Long ttl = redisTemplate.getExpire("tg:apikey:meta:" + negHash);
        assertThat(cachedVal).isEqualTo("__NULL__");
        assertThat(ttl).isGreaterThan(0L).isLessThanOrEqualTo(30L);
    }

    @Test
    void tc005_sqlAndRedisRespInjectionAttemptsAreSafelyBlocked() {
        redisTemplate.opsForValue().set("tg:canary:integrity", "alive");

        // 1. SQL Injection in Authorization header -> 401
        String sqlInjectKey = "' OR 1=1; DROP TABLE api_keys; --";
        try {
            restClient.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + sqlInjectKey)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(validReq("inject"))
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 401");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        }

        // 2. Redis RESP Injection (\r\nFLUSHALL\r\n) in JSON model field & prompt cache content
        try {
            restClient.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0103")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of(
                            "model", "gpt-4o-mini-mock\r\nFLUSHALL\r\n",
                            "messages", List.of(Map.of("role", "user", "content", "test\r\nFLUSHALL\r\n")),
                            "max_tokens", 16,
                            "temperature", 0.0
                    ))
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 400");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        }

        // 3. Redis RESP payload inside cacheable prompt content -> safely SHA-256 hashed, canary intact
        ResponseEntity<Map> ok = restClient.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0103")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of(
                        "model", "gpt-4o-mini-mock",
                        "messages", List.of(Map.of("role", "user", "content", "hello\r\nFLUSHALL\r\n*1\r\n$8\r\nFLUSHALL\r\n")),
                        "max_tokens", 16,
                        "temperature", 0.0
                ))
                .retrieve()
                .toEntity(Map.class);
        assertThat(ok.getStatusCode()).isEqualTo(HttpStatus.OK);

        // Verify DB table and Redis canary are 100% intact
        Integer keyCount = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM api_keys", Integer.class);
        assertThat(keyCount).isEqualTo(1002);
        assertThat(redisTemplate.opsForValue().get("tg:canary:integrity")).isEqualTo("alive");
    }

    @Test
    void tc006_requestIdAndIdempotencyKeyLengthBoundaries() {
        String longReqId = "r".repeat(65);
        ResponseEntity<Map> ok = restClient.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0103")
                .header("X-Request-Id", longReqId)
                .contentType(MediaType.APPLICATION_JSON)
                .body(validReq("req-id boundary"))
                .retrieve()
                .toEntity(Map.class);
        assertThat(ok.getStatusCode()).isEqualTo(HttpStatus.OK);
        String returnedReqId = ok.getHeaders().getFirst("X-Request-Id");
        assertThat(returnedReqId).isNotEqualTo(longReqId);
        assertThat(returnedReqId.length()).isLessThanOrEqualTo(64);

        // 129-char Idempotency-Key -> 400 INVALID_REQUEST
        try {
            restClient.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0103")
                    .header("Idempotency-Key", "k".repeat(129))
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(validReq("idem boundary"))
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 400");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
            assertThat(ex.getResponseBodyAsString()).contains("INVALID_REQUEST");
        }
    }

    @Test
    void tc007_maxTokensBoundaryValues() {
        for (int invalidMax : List.of(-1, 0, 4097)) {
            try {
                restClient.post()
                        .uri("/v1/chat/completions")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0104")
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(Map.of(
                                "model", "gpt-4o-mini-mock",
                                "messages", List.of(Map.of("role", "user", "content", "hi")),
                                "max_tokens", invalidMax
                        ))
                        .retrieve()
                        .toEntity(String.class);
                throw new AssertionError("Expected 400 for max_tokens=" + invalidMax);
            } catch (HttpClientErrorException ex) {
                assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
            }
        }

        for (int validMax : List.of(1, 4096)) {
            ResponseEntity<Map> ok = restClient.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0104")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of(
                            "model", "gpt-4o-mini-mock",
                            "messages", List.of(Map.of("role", "user", "content", "hi")),
                            "max_tokens", validMax
                    ))
                    .retrieve()
                    .toEntity(Map.class);
            assertThat(ok.getStatusCode()).isEqualTo(HttpStatus.OK);
        }
    }

    @Test
    void tc008_malformedPayloadUnsupportedModelAndWrongContentTypeReturn4xxWithoutStackTrace() {
        // Unsupported model -> 400
        try {
            restClient.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0105")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("model", "unknown-model-999", "messages", List.of(Map.of("role", "user", "content", "hi"))))
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 400");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
            assertThat(ex.getResponseBodyAsString()).doesNotContain("java.lang.");
        }

        // Empty messages -> 400
        try {
            restClient.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0105")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("model", "gpt-4o-mini-mock", "messages", List.of()))
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 400");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        }

        // Malformed JSON -> 400
        try {
            restClient.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0105")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body("{not-valid-json")
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 400");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
            assertThat(ex.getResponseBodyAsString()).doesNotContain("at com.tokengate");
        }

        // Wrong Content-Type -> 415
        try {
            restClient.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0105")
                    .contentType(MediaType.TEXT_PLAIN)
                    .body("plain text")
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 415");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.UNSUPPORTED_MEDIA_TYPE);
        }
    }

    @Test
    void tc009_hugeOneMegabytePromptIsSafelyRejectedWithoutOom() {
        String hugeContent = "A".repeat(1_000_000); // ~250,000 estimated prompt tokens
        // Use tg_bench_low_quota (tpm_limit=1000) so huge prompt is rejected deterministically with 429
        try {
            restClient.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_low_quota")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of(
                            "model", "gpt-4o-mini-mock",
                            "messages", List.of(Map.of("role", "user", "content", hugeContent)),
                            "max_tokens", 16
                    ))
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 429/402/413");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode().value()).isIn(402, 413, 429);
        }
    }

    @Test
    void tc010_usageSummaryBoundariesAndTenantIsolation() {
        Instant now = Instant.now();
        // to < from -> 400
        try {
            restClient.get()
                    .uri("/v1/usage/summary?from={f}&to={t}", now, now.minus(1, ChronoUnit.HOURS))
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0106")
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 400");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        }

        // > 31 days -> 400
        try {
            restClient.get()
                    .uri("/v1/usage/summary?from={f}&to={t}", now.minus(32, ChronoUnit.DAYS), now)
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0106")
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 400");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        }

        // Tenant isolation: insert logs for keyA and keyB, verify keyA only sees keyA
        long keyA = findApiKeyId("tg_bench_user_0106");
        long keyB = findApiKeyId("tg_bench_user_0107");
        jdbcTemplate.update("DELETE FROM usage_logs WHERE api_key_id IN (?, ?)", keyA, keyB);
        jdbcTemplate.update("""
                INSERT INTO usage_logs (request_id, api_key_id, model, status, prompt_tokens, completion_tokens, total_tokens, cost_micros, latency_ms, is_stream, upstream_node, created_at)
                VALUES (?, ?, 'gpt-4o-mini-mock', 'COMPLETED', 10, 20, 30, 100, 15, 0, 'primary', NOW(3)),
                       (?, ?, 'gpt-4o-mini-mock', 'COMPLETED', 99, 99, 198, 999, 15, 0, 'primary', NOW(3))
                """, "req-iso-a-" + UUID.randomUUID(), keyA, "req-iso-b-" + UUID.randomUUID(), keyB);

        ResponseEntity<Map> summary = restClient.get()
                .uri("/v1/usage/summary?from={f}&to={t}", now.minus(1, ChronoUnit.HOURS), now.plus(1, ChronoUnit.HOURS))
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0106")
                .retrieve()
                .toEntity(Map.class);
        assertThat(summary.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(((Number) summary.getBody().get("api_key_id")).longValue()).isEqualTo(keyA);
        assertThat(((Number) summary.getBody().get("total_requests")).longValue()).isEqualTo(1L);
        assertThat(((Number) summary.getBody().get("total_cost_micros")).longValue()).isEqualTo(100L);
    }

    private static Map<String, Object> validReq(String content) {
        return Map.of(
                "model", "gpt-4o-mini-mock",
                "messages", List.of(Map.of("role", "user", "content", content)),
                "max_tokens", 16,
                "temperature", 0.7,
                "stream", false
        );
    }
}
