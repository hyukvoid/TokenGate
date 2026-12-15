package com.tokengate.gateway.phase1;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import com.tokengate.gateway.domain.GatewayCalculations;
import com.tokengate.gateway.domain.ModelPricing;
import com.tokengate.gateway.support.AbstractIntegrationTest;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

@ActiveProfiles("phase1")
class Phase1CompletionIntegrationTest extends AbstractIntegrationTest {

    private static final HttpServer MOCK_UPSTREAM;

    static {
        try {
            MOCK_UPSTREAM = HttpServer.create(new InetSocketAddress(0), 0);
            MOCK_UPSTREAM.createContext("/mock/completions", exchange -> {
                String body = """
                        {
                          "id": "chatcmpl-test-001",
                          "object": "chat.completion",
                          "created": 1765770000,
                          "model": "gpt-4o-mini-mock",
                          "choices": [
                            {
                              "index": 0,
                              "message": {"role": "assistant", "content": "Hello from mock upstream"},
                              "finish_reason": "stop"
                            }
                          ],
                          "usage": {
                            "prompt_tokens": 20,
                            "completion_tokens": 50,
                            "total_tokens": 70
                          }
                        }
                        """;
                byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, bytes.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(bytes);
                }
            });
            MOCK_UPSTREAM.start();
        } catch (IOException e) {
            throw new IllegalStateException("Failed to start mock upstream server", e);
        }
    }

    @DynamicPropertySource
    static void registerUpstreamUrl(DynamicPropertyRegistry registry) {
        registry.add("tokengate.upstream.primary-url",
                () -> "http://localhost:" + MOCK_UPSTREAM.getAddress().getPort());
    }

    @LocalServerPort
    private int port;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private RestClient client;

    @BeforeEach
    void setUp() {
        client = RestClient.create("http://localhost:" + port);
        jdbcTemplate.update("DELETE FROM usage_logs");
        jdbcTemplate.update(
                "UPDATE api_keys SET credit_balance_micros = 1000000000 WHERE key_prefix = 'tg_bench_user_0001'");
        jdbcTemplate.update(
                "UPDATE api_keys SET credit_balance_micros = 1000000000 WHERE key_prefix = 'tg_bench_low_quota'");
    }

    @Test
    void happyPathDeductsExactMicrosAndLogsUsageAndSummarizes() {
        long beforeCredit = jdbcTemplate.queryForObject(
                "SELECT credit_balance_micros FROM api_keys WHERE key_prefix = 'tg_bench_user_0001'", Long.class);

        ResponseEntity<Map> resp = client.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0001")
                .header("X-Request-Id", "req-p1-happy-001")
                .contentType(MediaType.APPLICATION_JSON)
                .body(sampleRequest("gpt-4o-mini-mock", 64))
                .retrieve()
                .toEntity(Map.class);

        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(resp.getHeaders().getFirst("X-Cache-Status")).isEqualTo("BYPASS");
        assertThat(resp.getHeaders().getFirst("X-Upstream-Node")).isEqualTo("primary");

        long expectedCost = ModelPricing.GPT_4O_MINI_MOCK.calculateCostMicros(20, 50);
        long afterCredit = jdbcTemplate.queryForObject(
                "SELECT credit_balance_micros FROM api_keys WHERE key_prefix = 'tg_bench_user_0001'", Long.class);
        assertThat(afterCredit).isEqualTo(beforeCredit - expectedCost);

        Integer logCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM usage_logs WHERE request_id = 'req-p1-happy-001' AND status = 'COMPLETED'",
                Integer.class);
        assertThat(logCount).isEqualTo(1);

        Instant from = Instant.now().minus(5, ChronoUnit.MINUTES);
        Instant to = Instant.now().plus(5, ChronoUnit.MINUTES);

        ResponseEntity<Map> summaryResp = client.get()
                .uri("/v1/usage/summary?from={from}&to={to}", from, to)
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0001")
                .retrieve()
                .toEntity(Map.class);

        assertThat(summaryResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        Map<?, ?> summary = summaryResp.getBody();
        assertThat(summary).isNotNull();
        assertThat(((Number) summary.get("total_requests")).longValue()).isEqualTo(1L);
        assertThat(((Number) summary.get("total_tokens")).longValue()).isEqualTo(70L);
        assertThat(((Number) summary.get("total_cost_micros")).longValue()).isEqualTo(expectedCost);
        assertThat(((Number) summary.get("remaining_credit_micros")).longValue()).isEqualTo(afterCredit);
    }

    @Test
    void returns401ForInvalidOrMissingApiKey() {
        try {
            client.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_non_existent_key")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(sampleRequest("gpt-4o-mini-mock", 64))
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 401");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
            assertThat(ex.getResponseBodyAsString()).contains("INVALID_API_KEY");
        }
    }

    @Test
    void returns402ForZeroCreditKey() {
        try {
            client.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_zero_credit")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(sampleRequest("gpt-4o-mini-mock", 64))
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 402");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.PAYMENT_REQUIRED);
            assertThat(ex.getResponseBodyAsString()).contains("INSUFFICIENT_CREDIT");
        }
    }

    @Test
    void returns429WhenRpmLimitExceeded() {
        for (int i = 0; i < 5; i++) {
            ResponseEntity<Map> ok = client.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_low_quota")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(sampleRequest("gpt-4o-mini-mock", 64))
                    .retrieve()
                    .toEntity(Map.class);
            assertThat(ok.getStatusCode()).isEqualTo(HttpStatus.OK);
        }

        try {
            client.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_low_quota")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(sampleRequest("gpt-4o-mini-mock", 64))
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 429");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
            assertThat(ex.getResponseHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isNotBlank();
            assertThat(ex.getResponseBodyAsString()).contains("RATE_LIMIT_EXCEEDED");
        }
    }

    @Test
    void tokenHeuristicMatchesSpecFormula() {
        int tokens = GatewayCalculations.estimatePromptTokens(List.of(
                new GatewayCalculations.MessagePart("user", "12345678") // 4 + 8 = 12 chars -> 3 + 4 + 3 = 10
        ));
        assertThat(tokens).isEqualTo(10);
    }

    private static Map<String, Object> sampleRequest(String model, int maxTokens) {
        return Map.of(
                "model", model,
                "messages", List.of(Map.of("role", "user", "content", "Explain InnoDB row locking.")),
                "max_tokens", maxTokens,
                "temperature", 0.7,
                "stream", false
        );
    }
}
