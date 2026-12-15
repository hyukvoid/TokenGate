package com.tokengate.gateway.phase2;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import com.tokengate.gateway.domain.GatewayCalculations;
import com.tokengate.gateway.domain.ModelPricing;
import com.tokengate.gateway.strategy.ApiKeyAuthStrategy;
import com.tokengate.gateway.support.AbstractIntegrationTest;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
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

@ActiveProfiles("phase2")
class Phase2RedisIntegrationTest extends AbstractIntegrationTest {

    private static final HttpServer MOCK_UPSTREAM;
    private static final AtomicInteger UPSTREAM_CALLS = new AtomicInteger(0);
    private static volatile boolean RETURN_OVERSIZE = false;

    static {
        try {
            MOCK_UPSTREAM = HttpServer.create(new InetSocketAddress(0), 0);
            MOCK_UPSTREAM.createContext("/mock/completions", exchange -> {
                UPSTREAM_CALLS.incrementAndGet();
                String content = RETURN_OVERSIZE
                        ? "X".repeat(18_000)
                        : "Deterministic Redis Phase 2 response";
                String body = """
                        {
                          "id": "chatcmpl-p2-001",
                          "object": "chat.completion",
                          "created": 1765770000,
                          "model": "gpt-4o-mock",
                          "choices": [
                            {
                              "index": 0,
                              "message": {"role": "assistant", "content": "%s"},
                              "finish_reason": "stop"
                            }
                          ],
                          "usage": {
                            "prompt_tokens": 16,
                            "completion_tokens": 100,
                            "total_tokens": 116
                          }
                        }
                        """.formatted(content);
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

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private RedisQuotaAndCreditService quotaService;

    @Autowired
    private Phase2BalanceWriteBackScheduler writeBackScheduler;

    @Autowired
    private ApiKeyAuthStrategy authStrategy;

    private RestClient client;

    @BeforeEach
    void setUp() {
        client = RestClient.create("http://localhost:" + port);
        RETURN_OVERSIZE = false;
        UPSTREAM_CALLS.set(0);
        writeBackScheduler.flushNow();
        jdbcTemplate.update("DELETE FROM usage_logs");
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushDb();
    }

    @Test
    void concurrent50ThreadsNeverOverdraftCreditBalanceAndWriteBackMatches() throws Exception {
        // Compute exact cost for 1 request: prompt_tokens = 16, max_tokens = 100 on gpt-4o-mock
        // content="12345678901234567890123456789012" (32 chars) + role="user" (4 chars) = 36 -> 9 + 4 + 3 = 16
        String prompt = "12345678901234567890123456789012";
        int estimatedPrompt = GatewayCalculations.estimatePromptTokens(
                List.of(new GatewayCalculations.MessagePart("user", prompt)));
        assertThat(estimatedPrompt).isEqualTo(16);

        long costPerReq = ModelPricing.GPT_4O_MOCK.calculateCostMicros(16, 100);
        int allowedRequests = 10;
        long exactBudget = costPerReq * allowedRequests;

        Long hotKeyId = jdbcTemplate.queryForObject(
                "SELECT id FROM api_keys WHERE key_prefix = 'tg_bench_hot_01'", Long.class);
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", exactBudget, hotKeyId);

        int threads = 50;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger okCount = new AtomicInteger(0);
        AtomicInteger paymentRequiredCount = new AtomicInteger(0);
        AtomicInteger otherErrors = new AtomicInteger(0);

        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    ResponseEntity<Map> resp = client.post()
                            .uri("/v1/chat/completions")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_hot_01")
                            .contentType(MediaType.APPLICATION_JSON)
                            .body(Map.of(
                                    "model", "gpt-4o-mock",
                                    "messages", List.of(Map.of("role", "user", "content", prompt)),
                                    "max_tokens", 100,
                                    "temperature", 0.7,
                                    "stream", false
                            ))
                            .retrieve()
                            .toEntity(Map.class);
                    if (resp.getStatusCode() == HttpStatus.OK) {
                        okCount.incrementAndGet();
                    } else {
                        otherErrors.incrementAndGet();
                    }
                } catch (HttpClientErrorException ex) {
                    if (ex.getStatusCode() == HttpStatus.PAYMENT_REQUIRED) {
                        paymentRequiredCount.incrementAndGet();
                    } else {
                        otherErrors.incrementAndGet();
                    }
                } catch (Exception ex) {
                    otherErrors.incrementAndGet();
                }
            }));
        }

        ready.await();
        start.countDown();
        for (Future<?> f : futures) {
            f.get();
        }
        pool.shutdown();

        assertThat(otherErrors.get()).isZero();
        assertThat(okCount.get()).isEqualTo(allowedRequests);
        assertThat(paymentRequiredCount.get()).isEqualTo(threads - allowedRequests);

        long redisRemaining = Long.parseLong(
                redisTemplate.opsForValue().get(RedisApiKeyAuthStrategy.CREDIT_KEY_PREFIX + hotKeyId));
        assertThat(redisRemaining).isEqualTo(0L);

        // Flush Write-Back batch to MySQL and verify exact ledger consistency
        writeBackScheduler.flushNow();
        long dbRemaining = jdbcTemplate.queryForObject(
                "SELECT credit_balance_micros FROM api_keys WHERE id = ?", Long.class, hotKeyId);
        assertThat(dbRemaining).isEqualTo(0L);
    }

    @Test
    void duplicateSettlementIsIdempotentAndNeverDoubleRefunds() {
        ApiKeyAuthStrategy.ApiKeyInfo keyInfo = authStrategy.authenticate("tg_bench_user_0001");
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = 10000 WHERE id = ?", keyInfo.id());

        RedisQuotaAndCreditService.Reservation reservation =
                quotaService.reserve(keyInfo, "req-idempotent-settle-001", 200, 1000L);

        long afterReserve = Long.parseLong(
                redisTemplate.opsForValue().get(RedisApiKeyAuthStrategy.CREDIT_KEY_PREFIX + keyInfo.id()));
        assertThat(afterReserve).isEqualTo(9000L);

        // First settle: actual cost 300 -> refund 700 -> remaining 9700
        RedisQuotaAndCreditService.SettlementResult first = quotaService.settle(reservation, 80, 300L);
        assertThat(first.applied()).isTrue();
        assertThat(first.remainingCreditMicros()).isEqualTo(9700L);

        // Duplicate settle with same requestId -> MUST be ignored
        RedisQuotaAndCreditService.SettlementResult second = quotaService.settle(reservation, 80, 300L);
        assertThat(second.applied()).isFalse();

        long afterDuplicate = Long.parseLong(
                redisTemplate.opsForValue().get(RedisApiKeyAuthStrategy.CREDIT_KEY_PREFIX + keyInfo.id()));
        assertThat(afterDuplicate).isEqualTo(9700L);
    }

    @Test
    void promptCacheHitChargesZeroAndSkipsOversizePayloads() {
        jdbcTemplate.update(
                "UPDATE api_keys SET credit_balance_micros = 1000000 WHERE key_prefix = 'tg_bench_user_0002'");
        Long keyId = jdbcTemplate.queryForObject(
                "SELECT id FROM api_keys WHERE key_prefix = 'tg_bench_user_0002'", Long.class);

        Map<String, Object> cacheableReq = Map.of(
                "model", "gpt-4o-mock",
                "messages", List.of(Map.of("role", "user", "content", "Cacheable deterministic prompt")),
                "max_tokens", 100,
                "temperature", 0.0,
                "stream", false
        );

        // 1st call: MISS -> calls upstream, deducts credit, populates cache
        ResponseEntity<Map> first = client.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0002")
                .contentType(MediaType.APPLICATION_JSON)
                .body(cacheableReq)
                .retrieve()
                .toEntity(Map.class);
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(first.getHeaders().getFirst("X-Cache-Status")).isEqualTo("MISS");
        assertThat(UPSTREAM_CALLS.get()).isEqualTo(1);

        long creditAfterMiss = Long.parseLong(
                redisTemplate.opsForValue().get(RedisApiKeyAuthStrategy.CREDIT_KEY_PREFIX + keyId));

        // 2nd call: HIT -> upstream NOT called, credit unchanged, usage_logs records CACHE_HIT with cost=0
        ResponseEntity<Map> second = client.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0002")
                .contentType(MediaType.APPLICATION_JSON)
                .body(cacheableReq)
                .retrieve()
                .toEntity(Map.class);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(second.getHeaders().getFirst("X-Cache-Status")).isEqualTo("HIT");
        assertThat(second.getHeaders().getFirst("X-Upstream-Node")).isEqualTo("cache");
        assertThat(UPSTREAM_CALLS.get()).isEqualTo(1);

        long creditAfterHit = Long.parseLong(
                redisTemplate.opsForValue().get(RedisApiKeyAuthStrategy.CREDIT_KEY_PREFIX + keyId));
        assertThat(creditAfterHit).isEqualTo(creditAfterMiss);

        Integer cacheHitLogs = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM usage_logs WHERE api_key_id = ? AND status = 'CACHE_HIT' AND cost_micros = 0",
                Integer.class, keyId);
        assertThat(cacheHitLogs).isEqualTo(1);

        // 3rd & 4th call: Oversize (> 16KB) response must NOT be cached
        RETURN_OVERSIZE = true;
        Map<String, Object> oversizeReq = Map.of(
                "model", "gpt-4o-mock",
                "messages", List.of(Map.of("role", "user", "content", "Generate oversize 18KB payload")),
                "max_tokens", 100,
                "temperature", 0.0,
                "stream", false
        );

        ResponseEntity<Map> ov1 = client.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0002")
                .contentType(MediaType.APPLICATION_JSON)
                .body(oversizeReq)
                .retrieve()
                .toEntity(Map.class);
        ResponseEntity<Map> ov2 = client.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0002")
                .contentType(MediaType.APPLICATION_JSON)
                .body(oversizeReq)
                .retrieve()
                .toEntity(Map.class);

        assertThat(ov1.getHeaders().getFirst("X-Cache-Status")).isEqualTo("MISS");
        assertThat(ov2.getHeaders().getFirst("X-Cache-Status")).isEqualTo("MISS");
        assertThat(UPSTREAM_CALLS.get()).isEqualTo(3);
    }
}
