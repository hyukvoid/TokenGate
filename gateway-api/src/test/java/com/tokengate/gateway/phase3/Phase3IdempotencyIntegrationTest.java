package com.tokengate.gateway.phase3;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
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
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.RestClient;

@ActiveProfiles("phase3")
class Phase3IdempotencyIntegrationTest extends AbstractIntegrationTest {

    private static final HttpServer MOCK_UPSTREAM;
    private static final AtomicInteger UPSTREAM_CALLS = new AtomicInteger(0);
    private static volatile long UPSTREAM_DELAY_MS = 0L;
    private static volatile boolean FAIL_NEXT = false;

    static {
        try {
            MOCK_UPSTREAM = HttpServer.create(new InetSocketAddress(0), 0);
            MOCK_UPSTREAM.createContext("/mock/completions", exchange -> {
                UPSTREAM_CALLS.incrementAndGet();
                if (UPSTREAM_DELAY_MS > 0) {
                    try {
                        Thread.sleep(UPSTREAM_DELAY_MS);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                }
                if (FAIL_NEXT) {
                    FAIL_NEXT = false;
                    byte[] err = "{\"error\":{\"code\":\"UPSTREAM_OVERLOADED\"}}".getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    exchange.sendResponseHeaders(503, err.length);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(err);
                    }
                    return;
                }
                String body = """
                        {
                          "id": "chatcmpl-idem-001",
                          "object": "chat.completion",
                          "created": 1765770000,
                          "model": "gpt-4o-mock",
                          "choices": [
                            {
                              "index": 0,
                              "message": {"role": "assistant", "content": "Idempotent response body"},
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

    @Autowired
    private StringRedisTemplate redisTemplate;

    private RestClient client;

    @BeforeEach
    void setUp() {
        client = RestClient.create("http://localhost:" + port);
        UPSTREAM_CALLS.set(0);
        UPSTREAM_DELAY_MS = 0L;
        FAIL_NEXT = false;
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushDb();
    }

    @Test
    void sequentialRetryWithSameIdempotencyKeyReplaysWithoutDoubleBilling() {
        Long keyId = jdbcTemplate.queryForObject(
                "SELECT id FROM api_keys WHERE key_prefix = 'tg_bench_user_0003'", Long.class);
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = 1000000 WHERE id = ?", keyId);

        ResponseEntity<Map> first = client.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0003")
                .header("Idempotency-Key", "idem-seq-001")
                .contentType(MediaType.APPLICATION_JSON)
                .body(sampleReq())
                .retrieve()
                .toEntity(Map.class);

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(first.getHeaders().getFirst("X-Idempotency-Replayed")).isNull();
        assertThat(UPSTREAM_CALLS.get()).isEqualTo(1);

        long creditAfterFirst = Long.parseLong(
                redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));

        // Client retries with the exact same Idempotency-Key
        ResponseEntity<Map> second = client.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0003")
                .header("Idempotency-Key", "idem-seq-001")
                .contentType(MediaType.APPLICATION_JSON)
                .body(sampleReq())
                .retrieve()
                .toEntity(Map.class);

        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(second.getHeaders().getFirst("X-Idempotency-Replayed")).isEqualTo("true");
        assertThat(second.getBody()).isEqualTo(first.getBody());
        assertThat(UPSTREAM_CALLS.get()).isEqualTo(1);

        long creditAfterReplay = Long.parseLong(
                redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(creditAfterReplay).isEqualTo(creditAfterFirst);
    }

    @Test
    void concurrent10ThreadsWithSameIdempotencyKeyExecuteUpstreamExactlyOnce() throws Exception {
        UPSTREAM_DELAY_MS = 200L;
        int threads = 10;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger okCount = new AtomicInteger(0);
        AtomicInteger conflictCount = new AtomicInteger(0);
        AtomicInteger otherErrors = new AtomicInteger(0);

        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    ResponseEntity<Map> resp = client.post()
                            .uri("/v1/chat/completions")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0004")
                            .header("Idempotency-Key", "idem-race-001")
                            .contentType(MediaType.APPLICATION_JSON)
                            .body(sampleReq())
                            .retrieve()
                            .toEntity(Map.class);
                    if (resp.getStatusCode() == HttpStatus.OK) {
                        okCount.incrementAndGet();
                    } else {
                        otherErrors.incrementAndGet();
                    }
                } catch (HttpClientErrorException ex) {
                    if (ex.getStatusCode() == HttpStatus.CONFLICT) {
                        conflictCount.incrementAndGet();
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
        assertThat(okCount.get()).isEqualTo(1);
        assertThat(conflictCount.get()).isEqualTo(threads - 1);
        assertThat(UPSTREAM_CALLS.get()).isEqualTo(1);
    }

    @Test
    void failedRequestReleasesIdempotencyLockSoRetrySucceeds() {
        FAIL_NEXT = true;

        try {
            client.post()
                    .uri("/v1/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0005")
                    .header("Idempotency-Key", "idem-retry-after-fail-001")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(sampleReq())
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 503");
        } catch (HttpServerErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        }

        // Retry with the exact same Idempotency-Key must succeed now
        ResponseEntity<Map> retryResp = client.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0005")
                .header("Idempotency-Key", "idem-retry-after-fail-001")
                .contentType(MediaType.APPLICATION_JSON)
                .body(sampleReq())
                .retrieve()
                .toEntity(Map.class);

        assertThat(retryResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(retryResp.getHeaders().getFirst("X-Idempotency-Replayed")).isNull();
        assertThat(UPSTREAM_CALLS.get()).isEqualTo(2);
    }

    private static Map<String, Object> sampleReq() {
        return Map.of(
                "model", "gpt-4o-mock",
                "messages", List.of(Map.of("role", "user", "content", "Idempotency check")),
                "max_tokens", 50,
                "temperature", 0.7,
                "stream", false
        );
    }
}
