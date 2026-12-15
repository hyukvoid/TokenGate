package com.tokengate.gateway.phase5;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import com.tokengate.gateway.support.AbstractIntegrationTest;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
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
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.web.client.RestClient;

@ActiveProfiles({"phase5", "thread-virtual"})
@TestPropertySource(properties = {
        "tokengate.cb.wait-open-seconds=2",
        "tokengate.cb.sliding-window-size=10",
        "tokengate.cb.min-calls=6"
})
class Phase5CircuitBreakerIntegrationTest extends AbstractIntegrationTest {

    private static final HttpServer PRIMARY_SERVER;
    private static final HttpServer BACKUP_SERVER;
    private static final AtomicBoolean PRIMARY_FAILING = new AtomicBoolean(false);
    private static final AtomicInteger PRIMARY_HITS = new AtomicInteger(0);
    private static final AtomicInteger BACKUP_HITS = new AtomicInteger(0);

    static {
        try {
            PRIMARY_SERVER = HttpServer.create(new InetSocketAddress(0), 0);
            PRIMARY_SERVER.createContext("/mock/completions", exchange -> {
                PRIMARY_HITS.incrementAndGet();
                if (PRIMARY_FAILING.get()) {
                    byte[] err = "{\"error\":{\"code\":\"UPSTREAM_OVERLOADED\"}}".getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    exchange.sendResponseHeaders(503, err.length);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(err);
                    }
                    return;
                }
                writeOk(exchange, "primary");
            });
            PRIMARY_SERVER.start();

            BACKUP_SERVER = HttpServer.create(new InetSocketAddress(0), 0);
            BACKUP_SERVER.createContext("/mock/completions", exchange -> {
                BACKUP_HITS.incrementAndGet();
                writeOk(exchange, "backup");
            });
            BACKUP_SERVER.start();
        } catch (IOException e) {
            throw new IllegalStateException("Failed to start mock servers", e);
        }
    }

    private static void writeOk(com.sun.net.httpserver.HttpExchange exchange, String node) throws IOException {
        String body = """
                {
                  "id": "chatcmpl-%s",
                  "object": "chat.completion",
                  "created": 1765770000,
                  "model": "gpt-4o-mini-mock",
                  "choices": [
                    {
                      "index": 0,
                      "message": {"role": "assistant", "content": "ok from %s"},
                      "finish_reason": "stop"
                    }
                  ],
                  "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20}
                }
                """.formatted(node, node);
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    @DynamicPropertySource
    static void registerUpstreamUrls(DynamicPropertyRegistry registry) {
        registry.add("tokengate.upstream.primary-url",
                () -> "http://localhost:" + PRIMARY_SERVER.getAddress().getPort());
        registry.add("tokengate.upstream.backup-url",
                () -> "http://localhost:" + BACKUP_SERVER.getAddress().getPort());
    }

    @LocalServerPort
    private int port;

    @Autowired
    private CircuitBreaker upstreamPrimaryCircuitBreaker;

    @Autowired
    private StringRedisTemplate redisTemplate;

    private RestClient client;

    @BeforeEach
    void setUp() {
        client = RestClient.create("http://localhost:" + port);
        PRIMARY_FAILING.set(false);
        PRIMARY_HITS.set(0);
        BACKUP_HITS.set(0);
        upstreamPrimaryCircuitBreaker.reset();
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushDb();
    }

    @Test
    void circuitBreakerOpensOn503StormFallsBackToBackupAndAutoRecovers() throws Exception {
        // 1. Primary failing 100% -> fallback to backup keeps 200 OK, CB opens after min-calls=6
        PRIMARY_FAILING.set(true);
        for (int i = 0; i < 10; i++) {
            ResponseEntity<Map> resp = sendCompletion("storm-" + i);
            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(resp.getHeaders().getFirst("X-Upstream-Node")).isEqualTo("backup");
        }
        assertThat(upstreamPrimaryCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        // 2. While OPEN, primary is NOT called at all; requests go directly to backup
        int primaryBeforeOpen = PRIMARY_HITS.get();
        for (int i = 0; i < 5; i++) {
            ResponseEntity<Map> resp = sendCompletion("open-" + i);
            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(resp.getHeaders().getFirst("X-Upstream-Node")).isEqualTo("backup");
        }
        assertThat(PRIMARY_HITS.get()).isEqualTo(primaryBeforeOpen);

        // 3. Primary recovers -> wait 2.5s for HALF_OPEN -> 5 probes succeed -> CLOSED
        PRIMARY_FAILING.set(false);
        Thread.sleep(2500L);
        for (int i = 0; i < 6; i++) {
            ResponseEntity<Map> resp = sendCompletion("recover-" + i);
            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(resp.getHeaders().getFirst("X-Upstream-Node")).isEqualTo("primary");
        }
        assertThat(upstreamPrimaryCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    private ResponseEntity<Map> sendCompletion(String suffix) {
        return client.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0020")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of(
                        "model", "gpt-4o-mini-mock",
                        "messages", List.of(Map.of("role", "user", "content", "cb test " + suffix)),
                        "max_tokens", 32,
                        "temperature", 0.7,
                        "stream", false
                ))
                .retrieve()
                .toEntity(Map.class);
    }
}
