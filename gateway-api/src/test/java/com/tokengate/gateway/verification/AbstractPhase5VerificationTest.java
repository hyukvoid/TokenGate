package com.tokengate.gateway.verification;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.tokengate.gateway.phase3.KafkaTopicConfig;
import com.tokengate.gateway.support.AbstractIntegrationTest;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Shared Testcontainers + controllable Primary/Backup Mock Upstream base for Tier 1 Verification (TC-001 ~ TC-070).
 */
@ActiveProfiles({"phase5", "thread-virtual"})
@TestPropertySource(properties = {
        "tokengate.cb.wait-open-seconds=2",
        "tokengate.cb.sliding-window-size=10",
        "tokengate.cb.min-calls=6"
})
public abstract class AbstractPhase5VerificationTest extends AbstractIntegrationTest {

    public static final class UpstreamBehavior {
        public volatile int statusCode = 200;
        public volatile long delayMs = 0L;
        public volatile int completionTokens = 20;
        public volatile int promptTokens = 16;
        public volatile String customContent = null;
        public volatile String rawBodyOverride = null;
        public volatile long sseTokenIntervalMs = 5L;
        public volatile int sseDropAfterTokens = -1;
        public volatile boolean sseOmitDone = false;
        public volatile long sseFirstChunkDelayMs = 0L;
        public volatile long ssePauseAfterFirstChunkMs = 0L;
        public final AtomicInteger hitCount = new AtomicInteger(0);

        public void reset() {
            statusCode = 200;
            delayMs = 0L;
            completionTokens = 20;
            promptTokens = 16;
            customContent = null;
            rawBodyOverride = null;
            sseTokenIntervalMs = 5L;
            sseDropAfterTokens = -1;
            sseOmitDone = false;
            sseFirstChunkDelayMs = 0L;
            ssePauseAfterFirstChunkMs = 0L;
            hitCount.set(0);
        }
    }

    protected static final UpstreamBehavior PRIMARY = new UpstreamBehavior();
    protected static final UpstreamBehavior BACKUP = new UpstreamBehavior();

    private static final HttpServer PRIMARY_SERVER;
    private static final HttpServer BACKUP_SERVER;

    static {
        try {
            PRIMARY_SERVER = createMockServer(PRIMARY, "primary");
            BACKUP_SERVER = createMockServer(BACKUP, "backup");
        } catch (IOException e) {
            throw new IllegalStateException("Failed to start Tier 1 verification mock servers", e);
        }
    }

    private static HttpServer createMockServer(UpstreamBehavior cfg, String nodeName) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/mock/completions", exchange -> handleMock(exchange, cfg, nodeName));
        server.start();
        return server;
    }

    private static void handleMock(HttpExchange exchange, UpstreamBehavior cfg, String nodeName) throws IOException {
        cfg.hitCount.incrementAndGet();
        String reqBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        boolean isStream = reqBody.contains("\"stream\":true");

        if (cfg.delayMs > 0) {
            try {
                Thread.sleep(cfg.delayMs);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            }
        }

        if (cfg.statusCode != 200) {
            byte[] err = ("{\"error\":{\"code\":\"MOCK_ERR_" + cfg.statusCode + "\"}}")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(cfg.statusCode, err.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(err);
            }
            return;
        }

        if (!isStream) {
            String body;
            if (cfg.rawBodyOverride != null) {
                body = cfg.rawBodyOverride;
            } else {
                String content = cfg.customContent != null ? cfg.customContent : ("ok-" + nodeName);
                int pt = cfg.promptTokens;
                int ct = cfg.completionTokens;
                body = """
                        {
                          "id": "chatcmpl-%s",
                          "object": "chat.completion",
                          "created": 1765770000,
                          "model": "gpt-4o-mini-mock",
                          "choices": [
                            {
                              "index": 0,
                              "message": {"role": "assistant", "content": "%s"},
                              "finish_reason": "stop"
                            }
                          ],
                          "usage": {"prompt_tokens": %d, "completion_tokens": %d, "total_tokens": %d}
                        }
                        """.formatted(nodeName, content, pt, ct, pt + ct);
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
            return;
        }

        // SSE streaming mode
        exchange.getResponseHeaders().add("Content-Type", "text/event-stream; charset=UTF-8");
        exchange.sendResponseHeaders(200, 0);
        try (OutputStream os = exchange.getResponseBody()) {
            if (cfg.sseFirstChunkDelayMs > 0) {
                Thread.sleep(cfg.sseFirstChunkDelayMs);
            }
            int tokens = cfg.completionTokens;
            for (int i = 0; i < tokens; i++) {
                if (cfg.sseDropAfterTokens > 0 && i >= cfg.sseDropAfterTokens) {
                    return; // Abrupt mid-stream close without [DONE]
                }
                String chunk = """
                        data: {"id":"chatcmpl-%s","object":"chat.completion.chunk","created":1765770000,"model":"gpt-4o-mini-mock","choices":[{"index":0,"delta":{"content":"t%d "}}]}

                        """.formatted(nodeName, i);
                os.write(chunk.getBytes(StandardCharsets.UTF_8));
                os.flush();
                if (i == 0 && cfg.ssePauseAfterFirstChunkMs > 0) {
                    Thread.sleep(cfg.ssePauseAfterFirstChunkMs);
                } else if (cfg.sseTokenIntervalMs > 0) {
                    Thread.sleep(cfg.sseTokenIntervalMs);
                }
            }
            if (!cfg.sseOmitDone) {
                String finalChunk = """
                        data: {"id":"chatcmpl-%s","object":"chat.completion.chunk","created":1765770000,"model":"gpt-4o-mini-mock","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d}}

                        data: [DONE]

                        """.formatted(nodeName, cfg.promptTokens, tokens, cfg.promptTokens + tokens);
                os.write(finalChunk.getBytes(StandardCharsets.UTF_8));
                os.flush();
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        } catch (IOException ignored) {
            // Client aborted cleanly
        }
    }

    @DynamicPropertySource
    static void registerVerificationUrls(DynamicPropertyRegistry registry) {
        registry.add("tokengate.upstream.primary-url",
                () -> "http://localhost:" + PRIMARY_SERVER.getAddress().getPort());
        registry.add("tokengate.upstream.backup-url",
                () -> "http://localhost:" + BACKUP_SERVER.getAddress().getPort());
    }

    @LocalServerPort
    protected int port;

    @Value("${spring.kafka.bootstrap-servers}")
    protected String bootstrapServers;

    @Autowired
    protected JdbcTemplate jdbcTemplate;

    @Autowired
    protected StringRedisTemplate redisTemplate;

    @Autowired
    protected CircuitBreaker upstreamPrimaryCircuitBreaker;

    @Autowired
    protected ObjectMapper objectMapper;

    protected RestClient restClient;

    @BeforeEach
    void resetVerificationState() {
        PRIMARY.reset();
        BACKUP.reset();
        upstreamPrimaryCircuitBreaker.reset();
        restClient = RestClient.create("http://localhost:" + port);
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushDb();
    }

    protected long findApiKeyId(String keyPrefix) {
        return jdbcTemplate.queryForObject(
                "SELECT id FROM api_keys WHERE key_prefix = ?", Long.class, keyPrefix);
    }

    protected List<ConsumerRecord<String, String>> pollKafkaRecordsMatching(
            String substring, int expectedMin, long timeoutMs) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "verify-t1-" + System.nanoTime());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        List<ConsumerRecord<String, String>> matched = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(KafkaTopicConfig.USAGE_EVENTS_TOPIC));
            long deadline = System.currentTimeMillis() + timeoutMs;
            while (System.currentTimeMillis() < deadline && matched.size() < expectedMin) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                for (ConsumerRecord<String, String> rec : records) {
                    if (rec.value() != null && rec.value().contains(substring)) {
                        matched.add(rec);
                    }
                }
            }
        }
        return matched;
    }

    protected JsonNode pollSingleKafkaEvent(String requestId, long timeoutMs) {
        List<ConsumerRecord<String, String>> list = pollKafkaRecordsMatching(requestId, 1, timeoutMs);
        if (list.isEmpty()) {
            return null;
        }
        return objectMapper.readTree(list.get(0).value());
    }
}
