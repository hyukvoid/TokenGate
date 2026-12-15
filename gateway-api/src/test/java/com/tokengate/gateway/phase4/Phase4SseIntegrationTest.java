package com.tokengate.gateway.phase4;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import com.tokengate.gateway.domain.ModelPricing;
import com.tokengate.gateway.phase3.KafkaTopicConfig;
import com.tokengate.gateway.support.AbstractIntegrationTest;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Executors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@ActiveProfiles({"phase4", "thread-virtual"})
class Phase4SseIntegrationTest extends AbstractIntegrationTest {

    private static final HttpServer MOCK_SSE_UPSTREAM;

    static {
        try {
            MOCK_SSE_UPSTREAM = HttpServer.create(new InetSocketAddress(0), 0);
            MOCK_SSE_UPSTREAM.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            MOCK_SSE_UPSTREAM.createContext("/mock/completions", exchange -> {
                String reqBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                boolean dropMidway = reqBody.contains("\"drop_after_tokens\":5");
                boolean slowStream = reqBody.contains("\"token_interval_ms\":60");
                int tokenCount = slowStream ? 80 : 10;

                exchange.getResponseHeaders().add("Content-Type", "text/event-stream; charset=UTF-8");
                exchange.sendResponseHeaders(200, 0);
                try (OutputStream os = exchange.getResponseBody()) {
                    for (int i = 0; i < tokenCount; i++) {
                        if (dropMidway && i == 5) {
                            // Abruptly close without [DONE]
                            return;
                        }
                        String chunk = """
                                data: {"id":"chatcmpl-sse","object":"chat.completion.chunk","created":1765770000,"model":"gpt-4o-mock","choices":[{"index":0,"delta":{"content":"tok%d "}}]}

                                """.formatted(i);
                        os.write(chunk.getBytes(StandardCharsets.UTF_8));
                        os.flush();
                        if (slowStream) {
                            Thread.sleep(60L);
                        }
                    }
                    String finalChunk = """
                            data: {"id":"chatcmpl-sse","object":"chat.completion.chunk","created":1765770000,"model":"gpt-4o-mock","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":15,"completion_tokens":%d,"total_tokens":%d}}

                            data: [DONE]

                            """.formatted(tokenCount, 15 + tokenCount);
                    os.write(finalChunk.getBytes(StandardCharsets.UTF_8));
                    os.flush();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                } catch (IOException ignored) {
                    // Client/gateway aborted upstream stream cleanly
                }
            });
            MOCK_SSE_UPSTREAM.start();
        } catch (IOException e) {
            throw new IllegalStateException("Failed to start mock SSE upstream", e);
        }
    }

    @DynamicPropertySource
    static void registerUpstreamUrl(DynamicPropertyRegistry registry) {
        registry.add("tokengate.upstream.primary-url",
                () -> "http://localhost:" + MOCK_SSE_UPSTREAM.getAddress().getPort());
    }

    @LocalServerPort
    private int port;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private SseStreamingService sseStreamingService;

    @Autowired
    private ObjectMapper objectMapper;

    private final HttpClient httpClient = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(3))
            .build();

    @BeforeEach
    void setUp() {
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushDb();
    }

    @Test
    void happyPathSseStreamsAllTokensAndSettlesActualCost() throws Exception {
        Long keyId = jdbcTemplate.queryForObject(
                "SELECT id FROM api_keys WHERE key_prefix = 'tg_bench_user_0010'", Long.class);
        long initialCredit = 1_000_000L;
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", initialCredit, keyId);

        String reqJson = """
                {
                  "model": "gpt-4o-mock",
                  "messages": [{"role": "user", "content": "Stream test"}],
                  "max_tokens": 100,
                  "stream": true
                }
                """;

        HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                .header("Authorization", "Bearer tg_bench_user_0010")
                .header("X-Request-Id", "req-sse-happy-001")
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(reqJson))
                .build();

        HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
        assertThat(resp.statusCode()).isEqualTo(200);
        assertThat(resp.headers().firstValue("Content-Type").orElse("")).contains("text/event-stream");
        assertThat(resp.body()).contains("tok0 ");
        assertThat(resp.body()).contains("tok9 ");
        assertThat(resp.body()).contains("data: [DONE]");

        awaitZeroActiveConnections();

        long expectedCost = ModelPricing.GPT_4O_MOCK.calculateCostMicros(15, 10);
        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(initialCredit - expectedCost);

        JsonNode event = pollKafkaEvent("req-sse-happy-001");
        assertThat(event).isNotNull();
        assertThat(event.get("status").asString()).isEqualTo("COMPLETED");
        assertThat(event.get("is_stream").asBoolean()).isTrue();
        assertThat(event.get("completion_tokens").asInt()).isEqualTo(10);
        assertThat(event.get("cost_micros").asLong()).isEqualTo(expectedCost);
    }

    @Test
    void clientEarlyDisconnectCancelsUpstreamAndRefundsUnusedReservation() throws Exception {
        Long keyId = jdbcTemplate.queryForObject(
                "SELECT id FROM api_keys WHERE key_prefix = 'tg_bench_user_0011'", Long.class);
        long initialCredit = 1_000_000L;
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", initialCredit, keyId);

        String reqJson = """
                {
                  "model": "gpt-4o-mock",
                  "messages": [{"role": "user", "content": "Slow stream disconnect test"}],
                  "max_tokens": 200,
                  "stream": true,
                  "mock_options": {"token_interval_ms": 60}
                }
                """;

        HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                .header("Authorization", "Bearer tg_bench_user_0011")
                .header("X-Request-Id", "req-sse-cancel-001")
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(reqJson))
                .build();

        HttpResponse<InputStream> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(resp.statusCode()).isEqualTo(200);

        // Read 4 chunks and abruptly close socket
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
            int dataLines = 0;
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.startsWith("data:")) {
                    dataLines++;
                    if (dataLines >= 4) {
                        break;
                    }
                }
            }
        }

        awaitZeroActiveConnections();

        JsonNode event = pollKafkaEvent("req-sse-cancel-001");
        assertThat(event).isNotNull();
        assertThat(event.get("status").asString()).isEqualTo("CANCELLED");
        assertThat(event.get("is_stream").asBoolean()).isTrue();
        int billedCompletionTokens = event.get("completion_tokens").asInt();
        long billedCost = event.get("cost_micros").asLong();
        assertThat(billedCompletionTokens).isLessThan(80);

        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(initialCredit - billedCost);
    }

    @Test
    void upstreamMidStreamDropEmitsErrorEventAndRefunds100Percent() throws Exception {
        Long keyId = jdbcTemplate.queryForObject(
                "SELECT id FROM api_keys WHERE key_prefix = 'tg_bench_user_0012'", Long.class);
        long initialCredit = 1_000_000L;
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = ? WHERE id = ?", initialCredit, keyId);

        String reqJson = """
                {
                  "model": "gpt-4o-mock",
                  "messages": [{"role": "user", "content": "Drop mid stream test"}],
                  "max_tokens": 100,
                  "stream": true,
                  "mock_options": {"drop_after_tokens": 5}
                }
                """;

        HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                .header("Authorization", "Bearer tg_bench_user_0012")
                .header("X-Request-Id", "req-sse-drop-001")
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(reqJson))
                .build();

        HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
        assertThat(resp.statusCode()).isEqualTo(200);
        assertThat(resp.body()).contains("event:error");
        assertThat(resp.body()).contains("UPSTREAM_STREAM_INTERRUPTED");

        awaitZeroActiveConnections();

        // 100% refunded on upstream fault
        long remaining = Long.parseLong(redisTemplate.opsForValue().get("tg:apikey:credit:" + keyId));
        assertThat(remaining).isEqualTo(initialCredit);

        JsonNode event = pollKafkaEvent("req-sse-drop-001");
        assertThat(event).isNotNull();
        assertThat(event.get("status").asString()).isEqualTo("FAILED");
        assertThat(event.get("cost_micros").asLong()).isEqualTo(0L);
    }

    private void awaitZeroActiveConnections() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000L;
        while (System.currentTimeMillis() < deadline) {
            if (sseStreamingService.getActiveConnections() == 0) {
                return;
            }
            Thread.sleep(100L);
        }
        assertThat(sseStreamingService.getActiveConnections()).isZero();
    }

    private JsonNode pollKafkaEvent(String requestId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "verify-sse-" + System.nanoTime());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(KafkaTopicConfig.USAGE_EVENTS_TOPIC));
            long deadline = System.currentTimeMillis() + 10_000L;
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, String> rec : records) {
                    if (rec.value() != null && rec.value().contains(requestId)) {
                        return objectMapper.readTree(rec.value());
                    }
                }
            }
        }
        return null;
    }
}
