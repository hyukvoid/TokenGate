package com.tokengate.gateway.phase3;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import com.tokengate.gateway.phase2.Phase2BalanceWriteBackScheduler;
import com.tokengate.gateway.support.AbstractIntegrationTest;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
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
import org.springframework.context.ApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.ObjectMapper;

@ActiveProfiles("phase3")
class Phase3KafkaGatewayIntegrationTest extends AbstractIntegrationTest {

    private static final HttpServer MOCK_UPSTREAM;

    static {
        try {
            MOCK_UPSTREAM = HttpServer.create(new InetSocketAddress(0), 0);
            MOCK_UPSTREAM.createContext("/mock/completions", exchange -> {
                String body = """
                        {
                          "id": "chatcmpl-p3-001",
                          "object": "chat.completion",
                          "created": 1765770000,
                          "model": "gpt-4o-mini-mock",
                          "choices": [
                            {
                              "index": 0,
                              "message": {"role": "assistant", "content": "Async Kafka Phase 3 response"},
                              "finish_reason": "stop"
                            }
                          ],
                          "usage": {
                            "prompt_tokens": 18,
                            "completion_tokens": 40,
                            "total_tokens": 58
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

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Autowired
    private ApplicationContext applicationContext;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private KafkaUsageEventPublisher eventPublisher;

    @Autowired
    private ObjectMapper objectMapper;

    private RestClient client;

    @BeforeEach
    void setUp() {
        client = RestClient.create("http://localhost:" + port);
        jdbcTemplate.update("DELETE FROM usage_logs");
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushDb();
    }

    @Test
    void phase2WriteBackSchedulerIsDisabledInPhase3() {
        assertThat(applicationContext.getBeansOfType(Phase2BalanceWriteBackScheduler.class)).isEmpty();
    }

    @Test
    void completionPublishesEventToKafkaWithoutDirectDbInsert() {
        ResponseEntity<Map> resp = client.post()
                .uri("/v1/chat/completions")
                .header(HttpHeaders.AUTHORIZATION, "Bearer tg_bench_user_0001")
                .header("X-Request-Id", "req-p3-kafka-001")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of(
                        "model", "gpt-4o-mini-mock",
                        "messages", List.of(Map.of("role", "user", "content", "Kafka async test")),
                        "max_tokens", 64,
                        "temperature", 0.7,
                        "stream", false
                ))
                .retrieve()
                .toEntity(Map.class);

        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);

        // gateway-api must NOT insert into usage_logs directly in Phase 3
        Integer dbCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM usage_logs WHERE request_id = 'req-p3-kafka-001'", Integer.class);
        assertThat(dbCount).isEqualTo(0);

        // Verify Kafka topic received the event with api_key_id as partition key
        Long expectedKeyId = jdbcTemplate.queryForObject(
                "SELECT id FROM api_keys WHERE key_prefix = 'tg_bench_user_0001'", Long.class);

        ConsumerRecord<String, String> found = pollForRequestId("req-p3-kafka-001");
        assertThat(found).isNotNull();
        assertThat(found.key()).isEqualTo(String.valueOf(expectedKeyId));
        assertThat(found.value()).contains("\"request_id\":\"req-p3-kafka-001\"");
    }

    @Test
    void redisFallbackListDrainsIntoKafka() {
        UsageEventPayload payload = UsageEventPayload.v1(
                "req-p3-fallback-001",
                1L,
                "gpt-4o-mini-mock",
                "COMPLETED",
                10,
                20,
                30,
                15L,
                40,
                false,
                "primary",
                Instant.now()
        );
        eventPublisher.routeToFallback(objectMapper.writeValueAsString(payload));
        assertThat(redisTemplate.opsForList().size(KafkaUsageEventPublisher.REDIS_FALLBACK_KEY)).isEqualTo(1L);

        int drained = eventPublisher.drainRedisFallbackOnce();
        assertThat(drained).isEqualTo(1);
        assertThat(redisTemplate.opsForList().size(KafkaUsageEventPublisher.REDIS_FALLBACK_KEY)).isEqualTo(0L);

        ConsumerRecord<String, String> found = pollForRequestId("req-p3-fallback-001");
        assertThat(found).isNotNull();
        assertThat(found.key()).isEqualTo("1");
    }

    private ConsumerRecord<String, String> pollForRequestId(String requestId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "verify-p3-" + System.nanoTime());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(KafkaTopicConfig.USAGE_EVENTS_TOPIC));
            long deadline = System.currentTimeMillis() + 10_000L;
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(300));
                for (ConsumerRecord<String, String> rec : records) {
                    if (rec.value() != null && rec.value().contains(requestId)) {
                        return rec;
                    }
                }
            }
        }
        return null;
    }
}
