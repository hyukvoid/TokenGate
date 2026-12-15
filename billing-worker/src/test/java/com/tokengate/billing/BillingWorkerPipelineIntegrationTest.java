package com.tokengate.billing;

import static org.assertj.core.api.Assertions.assertThat;

import com.tokengate.billing.consumer.KafkaConsumerConfig;
import com.tokengate.billing.model.UsageEventPayload;
import com.tokengate.billing.support.AbstractBillingIntegrationTest;
import java.time.Instant;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import tools.jackson.databind.ObjectMapper;

@ActiveProfiles("jdbc-bulk")
class BillingWorkerPipelineIntegrationTest extends AbstractBillingIntegrationTest {

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void initSchemaAndCleanData() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS api_keys (
                    id                    BIGINT          NOT NULL AUTO_INCREMENT,
                    key_hash              CHAR(64)        NOT NULL,
                    key_prefix            VARCHAR(24)     NOT NULL,
                    name                  VARCHAR(100)    NOT NULL,
                    status                VARCHAR(20)     NOT NULL DEFAULT 'ACTIVE',
                    rpm_limit             INT             NOT NULL,
                    tpm_limit             INT             NOT NULL,
                    credit_balance_micros BIGINT          NOT NULL DEFAULT 0,
                    created_at            DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
                    updated_at            DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
                    PRIMARY KEY (id),
                    UNIQUE KEY uk_api_keys_key_hash (key_hash)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
                """);
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS usage_logs (
                    id                 BIGINT          NOT NULL AUTO_INCREMENT,
                    request_id         VARCHAR(64)     NOT NULL,
                    api_key_id         BIGINT          NOT NULL,
                    model              VARCHAR(64)     NOT NULL,
                    status             VARCHAR(20)     NOT NULL,
                    prompt_tokens      INT             NOT NULL DEFAULT 0,
                    completion_tokens  INT             NOT NULL DEFAULT 0,
                    total_tokens       INT             NOT NULL DEFAULT 0,
                    cost_micros        BIGINT          NOT NULL DEFAULT 0,
                    latency_ms         INT             NOT NULL DEFAULT 0,
                    is_stream          TINYINT(1)      NOT NULL DEFAULT 0,
                    upstream_node      VARCHAR(32)     NOT NULL DEFAULT 'primary',
                    created_at         DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
                    PRIMARY KEY (id),
                    UNIQUE KEY uk_usage_logs_request_id (request_id),
                    CONSTRAINT fk_usage_logs_api_key FOREIGN KEY (api_key_id) REFERENCES api_keys (id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
                """);
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS failed_events (
                    id                 BIGINT          NOT NULL AUTO_INCREMENT,
                    event_id           VARCHAR(64)     NOT NULL,
                    topic              VARCHAR(128)    NOT NULL,
                    partition_no       INT             NOT NULL,
                    offset_no          BIGINT          NOT NULL,
                    api_key_id         BIGINT          NULL,
                    request_id         VARCHAR(64)     NULL,
                    payload            JSON            NOT NULL,
                    error_type         VARCHAR(128)    NOT NULL,
                    error_message      TEXT            NOT NULL,
                    retry_count        INT             NOT NULL DEFAULT 0,
                    status             VARCHAR(20)     NOT NULL DEFAULT 'PENDING',
                    created_at         DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
                    resolved_at        DATETIME(3)     NULL,
                    PRIMARY KEY (id),
                    UNIQUE KEY uk_failed_events_event_id (event_id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
                """);

        jdbcTemplate.update("DELETE FROM usage_logs");
        jdbcTemplate.update("DELETE FROM failed_events");
        jdbcTemplate.update("""
                INSERT INTO api_keys (id, key_hash, key_prefix, name, status, rpm_limit, tpm_limit, credit_balance_micros)
                VALUES (1, SHA2('tg_worker_test_1', 256), 'tg_worker_test_1', 'Worker Test Key', 'ACTIVE', 10000, 1000000, 1000000)
                ON DUPLICATE KEY UPDATE credit_balance_micros = 1000000
                """);
    }

    @Test
    void duplicateEventsAreIdempotentAndDeductCreditOnlyOnce() throws Exception {
        UsageEventPayload event = new UsageEventPayload(
                1, "req-dup-001", 1L, "gpt-4o-mini-mock", "COMPLETED",
                20, 50, 70, 500L, 42, false, "primary", Instant.now()
        );
        String json = objectMapper.writeValueAsString(event);

        // Publish exact same request_id TWICE to simulate Kafka At-least-once redelivery
        kafkaTemplate.send(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, "1", json).get();
        kafkaTemplate.send(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, "1", json).get();

        awaitCondition(10_000, () -> {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM usage_logs WHERE request_id = 'req-dup-001'", Integer.class);
            return cnt != null && cnt == 1;
        });

        // Give consumer a short window to finish processing the duplicate if in next poll
        Thread.sleep(1000L);

        Integer logCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM usage_logs WHERE request_id = 'req-dup-001'", Integer.class);
        Long remainingCredit = jdbcTemplate.queryForObject(
                "SELECT credit_balance_micros FROM api_keys WHERE id = 1", Long.class);

        assertThat(logCount).isEqualTo(1);
        assertThat(remainingCredit).isEqualTo(999_500L); // Deducted ONCE (500), never 1000
    }

    @Test
    void invalidFkAndMalformedEventsRouteToDlqAndPersistInFailedEvents() throws Exception {
        UsageEventPayload validEvent = new UsageEventPayload(
                1, "req-mixed-valid-001", 1L, "gpt-4o-mini-mock", "COMPLETED",
                10, 20, 30, 100L, 25, false, "primary", Instant.now()
        );
        UsageEventPayload badFkEvent = new UsageEventPayload(
                1, "req-mixed-badfk-001", 999_999L, "gpt-4o-mini-mock", "COMPLETED",
                10, 20, 30, 100L, 25, false, "primary", Instant.now()
        );

        kafkaTemplate.send(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, "1", objectMapper.writeValueAsString(validEvent)).get();
        kafkaTemplate.send(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, "999999", objectMapper.writeValueAsString(badFkEvent)).get();
        kafkaTemplate.send(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, "1", "{broken-json").get();

        awaitCondition(15_000, () -> {
            Integer okCnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM usage_logs WHERE request_id = 'req-mixed-valid-001'", Integer.class);
            Integer dlqCnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM failed_events WHERE status = 'PENDING'", Integer.class);
            return okCnt != null && okCnt == 1 && dlqCnt != null && dlqCnt >= 2;
        });

        Integer badFkPersisted = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM failed_events WHERE request_id = 'req-mixed-badfk-001' AND status = 'PENDING'",
                Integer.class);
        assertThat(badFkPersisted).isEqualTo(1);
    }

    private static void awaitCondition(long timeoutMs, java.util.function.BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(200L);
        }
        throw new AssertionError("Condition not met within " + timeoutMs + " ms");
    }
}
