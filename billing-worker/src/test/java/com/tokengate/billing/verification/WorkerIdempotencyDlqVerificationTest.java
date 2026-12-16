package com.tokengate.billing.verification;

import static org.assertj.core.api.Assertions.assertThat;

import com.tokengate.billing.consumer.KafkaConsumerConfig;
import com.tokengate.billing.consumer.UsageEventBatchConsumer;
import com.tokengate.billing.model.UsageEventPayload;
import com.tokengate.billing.persistence.JdbcBulkUsageBatchWriter;
import com.tokengate.billing.persistence.JpaSaveAllUsageBatchWriter;
import com.tokengate.billing.persistence.UsageBatchWriter;
import com.tokengate.billing.persistence.UsageLogRecordRepository;
import com.tokengate.billing.support.AbstractBillingIntegrationTest;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.test.context.ActiveProfiles;
import tools.jackson.databind.ObjectMapper;

/**
 * Domain 5 (Worker side): Idempotency, Poison-Pill Isolation, Backoff Retry, Deadlock Defense, JPA vs JDBC Parity
 * (TC-042, TC-043, TC-044, TC-045, TC-046, TC-050).
 */
@ActiveProfiles("jdbc-bulk")
class WorkerIdempotencyDlqVerificationTest extends AbstractBillingIntegrationTest {

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcBulkUsageBatchWriter jdbcBulkWriter;

    @Autowired
    private UsageLogRecordRepository usageLogRecordRepository;

    @BeforeEach
    void initSchema() {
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
        for (int id = 1; id <= 25; id++) {
            jdbcTemplate.update("""
                    INSERT INTO api_keys (id, key_hash, key_prefix, name, status, rpm_limit, tpm_limit, credit_balance_micros)
                    VALUES (?, SHA2(CONCAT('tg_w_key_', ?), 256), CONCAT('tg_w_key_', ?), CONCAT('Key ', ?), 'ACTIVE', 100000, 10000000, 10000000)
                    ON DUPLICATE KEY UPDATE credit_balance_micros = 10000000
                    """, id, id, id, id);
        }
    }

    @Test
    void tc042_fiveDuplicateRedeliveriesInsertOnceAndDeductCreditOnce() throws Exception {
        String reqId = "tc042-dup-" + UUID.randomUUID();
        UsageEventPayload event = new UsageEventPayload(
                1, reqId, 1L, "gpt-4o-mini-mock", "COMPLETED",
                20, 40, 60, 750L, 30, false, "primary", Instant.now());
        String json = objectMapper.writeValueAsString(event);

        // 3 in same burst + 2 after short delay (separate poll batch)
        for (int i = 0; i < 3; i++) {
            kafkaTemplate.send(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, "1", json).get();
        }
        Thread.sleep(800L);
        for (int i = 0; i < 2; i++) {
            kafkaTemplate.send(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, "1", json).get();
        }

        awaitCondition(10_000, () -> {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM usage_logs WHERE request_id = ?", Integer.class, reqId);
            return cnt != null && cnt == 1;
        });
        Thread.sleep(1000L);

        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM usage_logs WHERE request_id = ?", Integer.class, reqId)).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT credit_balance_micros FROM api_keys WHERE id = 1", Long.class)).isEqualTo(10_000_000L - 750L);
    }

    @Test
    void tc043_mixedBatch99ValidAnd1BadFkIsolatesBadRecordToDlq() throws Exception {
        String prefix = "tc043-" + System.nanoTime() + "-";
        for (int i = 0; i < 99; i++) {
            UsageEventPayload ok = new UsageEventPayload(
                    1, prefix + "ok-" + i, 2L, "gpt-4o-mini-mock", "COMPLETED",
                    10, 10, 20, 10L, 20, false, "primary", Instant.now());
            kafkaTemplate.send(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, "2", objectMapper.writeValueAsString(ok)).get();
        }
        UsageEventPayload badFk = new UsageEventPayload(
                1, prefix + "badfk", 999_999L, "gpt-4o-mini-mock", "COMPLETED",
                10, 10, 20, 10L, 20, false, "primary", Instant.now());
        kafkaTemplate.send(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, "2", objectMapper.writeValueAsString(badFk)).get();

        awaitCondition(15_000, () -> {
            Integer okCnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM usage_logs WHERE request_id LIKE ?", Integer.class, prefix + "ok-%");
            Integer dlqCnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM failed_events WHERE request_id = ? AND status = 'PENDING'",
                    Integer.class, prefix + "badfk");
            return okCnt != null && okCnt == 99 && dlqCnt != null && dlqCnt == 1;
        });
    }

    @Test
    void tc044_poisonPillMalformedJsonAndMissingRequestIdRouteImmediatelyToDlqWithoutStall() throws Exception {
        String afterId = "tc044-after-" + UUID.randomUUID();
        kafkaTemplate.send(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, "3", "{{not-json").get();
        kafkaTemplate.send(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, "3", "{\"schema_version\":1,\"request_id\":\"\"}").get();
        UsageEventPayload healthy = new UsageEventPayload(
                1, afterId, 3L, "gpt-4o-mini-mock", "COMPLETED",
                10, 10, 20, 50L, 15, false, "primary", Instant.now());
        kafkaTemplate.send(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, "3", objectMapper.writeValueAsString(healthy)).get();

        awaitCondition(15_000, () -> {
            Integer ok = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM usage_logs WHERE request_id = ?", Integer.class, afterId);
            Integer dlq = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM failed_events WHERE status = 'PENDING'", Integer.class);
            return ok != null && ok == 1 && dlq != null && dlq >= 2;
        });
    }

    @Test
    void tc045_transientDbErrorRetriesWithExponentialBackoffAndRoutesToDlqWhenExhausted() {
        // Case A: Fails twice with TransientDataAccessException then succeeds on 3rd attempt
        AtomicInteger attemptsA = new AtomicInteger(0);
        UsageBatchWriter flakyWriter = new UsageBatchWriter() {
            @Override
            public int persistBatchAndDeductCredits(List<UsageEventPayload> events) {
                if (attemptsA.incrementAndGet() <= 2) {
                    throw new TransientDataAccessResourceException("Temporary deadlock");
                }
                return events.size();
            }

            @Override
            public String modeName() {
                return "flaky-test";
            }
        };
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> dlqKafka = Mockito.mock(KafkaTemplate.class);
        Mockito.when(dlqKafka.send(Mockito.any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        SimpleMeterRegistry regA = new SimpleMeterRegistry();
        UsageEventBatchConsumer consumerA = new UsageEventBatchConsumer(flakyWriter, dlqKafka, objectMapper, regA);
        Acknowledgment ackA = Mockito.mock(Acknowledgment.class);
        String validJson = objectMapper.writeValueAsString(new UsageEventPayload(
                1, "tc045-ok", 1L, "gpt-4o-mini-mock", "COMPLETED", 10, 10, 20, 10L, 10, false, "primary", Instant.now()));

        consumerA.onBatch(List.of(new ConsumerRecord<>(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, 0, 1L, "1", validJson)), ackA);
        assertThat(attemptsA.get()).isEqualTo(3);
        assertThat(regA.counter("tokengate_billing_persisted_total", "mode", "flaky-test").count()).isEqualTo(1.0);
        assertThat(regA.counter("tokengate_billing_dlq_published_total").count()).isEqualTo(0.0);
        Mockito.verify(ackA).acknowledge();

        // Case B: Always fails with TransientDataAccessException -> exhausts retries and routes to DLQ
        UsageBatchWriter alwaysFailing = new UsageBatchWriter() {
            @Override
            public int persistBatchAndDeductCredits(List<UsageEventPayload> events) {
                throw new TransientDataAccessResourceException("Persistent DB outage");
            }

            @Override
            public String modeName() {
                return "failing-test";
            }
        };
        SimpleMeterRegistry regB = new SimpleMeterRegistry();
        UsageEventBatchConsumer consumerB = new UsageEventBatchConsumer(alwaysFailing, dlqKafka, objectMapper, regB);
        Acknowledgment ackB = Mockito.mock(Acknowledgment.class);
        consumerB.onBatch(List.of(new ConsumerRecord<>(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, 0, 2L, "1", validJson)), ackB);
        assertThat(regB.counter("tokengate_billing_dlq_published_total").count()).isEqualTo(1.0);
        Mockito.verify(ackB).acknowledge();
    }

    @Test
    void tc046_concurrent3000CrossKeyEventsHaveZeroDeadlocks() throws Exception {
        String prefix = "tc046-" + System.nanoTime() + "-";
        for (int i = 0; i < 3000; i++) {
            long keyId = (i % 20) + 1L;
            UsageEventPayload ev = new UsageEventPayload(
                    1, prefix + i, keyId, "gpt-4o-mini-mock", "COMPLETED",
                    10, 10, 20, 10L, 15, false, "primary", Instant.now());
            kafkaTemplate.send(KafkaConsumerConfig.USAGE_EVENTS_TOPIC, String.valueOf(keyId),
                    objectMapper.writeValueAsString(ev));
        }
        kafkaTemplate.flush();

        awaitCondition(25_000, () -> {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM usage_logs WHERE request_id LIKE ?", Integer.class, prefix + "%");
            return cnt != null && cnt == 3000;
        });

        // Each of the 20 keys had 150 events x 10 micros = 1,500 micros deducted
        for (long keyId = 1; keyId <= 20; keyId++) {
            long bal = jdbcTemplate.queryForObject(
                    "SELECT credit_balance_micros FROM api_keys WHERE id = ?", Long.class, keyId);
            assertThat(bal).isEqualTo(10_000_000L - 1_500L);
        }
        Integer dlqCount = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM failed_events", Integer.class);
        assertThat(dlqCount).isZero();
    }

    @Test
    void tc050_jpaSaveAllAndJdbcBulkProduceIdenticalLedgerStateWithDuplicates() {
        List<UsageEventPayload> events = new ArrayList<>(1000);
        Instant now = Instant.now();
        for (int i = 0; i < 950; i++) {
            events.add(new UsageEventPayload(
                    1, "tc050-ev-" + i, (i % 5) + 1L, "gpt-4o-mini-mock", "COMPLETED",
                    10, 20, 30, 100L, 20, false, "primary", now));
        }
        // Add 50 duplicates
        for (int i = 0; i < 50; i++) {
            events.add(events.get(i));
        }

        JpaSaveAllUsageBatchWriter jpaWriter = new JpaSaveAllUsageBatchWriter(usageLogRecordRepository, jdbcTemplate);

        // Run JPA saveAll
        jdbcTemplate.update("DELETE FROM usage_logs");
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = 10000000 WHERE id BETWEEN 1 AND 5");
        int jpaInserted = jpaWriter.persistBatchAndDeductCredits(events);
        List<Long> jpaBalances = jdbcTemplate.queryForList(
                "SELECT credit_balance_micros FROM api_keys WHERE id BETWEEN 1 AND 5 ORDER BY id", Long.class);

        // Run JDBC Bulk
        jdbcTemplate.update("DELETE FROM usage_logs");
        jdbcTemplate.update("UPDATE api_keys SET credit_balance_micros = 10000000 WHERE id BETWEEN 1 AND 5");
        int jdbcInserted = jdbcBulkWriter.persistBatchAndDeductCredits(events);
        List<Long> jdbcBalances = jdbcTemplate.queryForList(
                "SELECT credit_balance_micros FROM api_keys WHERE id BETWEEN 1 AND 5 ORDER BY id", Long.class);

        assertThat(jpaInserted).isEqualTo(950);
        assertThat(jdbcInserted).isEqualTo(950);
        assertThat(jdbcBalances).isEqualTo(jpaBalances);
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
