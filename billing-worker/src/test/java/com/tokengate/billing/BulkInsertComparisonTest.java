package com.tokengate.billing;

import static org.assertj.core.api.Assertions.assertThat;

import com.tokengate.billing.model.UsageEventPayload;
import com.tokengate.billing.persistence.JdbcBulkUsageBatchWriter;
import com.tokengate.billing.persistence.JpaSaveAllUsageBatchWriter;
import com.tokengate.billing.persistence.UsageLogRecordRepository;
import com.tokengate.billing.support.AbstractBillingIntegrationTest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * T3-4: Direct head-to-head comparison of JpaSaveAllUsageBatchWriter vs JdbcBulkUsageBatchWriter.
 * Default CI runs 2,000 rows; pass -Dtokengate.bulk.rows=100000 for the full 100k benchmark.
 */
class BulkInsertComparisonTest extends AbstractBillingIntegrationTest {

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private UsageLogRecordRepository usageLogRecordRepository;

    @Autowired
    private JdbcBulkUsageBatchWriter jdbcBulkWriter;

    @Test
    void jdbcBulkOutperformsJpaSaveAll() {
        String envRows = System.getenv("TOKENGATE_BULK_ROWS");
        int totalRows = (envRows != null && !envRows.isBlank()) ? Integer.parseInt(envRows.trim()) : 2000;
        int batchSize = 500;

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
        jdbcTemplate.update("""
                INSERT INTO api_keys (id, key_hash, key_prefix, name, status, rpm_limit, tpm_limit, credit_balance_micros)
                VALUES (1, SHA2('tg_bulk_bench_1', 256), 'tg_bulk_bench_1', 'Bulk Bench Key', 'ACTIVE', 100000, 10000000, 100000000000)
                ON DUPLICATE KEY UPDATE credit_balance_micros = 100000000000
                """);

        JpaSaveAllUsageBatchWriter jpaWriter =
                new JpaSaveAllUsageBatchWriter(usageLogRecordRepository, jdbcTemplate);

        // 1. Measure jpa-saveall
        jdbcTemplate.update("TRUNCATE TABLE usage_logs");
        long jpaStart = System.nanoTime();
        for (int offset = 0; offset < totalRows; offset += batchSize) {
            int count = Math.min(batchSize, totalRows - offset);
            jpaWriter.persistBatchAndDeductCredits(buildBatch("jpa-", offset, count));
        }
        long jpaMs = (System.nanoTime() - jpaStart) / 1_000_000L;
        double jpaRowsPerSec = totalRows / Math.max(0.001, jpaMs / 1000.0);

        Integer jpaCount = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM usage_logs", Integer.class);
        assertThat(jpaCount).isEqualTo(totalRows);

        // 2. Measure jdbc-bulk
        jdbcTemplate.update("TRUNCATE TABLE usage_logs");
        long jdbcStart = System.nanoTime();
        for (int offset = 0; offset < totalRows; offset += batchSize) {
            int count = Math.min(batchSize, totalRows - offset);
            jdbcBulkWriter.persistBatchAndDeductCredits(buildBatch("jdbc-", offset, count));
        }
        long jdbcMs = (System.nanoTime() - jdbcStart) / 1_000_000L;
        double jdbcRowsPerSec = totalRows / Math.max(0.001, jdbcMs / 1000.0);

        Integer jdbcCount = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM usage_logs", Integer.class);
        assertThat(jdbcCount).isEqualTo(totalRows);

        System.out.printf(
                "BULK_BENCH_RESULT rows=%d | jpa-saveall: %d ms (%.1f rows/s) | jdbc-bulk: %d ms (%.1f rows/s) | speedup=%.2fx%n",
                totalRows, jpaMs, jpaRowsPerSec, jdbcMs, jdbcRowsPerSec, (double) jpaMs / Math.max(1L, jdbcMs));

        assertThat(jdbcMs).isLessThan(jpaMs);
    }

    private static List<UsageEventPayload> buildBatch(String prefix, int startIdx, int count) {
        List<UsageEventPayload> list = new ArrayList<>(count);
        Instant now = Instant.now();
        for (int i = 0; i < count; i++) {
            list.add(new UsageEventPayload(
                    1,
                    prefix + (startIdx + i),
                    1L,
                    "gpt-4o-mini-mock",
                    "COMPLETED",
                    20,
                    64,
                    84,
                    42L,
                    35,
                    false,
                    "primary",
                    now
            ));
        }
        return list;
    }
}
