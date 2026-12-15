package com.tokengate.billing.persistence;

import java.sql.Timestamp;
import java.time.Instant;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class FailedEventRepository {

    private static final String INSERT_SQL = """
            INSERT IGNORE INTO failed_events (
                event_id, topic, partition_no, offset_no,
                api_key_id, request_id, payload,
                error_type, error_message, retry_count, status, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?)
            """;

    private final JdbcTemplate jdbcTemplate;

    public FailedEventRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void savePending(
            String eventId,
            String topic,
            int partitionNo,
            long offsetNo,
            Long apiKeyId,
            String requestId,
            String payloadJson,
            String errorType,
            String errorMessage,
            int retryCount) {
        jdbcTemplate.update(
                INSERT_SQL,
                eventId,
                topic,
                partitionNo,
                offsetNo,
                apiKeyId,
                requestId,
                payloadJson,
                truncate(errorType, 128),
                errorMessage != null ? errorMessage : "",
                retryCount,
                Timestamp.from(Instant.now())
        );
    }

    private static String truncate(String val, int max) {
        if (val == null) {
            return "UNKNOWN";
        }
        return val.length() <= max ? val : val.substring(0, max);
    }
}
