package com.tokengate.billing.persistence;

import com.tokengate.billing.model.UsageEventPayload;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * T3-2 (Default): High-throughput JDBC Bulk Insert (rewriteBatchedStatements=true) + idempotent credit deduction.
 */
@Component
@Profile({"jdbc-bulk", "default"})
public class JdbcBulkUsageBatchWriter implements UsageBatchWriter {

    private static final String INSERT_SQL = """
            INSERT INTO usage_logs (
                request_id, api_key_id, model, status,
                prompt_tokens, completion_tokens, total_tokens,
                cost_micros, latency_ms, is_stream, upstream_node, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE id = id
            """;

    private static final String UPDATE_CREDIT_SQL =
            "UPDATE api_keys SET credit_balance_micros = credit_balance_micros - ?, updated_at = NOW(3) WHERE id = ?";

    private final JdbcTemplate jdbcTemplate;

    public JdbcBulkUsageBatchWriter(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    @Transactional
    public int persistBatchAndDeductCredits(List<UsageEventPayload> events) {
        if (events == null || events.isEmpty()) {
            return 0;
        }

        // 1. In-memory dedup by request_id
        Map<String, UsageEventPayload> deduped = new LinkedHashMap<>(events.size());
        for (UsageEventPayload event : events) {
            if (event.requestId() != null && !event.requestId().isBlank()) {
                deduped.putIfAbsent(event.requestId(), event);
            }
        }
        if (deduped.isEmpty()) {
            return 0;
        }

        // 2. Query already-persisted request_ids so redeliveries never double-deduct credits
        Set<String> existingIds = findExistingRequestIds(deduped.keySet());
        List<UsageEventPayload> newEvents = new ArrayList<>(deduped.size());
        for (UsageEventPayload event : deduped.values()) {
            if (!existingIds.contains(event.requestId())) {
                newEvents.add(event);
            }
        }
        if (newEvents.isEmpty()) {
            return 0;
        }

        // 3. JDBC Bulk Insert into usage_logs
        jdbcTemplate.batchUpdate(INSERT_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                UsageEventPayload e = newEvents.get(i);
                ps.setString(1, e.requestId());
                ps.setLong(2, e.apiKeyId());
                ps.setString(3, e.model());
                ps.setString(4, e.status());
                ps.setInt(5, e.promptTokens());
                ps.setInt(6, e.completionTokens());
                ps.setInt(7, e.totalTokens());
                ps.setLong(8, e.costMicros());
                ps.setInt(9, e.latencyMs());
                ps.setBoolean(10, e.stream());
                ps.setString(11, e.upstreamNode() != null ? e.upstreamNode() : "primary");
                ps.setTimestamp(12, Timestamp.from(e.occurredAt() != null ? e.occurredAt() : Instant.now()));
            }

            @Override
            public int getBatchSize() {
                return newEvents.size();
            }
        });

        // 4. Aggregate net cost_micros per api_key_id and update in ASC order (deadlock prevention)
        Map<Long, Long> costByKey = new HashMap<>();
        for (UsageEventPayload e : newEvents) {
            if (e.costMicros() > 0L) {
                costByKey.merge(e.apiKeyId(), e.costMicros(), Long::sum);
            }
        }
        if (!costByKey.isEmpty()) {
            List<Map.Entry<Long, Long>> sorted = new ArrayList<>(costByKey.entrySet());
            sorted.sort(Comparator.comparingLong(Map.Entry::getKey));

            jdbcTemplate.batchUpdate(UPDATE_CREDIT_SQL, new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    Map.Entry<Long, Long> entry = sorted.get(i);
                    ps.setLong(1, entry.getValue());
                    ps.setLong(2, entry.getKey());
                }

                @Override
                public int getBatchSize() {
                    return sorted.size();
                }
            });
        }

        return newEvents.size();
    }

    @Override
    public String modeName() {
        return "jdbc-bulk";
    }

    private Set<String> findExistingRequestIds(Set<String> requestIds) {
        String placeholders = String.join(",", Collections.nCopies(requestIds.size(), "?"));
        String sql = "SELECT request_id FROM usage_logs WHERE request_id IN (" + placeholders + ")";
        List<String> found = jdbcTemplate.query(
                sql,
                ps -> {
                    int idx = 1;
                    for (String id : requestIds) {
                        ps.setString(idx++, id);
                    }
                },
                (rs, rowNum) -> rs.getString(1)
        );
        return new HashSet<>(found);
    }
}
