package com.tokengate.billing.persistence;

import com.tokengate.billing.model.UsageEventPayload;
import java.sql.PreparedStatement;
import java.sql.SQLException;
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
 * T3-2 (Comparison Profile): JPA saveAll() baseline for comparing against JdbcBulkUsageBatchWriter.
 * Because MySQL AUTO_INCREMENT (GenerationType.IDENTITY) disables Hibernate JDBC batching,
 * saveAll() issues one INSERT statement per entity.
 */
@Component
@Profile("jpa-saveall")
public class JpaSaveAllUsageBatchWriter implements UsageBatchWriter {

    private static final String UPDATE_CREDIT_SQL =
            "UPDATE api_keys SET credit_balance_micros = credit_balance_micros - ?, updated_at = NOW(3) WHERE id = ?";

    private final UsageLogRecordRepository usageLogRepository;
    private final JdbcTemplate jdbcTemplate;

    public JpaSaveAllUsageBatchWriter(
            UsageLogRecordRepository usageLogRepository,
            JdbcTemplate jdbcTemplate) {
        this.usageLogRepository = usageLogRepository;
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    @Transactional
    public int persistBatchAndDeductCredits(List<UsageEventPayload> events) {
        if (events == null || events.isEmpty()) {
            return 0;
        }

        Map<String, UsageEventPayload> deduped = new LinkedHashMap<>(events.size());
        for (UsageEventPayload event : events) {
            if (event.requestId() != null && !event.requestId().isBlank()) {
                deduped.putIfAbsent(event.requestId(), event);
            }
        }
        if (deduped.isEmpty()) {
            return 0;
        }

        Set<String> existingIds = findExistingRequestIds(deduped.keySet());
        List<UsageEventPayload> newEvents = new ArrayList<>(deduped.size());
        List<UsageLogRecordEntity> entities = new ArrayList<>(deduped.size());
        for (UsageEventPayload e : deduped.values()) {
            if (!existingIds.contains(e.requestId())) {
                newEvents.add(e);
                entities.add(new UsageLogRecordEntity(
                        e.requestId(),
                        e.apiKeyId(),
                        e.model(),
                        e.status(),
                        e.promptTokens(),
                        e.completionTokens(),
                        e.totalTokens(),
                        e.costMicros(),
                        e.latencyMs(),
                        e.stream(),
                        e.upstreamNode() != null ? e.upstreamNode() : "primary",
                        e.occurredAt() != null ? e.occurredAt() : Instant.now()
                ));
            }
        }
        if (entities.isEmpty()) {
            return 0;
        }

        usageLogRepository.saveAll(entities);
        usageLogRepository.flush();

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
        return "jpa-saveall";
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
