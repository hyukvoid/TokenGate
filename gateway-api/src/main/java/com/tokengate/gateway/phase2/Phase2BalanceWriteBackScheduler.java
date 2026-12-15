package com.tokengate.gateway.phase2;

import jakarta.annotation.PreDestroy;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * T2-3: Phase 2 ONLY 10-second periodic Write-Back batch for api_keys.credit_balance_micros.
 * Eliminates Hot Key row lock contention from the request path.
 * Automatically disabled in Phase 3+ where billing-worker owns MySQL ledger sync via Kafka.
 */
@Component
@Profile("phase2")
public class Phase2BalanceWriteBackScheduler {

    private static final Logger log = LoggerFactory.getLogger(Phase2BalanceWriteBackScheduler.class);
    private static final String UPDATE_SQL =
            "UPDATE api_keys SET credit_balance_micros = credit_balance_micros - ?, updated_at = NOW(3) WHERE id = ?";

    private final ConcurrentHashMap<Long, AtomicLong> pendingDeductions = new ConcurrentHashMap<>();
    private final JdbcTemplate jdbcTemplate;

    public Phase2BalanceWriteBackScheduler(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void recordDeduction(long apiKeyId, long costMicros) {
        if (costMicros <= 0L) {
            return;
        }
        pendingDeductions.computeIfAbsent(apiKeyId, id -> new AtomicLong(0L)).addAndGet(costMicros);
    }

    @Scheduled(fixedDelay = 10_000L)
    @Transactional
    public void scheduledFlush() {
        flushNow();
    }

    @PreDestroy
    public void onShutdown() {
        try {
            flushNow();
        } catch (Exception ex) {
            log.warn("Failed to flush pending balance write-back on shutdown: {}", ex.getMessage());
        }
    }

    public int flushNow() {
        List<Map.Entry<Long, Long>> batch = new ArrayList<>();
        for (Map.Entry<Long, AtomicLong> entry : pendingDeductions.entrySet()) {
            long delta = entry.getValue().getAndSet(0L);
            if (delta != 0L) {
                batch.add(Map.entry(entry.getKey(), delta));
            }
        }
        if (batch.isEmpty()) {
            return 0;
        }

        // Sort by api_key_id ASC to prevent InnoDB deadlock across concurrent updates
        batch.sort(Comparator.comparingLong(Map.Entry::getKey));

        try {
            jdbcTemplate.batchUpdate(UPDATE_SQL, new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    Map.Entry<Long, Long> item = batch.get(i);
                    ps.setLong(1, item.getValue());
                    ps.setLong(2, item.getKey());
                }

                @Override
                public int getBatchSize() {
                    return batch.size();
                }
            });
            return batch.size();
        } catch (Exception ex) {
            // Re-enqueue failed deltas so they are retried on the next cycle
            for (Map.Entry<Long, Long> item : batch) {
                pendingDeductions.computeIfAbsent(item.getKey(), id -> new AtomicLong(0L))
                        .addAndGet(item.getValue());
            }
            log.error("Phase2 balance write-back flush failed for {} keys", batch.size(), ex);
            throw ex;
        }
    }
}
