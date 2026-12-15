package com.tokengate.gateway.domain;

import java.time.Instant;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface UsageLogRepository extends JpaRepository<UsageLogEntity, Long> {

    interface WindowUsageProjection {
        long getRequestCount();
        long getTotalTokens();
    }

    interface ModelUsageProjection {
        String getModel();
        long getRequests();
        long getCacheHitRequests();
        long getCancelledRequests();
        long getPromptTokens();
        long getCompletionTokens();
        long getTotalTokens();
        long getCostMicros();
    }

    @Query("""
            SELECT COUNT(u) AS requestCount,
                   COALESCE(SUM(u.totalTokens), 0) AS totalTokens
            FROM UsageLogEntity u
            WHERE u.apiKeyId = :apiKeyId
              AND u.createdAt >= :since
            """)
    WindowUsageProjection aggregateRecentUsage(
            @Param("apiKeyId") Long apiKeyId,
            @Param("since") Instant since);

    @Query("""
            SELECT u.model AS model,
                   COUNT(u) AS requests,
                   SUM(CASE WHEN u.status = 'CACHE_HIT' THEN 1 ELSE 0 END) AS cacheHitRequests,
                   SUM(CASE WHEN u.status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelledRequests,
                   COALESCE(SUM(u.promptTokens), 0) AS promptTokens,
                   COALESCE(SUM(u.completionTokens), 0) AS completionTokens,
                   COALESCE(SUM(u.totalTokens), 0) AS totalTokens,
                   COALESCE(SUM(u.costMicros), 0) AS costMicros
            FROM UsageLogEntity u
            WHERE u.apiKeyId = :apiKeyId
              AND u.createdAt >= :from
              AND u.createdAt <= :to
              AND (:model IS NULL OR u.model = :model)
            GROUP BY u.model
            ORDER BY u.model ASC
            """)
    List<ModelUsageProjection> aggregateSummaryByModel(
            @Param("apiKeyId") Long apiKeyId,
            @Param("from") Instant from,
            @Param("to") Instant to,
            @Param("model") String model);
}
