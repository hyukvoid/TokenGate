package com.tokengate.gateway.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "usage_logs")
public class UsageLogEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "request_id", nullable = false, length = 64, unique = true)
    private String requestId;

    @Column(name = "api_key_id", nullable = false)
    private Long apiKeyId;

    @Column(name = "model", nullable = false, length = 64)
    private String model;

    @Column(name = "status", nullable = false, length = 20)
    private String status;

    @Column(name = "prompt_tokens", nullable = false)
    private int promptTokens;

    @Column(name = "completion_tokens", nullable = false)
    private int completionTokens;

    @Column(name = "total_tokens", nullable = false)
    private int totalTokens;

    @Column(name = "cost_micros", nullable = false)
    private long costMicros;

    @Column(name = "latency_ms", nullable = false)
    private int latencyMs;

    @Column(name = "is_stream", nullable = false)
    private boolean stream;

    @Column(name = "upstream_node", nullable = false, length = 32)
    private String upstreamNode;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected UsageLogEntity() {
    }

    public UsageLogEntity(
            String requestId,
            Long apiKeyId,
            String model,
            String status,
            int promptTokens,
            int completionTokens,
            int totalTokens,
            long costMicros,
            int latencyMs,
            boolean stream,
            String upstreamNode,
            Instant createdAt) {
        this.requestId = requestId;
        this.apiKeyId = apiKeyId;
        this.model = model;
        this.status = status;
        this.promptTokens = promptTokens;
        this.completionTokens = completionTokens;
        this.totalTokens = totalTokens;
        this.costMicros = costMicros;
        this.latencyMs = latencyMs;
        this.stream = stream;
        this.upstreamNode = upstreamNode;
        this.createdAt = createdAt;
    }

    public Long getId() {
        return id;
    }

    public String getRequestId() {
        return requestId;
    }

    public Long getApiKeyId() {
        return apiKeyId;
    }

    public String getModel() {
        return model;
    }

    public String getStatus() {
        return status;
    }

    public int getPromptTokens() {
        return promptTokens;
    }

    public int getCompletionTokens() {
        return completionTokens;
    }

    public int getTotalTokens() {
        return totalTokens;
    }

    public long getCostMicros() {
        return costMicros;
    }

    public int getLatencyMs() {
        return latencyMs;
    }

    public boolean isStream() {
        return stream;
    }

    public String getUpstreamNode() {
        return upstreamNode;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
