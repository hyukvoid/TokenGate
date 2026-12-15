package com.tokengate.billing.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;

public record UsageEventPayload(
        @JsonProperty("schema_version") int schemaVersion,
        @JsonProperty("request_id") String requestId,
        @JsonProperty("api_key_id") long apiKeyId,
        String model,
        String status,
        @JsonProperty("prompt_tokens") int promptTokens,
        @JsonProperty("completion_tokens") int completionTokens,
        @JsonProperty("total_tokens") int totalTokens,
        @JsonProperty("cost_micros") long costMicros,
        @JsonProperty("latency_ms") int latencyMs,
        @JsonProperty("is_stream") boolean stream,
        @JsonProperty("upstream_node") String upstreamNode,
        @JsonProperty("occurred_at") Instant occurredAt
) {
}
