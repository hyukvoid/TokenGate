package com.tokengate.gateway.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.List;

public record UsageSummaryResponse(
        @JsonProperty("api_key_id") long apiKeyId,
        Period period,
        @JsonProperty("total_requests") long totalRequests,
        @JsonProperty("cache_hit_requests") long cacheHitRequests,
        @JsonProperty("cancelled_requests") long cancelledRequests,
        @JsonProperty("prompt_tokens") long promptTokens,
        @JsonProperty("completion_tokens") long completionTokens,
        @JsonProperty("total_tokens") long totalTokens,
        @JsonProperty("total_cost_micros") long totalCostMicros,
        @JsonProperty("remaining_credit_micros") long remainingCreditMicros,
        @JsonProperty("by_model") List<ModelBreakdown> byModel
) {
    public record Period(
            Instant from,
            Instant to
    ) {
    }

    public record ModelBreakdown(
            String model,
            long requests,
            @JsonProperty("total_tokens") long totalTokens,
            @JsonProperty("cost_micros") long costMicros
    ) {
    }
}
