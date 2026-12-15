package com.tokengate.gateway.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import java.util.List;

public record ChatCompletionRequest(
        @NotBlank String model,
        @NotEmpty @Valid List<Message> messages,
        @JsonProperty("max_tokens") @Min(1) @Max(4096) Integer maxTokens,
        Double temperature,
        Boolean stream,
        @JsonProperty("mock_options") MockOptions mockOptions
) {
    public int resolvedMaxTokens() {
        return maxTokens == null ? 256 : maxTokens;
    }

    public double resolvedTemperature() {
        return temperature == null ? 1.0 : temperature;
    }

    public boolean isStream() {
        return Boolean.TRUE.equals(stream);
    }

    public record Message(
            @NotBlank String role,
            @NotBlank String content
    ) {
    }

    public record MockOptions(
            @JsonProperty("delay_ms") Integer delayMs,
            @JsonProperty("jitter_ms") Integer jitterMs,
            @JsonProperty("token_interval_ms") Integer tokenIntervalMs,
            @JsonProperty("fail_rate") Double failRate,
            @JsonProperty("fail_status") Integer failStatus,
            @JsonProperty("drop_after_tokens") Integer dropAfterTokens
    ) {
    }
}
