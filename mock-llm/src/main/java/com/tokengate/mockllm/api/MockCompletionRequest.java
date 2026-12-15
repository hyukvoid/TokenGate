package com.tokengate.mockllm.api;

import com.fasterxml.jackson.annotation.JsonProperty;

public record MockCompletionRequest(
        @JsonProperty("request_id") String requestId,
        String model,
        @JsonProperty("prompt_tokens") Integer promptTokens,
        @JsonProperty("max_tokens") Integer maxTokens,
        Boolean stream,
        @JsonProperty("delay_ms") Integer delayMs,
        @JsonProperty("jitter_ms") Integer jitterMs,
        @JsonProperty("token_interval_ms") Integer tokenIntervalMs,
        @JsonProperty("fail_rate") Double failRate,
        @JsonProperty("fail_status") Integer failStatus,
        @JsonProperty("drop_after_tokens") Integer dropAfterTokens
) {
    public String resolvedModel() {
        return (model == null || model.isBlank()) ? "gpt-4o-mini-mock" : model;
    }

    public int resolvedPromptTokens() {
        return promptTokens == null ? 16 : Math.max(0, promptTokens);
    }

    public int resolvedMaxTokens() {
        int val = maxTokens == null ? 64 : maxTokens;
        return Math.max(1, Math.min(val, 4096));
    }

    public boolean isStream() {
        return Boolean.TRUE.equals(stream);
    }

    public int resolvedDelayMs() {
        return delayMs == null ? 30 : Math.max(0, delayMs);
    }

    public int resolvedJitterMs() {
        return jitterMs == null ? 0 : Math.max(0, jitterMs);
    }

    public int resolvedTokenIntervalMs() {
        return tokenIntervalMs == null ? 15 : Math.max(0, tokenIntervalMs);
    }

    public double resolvedFailRate() {
        return failRate == null ? 0.0 : Math.max(0.0, Math.min(1.0, failRate));
    }

    public int resolvedFailStatus() {
        int status = failStatus == null ? 503 : failStatus;
        return (status == 429 || status == 503) ? status : 503;
    }

    public int resolvedDropAfterTokens() {
        return dropAfterTokens == null ? -1 : dropAfterTokens;
    }
}
