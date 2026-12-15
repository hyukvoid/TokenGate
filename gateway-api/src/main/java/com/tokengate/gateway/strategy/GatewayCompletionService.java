package com.tokengate.gateway.strategy;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.ChatCompletionResponse;

public interface GatewayCompletionService {

    default CompletionResult completeJson(String rawApiKey, String requestId, ChatCompletionRequest request) {
        return completeJson(rawApiKey, requestId, null, request);
    }

    CompletionResult completeJson(
            String rawApiKey,
            String requestId,
            String idempotencyKey,
            ChatCompletionRequest request);

    record CompletionResult(
            ChatCompletionResponse response,
            String cacheStatus,
            String upstreamNode,
            boolean idempotencyReplayed
    ) {
        public CompletionResult(ChatCompletionResponse response, String cacheStatus, String upstreamNode) {
            this(response, cacheStatus, upstreamNode, false);
        }
    }
}
