package com.tokengate.gateway.strategy;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.ChatCompletionResponse;

public interface GatewayCompletionService {

    CompletionResult completeJson(String rawApiKey, String requestId, ChatCompletionRequest request);

    record CompletionResult(
            ChatCompletionResponse response,
            String cacheStatus,
            String upstreamNode
    ) {
    }
}
