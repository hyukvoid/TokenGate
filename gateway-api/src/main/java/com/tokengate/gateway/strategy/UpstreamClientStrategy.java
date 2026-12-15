package com.tokengate.gateway.strategy;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.ChatCompletionResponse;

public interface UpstreamClientStrategy {

    UpstreamJsonResult completeJson(
            String requestId,
            ChatCompletionRequest request,
            int promptTokens);

    record UpstreamJsonResult(
            ChatCompletionResponse response,
            String upstreamNode
    ) {
    }
}
