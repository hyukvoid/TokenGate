package com.tokengate.gateway.api;

import com.tokengate.gateway.common.logging.RequestIdMdcFilter;
import com.tokengate.gateway.phase4.SseStreamingService;
import com.tokengate.gateway.strategy.GatewayCompletionService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ChatCompletionController {

    private final GatewayCompletionService completionService;
    private final ObjectProvider<SseStreamingService> sseStreamingServiceProvider;

    public ChatCompletionController(
            GatewayCompletionService completionService,
            ObjectProvider<SseStreamingService> sseStreamingServiceProvider) {
        this.completionService = completionService;
        this.sseStreamingServiceProvider = sseStreamingServiceProvider;
    }

    @PostMapping("/v1/chat/completions")
    public ResponseEntity<?> completions(
            @RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authorization,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @Valid @RequestBody ChatCompletionRequest request,
            HttpServletRequest servletRequest) {
        String rawApiKey = extractBearerToken(authorization);
        String requestId = (String) servletRequest.getAttribute(RequestIdMdcFilter.MDC_REQUEST_ID);

        if (request.isStream()) {
            SseStreamingService sseService = sseStreamingServiceProvider.getIfAvailable();
            if (sseService == null) {
                throw GatewayException.badRequest("SSE streaming (stream=true) is introduced in Phase 4");
            }
            SseStreamingService.SseStreamResult streamResult =
                    sseService.startStream(rawApiKey, requestId, request);
            return ResponseEntity.ok()
                    .contentType(MediaType.TEXT_EVENT_STREAM)
                    .header(HttpHeaders.CACHE_CONTROL, "no-cache")
                    .header("X-Accel-Buffering", "no")
                    .header("X-Cache-Status", "BYPASS")
                    .header("X-Upstream-Node", streamResult.upstreamNode())
                    .body(streamResult.emitter());
        }

        if (idempotencyKey != null && idempotencyKey.length() > 128) {
            throw GatewayException.badRequest("Idempotency-Key header cannot exceed 128 characters");
        }
        String normalizedIdemKey = (idempotencyKey != null && !idempotencyKey.isBlank())
                ? idempotencyKey.trim()
                : null;

        GatewayCompletionService.CompletionResult result =
                completionService.completeJson(rawApiKey, requestId, normalizedIdemKey, request);

        ResponseEntity.BodyBuilder builder = ResponseEntity.ok()
                .header("X-Cache-Status", result.cacheStatus())
                .header("X-Upstream-Node", result.upstreamNode());
        if (result.idempotencyReplayed()) {
            builder.header("X-Idempotency-Replayed", "true");
        }
        return builder.body(result.response());
    }

    static String extractBearerToken(String authorization) {
        if (authorization == null || authorization.isBlank()) {
            throw GatewayException.unauthorized("Missing Authorization header");
        }
        String prefix = "Bearer ";
        if (!authorization.regionMatches(true, 0, prefix, 0, prefix.length())) {
            throw GatewayException.unauthorized("Authorization header must use Bearer scheme");
        }
        String token = authorization.substring(prefix.length()).trim();
        if (token.isEmpty()) {
            throw GatewayException.unauthorized("Empty Bearer token");
        }
        return token;
    }
}
