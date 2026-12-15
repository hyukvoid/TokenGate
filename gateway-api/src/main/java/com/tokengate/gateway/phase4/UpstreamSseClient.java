package com.tokengate.gateway.phase4;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.GatewayException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * Streaming HTTP/1.1 client for upstream SSE (mock-llm /mock/completions).
 * Uses java.net.http.HttpClient with InputStream body handler (zero synchronized I/O pinning).
 */
@Component
@Profile({"phase4", "phase5"})
public class UpstreamSseClient {

    public record UpstreamStreamHandle(
            InputStream bodyStream,
            String upstreamNode
    ) {
    }

    private final HttpClient httpClient;
    private final URI primaryUri;
    private final ObjectMapper objectMapper;

    public UpstreamSseClient(
            @Value("${tokengate.upstream.primary-url:http://localhost:8090}") String primaryUrl,
            ObjectMapper objectMapper) {
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2))
                .build();
        this.primaryUri = URI.create(primaryUrl + "/mock/completions");
        this.objectMapper = objectMapper;
    }

    public UpstreamStreamHandle openStream(
            String requestId,
            ChatCompletionRequest request,
            int promptTokens) {
        return openStreamToUri(primaryUri, "primary", requestId, request, promptTokens);
    }

    public UpstreamStreamHandle openStreamToUri(
            URI targetUri,
            String upstreamNode,
            String requestId,
            ChatCompletionRequest request,
            int promptTokens) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("request_id", requestId);
        payload.put("model", request.model());
        payload.put("prompt_tokens", promptTokens);
        payload.put("max_tokens", request.resolvedMaxTokens());
        payload.put("stream", true);

        ChatCompletionRequest.MockOptions opts = request.mockOptions();
        if (opts != null) {
            if (opts.delayMs() != null) {
                payload.put("delay_ms", opts.delayMs());
            }
            if (opts.jitterMs() != null) {
                payload.put("jitter_ms", opts.jitterMs());
            }
            if (opts.tokenIntervalMs() != null) {
                payload.put("token_interval_ms", opts.tokenIntervalMs());
            }
            if (opts.failRate() != null) {
                payload.put("fail_rate", opts.failRate());
            }
            if (opts.failStatus() != null) {
                payload.put("fail_status", opts.failStatus());
            }
            if (opts.dropAfterTokens() != null) {
                payload.put("drop_after_tokens", opts.dropAfterTokens());
            }
        }

        try {
            String json = objectMapper.writeValueAsString(payload);
            HttpRequest httpRequest = HttpRequest.newBuilder(targetUri)
                    .timeout(Duration.ofSeconds(15))
                    .header("Content-Type", "application/json")
                    .header("Accept", "text/event-stream")
                    .POST(HttpRequest.BodyPublishers.ofString(json))
                    .build();

            HttpResponse<InputStream> response =
                    httpClient.send(httpRequest, HttpResponse.BodyHandlers.ofInputStream());

            int status = response.statusCode();
            if (status == 200) {
                return new UpstreamStreamHandle(response.body(), upstreamNode);
            }
            closeQuietly(response.body());
            if (status == 429 || status == 503) {
                throw GatewayException.serviceUnavailable("Upstream SSE unavailable (" + status + ")", 5L);
            }
            throw GatewayException.badGateway("Upstream SSE error (" + status + ")");
        } catch (GatewayException ex) {
            throw ex;
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw GatewayException.gatewayTimeout("Upstream SSE request interrupted");
        } catch (Exception ex) {
            throw GatewayException.gatewayTimeout("Upstream SSE connect/handshake failed: " + ex.getMessage());
        }
    }

    public static void closeQuietly(InputStream is) {
        if (is != null) {
            try {
                is.close();
            } catch (Exception ignored) {
            }
        }
    }
}
