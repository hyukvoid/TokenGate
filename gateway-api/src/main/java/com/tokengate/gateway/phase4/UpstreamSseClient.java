package com.tokengate.gateway.phase4;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.GatewayException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * Streaming HTTP/1.1 client for upstream SSE (mock-llm /mock/completions).
 * In phase5, wraps initial handshake in Resilience4j Circuit Breaker with fallback to backup upstream.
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
    private final URI backupUri;
    private final ObjectMapper objectMapper;
    private final CircuitBreaker circuitBreaker;

    public UpstreamSseClient(
            @Value("${tokengate.upstream.primary-url:http://localhost:8090}") String primaryUrl,
            @Value("${tokengate.upstream.backup-url:http://localhost:8091}") String backupUrl,
            ObjectMapper objectMapper,
            ObjectProvider<CircuitBreaker> circuitBreakerProvider) {
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2))
                .build();
        this.primaryUri = URI.create(primaryUrl + "/mock/completions");
        this.backupUri = URI.create(backupUrl + "/mock/completions");
        this.objectMapper = objectMapper;
        this.circuitBreaker = circuitBreakerProvider.getIfAvailable();
    }

    public UpstreamStreamHandle openStream(
            String requestId,
            ChatCompletionRequest request,
            int promptTokens) {
        if (circuitBreaker == null) {
            return openStreamToUri(primaryUri, "primary", requestId, request, promptTokens);
        }
        try {
            return circuitBreaker.executeSupplier(
                    () -> openStreamToUri(primaryUri, "primary", requestId, request, promptTokens));
        } catch (CallNotPermittedException openEx) {
            return openStreamToUri(backupUri, "backup", requestId, request, promptTokens);
        } catch (GatewayException primaryEx) {
            int status = primaryEx.getStatus().value();
            if (status == 503 || status == 502 || status == 504 || status == 429) {
                return openStreamToUri(backupUri, "backup", requestId, request, promptTokens);
            }
            throw primaryEx;
        }
    }

    public void recordMidStreamFault(String upstreamNode, long durationNanos, Throwable error) {
        if (circuitBreaker != null && "primary".equals(upstreamNode)) {
            circuitBreaker.onError(durationNanos, java.util.concurrent.TimeUnit.NANOSECONDS, error);
        }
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
