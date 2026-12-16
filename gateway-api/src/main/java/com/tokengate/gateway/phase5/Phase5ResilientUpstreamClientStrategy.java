package com.tokengate.gateway.phase5;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.ChatCompletionResponse;
import com.tokengate.gateway.api.GatewayException;
import com.tokengate.gateway.strategy.UpstreamClientStrategy;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * T5-1: Resilient JSON upstream client wrapping Primary with Resilience4j Circuit Breaker
 * and automatic fallback to mock-llm-backup (:8091).
 * Uses direct JDK HttpClient.send(BodyPublishers.ofString) over HTTP/1.1 to avoid
 * JdkClientHttpRequest OutputStreamPublisher deadlock under high Virtual Thread concurrency.
 */
@Component
@Primary
@Profile("phase5")
public class Phase5ResilientUpstreamClientStrategy implements UpstreamClientStrategy {

    private static final Logger log = LoggerFactory.getLogger(Phase5ResilientUpstreamClientStrategy.class);
    private static final Duration READ_TIMEOUT = Duration.ofSeconds(15);

    private final HttpClient httpClient;
    private final URI primaryUri;
    private final URI backupUri;
    private final ObjectMapper objectMapper;
    private final CircuitBreaker circuitBreaker;
    private final Counter fallbackCounter;

    public Phase5ResilientUpstreamClientStrategy(
            @Value("${tokengate.upstream.primary-url:http://localhost:8090}") String primaryUrl,
            @Value("${tokengate.upstream.backup-url:http://localhost:8091}") String backupUrl,
            CircuitBreaker upstreamPrimaryCircuitBreaker,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry) {
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2))
                .build();
        this.primaryUri = URI.create(primaryUrl + "/mock/completions");
        this.backupUri = URI.create(backupUrl + "/mock/completions");
        this.objectMapper = objectMapper;
        this.circuitBreaker = upstreamPrimaryCircuitBreaker;
        this.fallbackCounter = Counter.builder("tokengate_circuitbreaker_fallback_total")
                .tag("name", "upstream-primary")
                .register(meterRegistry);
    }

    @Override
    public UpstreamJsonResult completeJson(
            String requestId,
            ChatCompletionRequest request,
            int promptTokens) {
        String payloadJson = objectMapper.writeValueAsString(buildPayload(requestId, request, promptTokens));

        try {
            ChatCompletionResponse primaryResp = circuitBreaker.executeSupplier(
                    () -> invokeUpstream(primaryUri, payloadJson));
            return new UpstreamJsonResult(primaryResp, "primary");
        } catch (CallNotPermittedException openEx) {
            return invokeBackup(payloadJson, "CircuitBreaker OPEN");
        } catch (GatewayException primaryEx) {
            int status = primaryEx.getStatus().value();
            if (status == 503 || status == 502 || status == 504 || status == 429) {
                return invokeBackup(payloadJson, "Primary failed (" + status + ")");
            }
            throw primaryEx;
        }
    }

    private UpstreamJsonResult invokeBackup(String payloadJson, String reason) {
        fallbackCounter.increment();
        try {
            ChatCompletionResponse backupResp = invokeUpstream(backupUri, payloadJson);
            return new UpstreamJsonResult(backupResp, "backup");
        } catch (Exception backupEx) {
            log.warn("Backup upstream also failed after [{}]: {}", reason, backupEx.getMessage());
            throw GatewayException.serviceUnavailable("All upstreams unavailable (" + reason + ")", 5L);
        }
    }

    private ChatCompletionResponse invokeUpstream(URI targetUri, String payloadJson) {
        try {
            HttpRequest httpRequest = HttpRequest.newBuilder(targetUri)
                    .timeout(READ_TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header("Accept", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(payloadJson))
                    .build();

            HttpResponse<String> httpResponse = httpClient.send(httpRequest, HttpResponse.BodyHandlers.ofString());
            int code = httpResponse.statusCode();
            if (code == 200) {
                ChatCompletionResponse response = objectMapper.readValue(httpResponse.body(), ChatCompletionResponse.class);
                if (response == null || response.usage() == null) {
                    throw GatewayException.badGateway("Empty or malformed response from upstream");
                }
                return response;
            }
            if (code == 429 || code == 503) {
                throw GatewayException.serviceUnavailable("Upstream unavailable (" + code + ")", 5L);
            }
            throw GatewayException.badGateway("Upstream error (" + code + ")");
        } catch (GatewayException ex) {
            throw ex;
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw GatewayException.gatewayTimeout("Upstream request interrupted");
        } catch (java.net.http.HttpTimeoutException | java.net.ConnectException ex) {
            throw GatewayException.gatewayTimeout("Upstream request timed out or unreachable");
        } catch (java.io.IOException ex) {
            throw GatewayException.badGateway("Upstream I/O failure: " + ex.getMessage());
        } catch (Exception ex) {
            throw GatewayException.badGateway("Unexpected upstream failure: " + ex.getMessage());
        }
    }

    private static Map<String, Object> buildPayload(
            String requestId,
            ChatCompletionRequest request,
            int promptTokens) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("request_id", requestId);
        payload.put("model", request.model());
        payload.put("prompt_tokens", promptTokens);
        payload.put("max_tokens", request.resolvedMaxTokens());
        payload.put("stream", false);

        ChatCompletionRequest.MockOptions opts = request.mockOptions();
        if (opts != null) {
            if (opts.delayMs() != null) {
                payload.put("delay_ms", opts.delayMs());
            }
            if (opts.jitterMs() != null) {
                payload.put("jitter_ms", opts.jitterMs());
            }
            if (opts.failRate() != null) {
                payload.put("fail_rate", opts.failRate());
            }
            if (opts.failStatus() != null) {
                payload.put("fail_status", opts.failStatus());
            }
        }
        return payload;
    }
}
