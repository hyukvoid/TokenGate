package com.tokengate.gateway.phase5;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.ChatCompletionResponse;
import com.tokengate.gateway.api.GatewayException;
import com.tokengate.gateway.strategy.UpstreamClientStrategy;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

/**
 * T5-1: Resilient JSON upstream client wrapping Primary with Resilience4j Circuit Breaker
 * and automatic fallback to mock-llm-backup (:8091).
 */
@Component
@Primary
@Profile("phase5")
public class Phase5ResilientUpstreamClientStrategy implements UpstreamClientStrategy {

    private static final Logger log = LoggerFactory.getLogger(Phase5ResilientUpstreamClientStrategy.class);

    private final RestClient primaryClient;
    private final RestClient backupClient;
    private final CircuitBreaker circuitBreaker;
    private final Counter fallbackCounter;

    public Phase5ResilientUpstreamClientStrategy(
            @Value("${tokengate.upstream.primary-url:http://localhost:8090}") String primaryUrl,
            @Value("${tokengate.upstream.backup-url:http://localhost:8091}") String backupUrl,
            CircuitBreaker upstreamPrimaryCircuitBreaker,
            MeterRegistry meterRegistry) {
        this.primaryClient = buildClient(primaryUrl);
        this.backupClient = buildClient(backupUrl);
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
        Map<String, Object> payload = buildPayload(requestId, request, promptTokens);

        try {
            ChatCompletionResponse primaryResp = circuitBreaker.executeSupplier(
                    () -> invokeUpstream(primaryClient, payload));
            return new UpstreamJsonResult(primaryResp, "primary");
        } catch (CallNotPermittedException openEx) {
            return invokeBackup(payload, "CircuitBreaker OPEN");
        } catch (GatewayException primaryEx) {
            int status = primaryEx.getStatus().value();
            if (status == 503 || status == 502 || status == 504 || status == 429) {
                return invokeBackup(payload, "Primary failed (" + status + ")");
            }
            throw primaryEx;
        }
    }

    private UpstreamJsonResult invokeBackup(Map<String, Object> payload, String reason) {
        fallbackCounter.increment();
        try {
            ChatCompletionResponse backupResp = invokeUpstream(backupClient, payload);
            return new UpstreamJsonResult(backupResp, "backup");
        } catch (Exception backupEx) {
            log.warn("Backup upstream also failed after [{}]: {}", reason, backupEx.getMessage());
            throw GatewayException.serviceUnavailable("All upstreams unavailable (" + reason + ")", 5L);
        }
    }

    private static ChatCompletionResponse invokeUpstream(RestClient client, Map<String, Object> payload) {
        try {
            ChatCompletionResponse response = client.post()
                    .uri("/mock/completions")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(payload)
                    .retrieve()
                    .body(ChatCompletionResponse.class);
            if (response == null || response.usage() == null) {
                throw GatewayException.badGateway("Empty or malformed response from upstream");
            }
            return response;
        } catch (GatewayException ex) {
            throw ex;
        } catch (HttpStatusCodeException ex) {
            int code = ex.getStatusCode().value();
            if (code == 429 || code == 503) {
                throw GatewayException.serviceUnavailable("Upstream unavailable (" + code + ")", 5L);
            }
            throw GatewayException.badGateway("Upstream error (" + code + ")");
        } catch (ResourceAccessException ex) {
            throw GatewayException.gatewayTimeout("Upstream request timed out or unreachable");
        } catch (Exception ex) {
            throw GatewayException.badGateway("Unexpected upstream failure: " + ex.getMessage());
        }
    }

    private static RestClient buildClient(String baseUrl) {
        HttpClient jdkClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .build();
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(jdkClient);
        factory.setReadTimeout(Duration.ofSeconds(15));
        return RestClient.builder()
                .baseUrl(baseUrl)
                .requestFactory(factory)
                .build();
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
