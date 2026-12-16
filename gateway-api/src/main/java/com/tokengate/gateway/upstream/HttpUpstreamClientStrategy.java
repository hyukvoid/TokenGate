package com.tokengate.gateway.upstream;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.ChatCompletionResponse;
import com.tokengate.gateway.api.GatewayException;
import com.tokengate.gateway.strategy.UpstreamClientStrategy;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

@Component
public class HttpUpstreamClientStrategy implements UpstreamClientStrategy {

    private final RestClient primaryClient;

    public HttpUpstreamClientStrategy(
            @Value("${tokengate.upstream.primary-url:http://localhost:8090}") String primaryUrl) {
        HttpClient jdkClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2))
                .build();
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(jdkClient);
        factory.setReadTimeout(Duration.ofSeconds(15));
        this.primaryClient = RestClient.builder()
                .baseUrl(primaryUrl)
                .requestFactory(factory)
                .build();
    }

    @Override
    public UpstreamJsonResult completeJson(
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

        try {
            ChatCompletionResponse response = primaryClient.post()
                    .uri("/mock/completions")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(payload)
                    .retrieve()
                    .body(ChatCompletionResponse.class);
            if (response == null || response.usage() == null) {
                throw GatewayException.badGateway("Empty or malformed response from upstream");
            }
            return new UpstreamJsonResult(response, "primary");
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
}
