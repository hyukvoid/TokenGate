package com.tokengate.mockllm;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.RestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MockCompletionControllerTest {

    @LocalServerPort
    private int port;

    @AfterEach
    void resetFaults() {
        RestClient.create("http://localhost:" + port)
                .post()
                .uri("/mock/admin/faults")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("override_enabled", false, "fail_rate", 0.0, "fail_status", 503))
                .retrieve()
                .toBodilessEntity();
    }

    @Test
    void returnsDeterministicJsonCompletion() {
        RestClient client = RestClient.create("http://localhost:" + port);

        ResponseEntity<Map> resp = client.post()
                .uri("/mock/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of(
                        "request_id", "req-001",
                        "model", "gpt-4o-mini-mock",
                        "prompt_tokens", 20,
                        "max_tokens", 32,
                        "delay_ms", 5,
                        "stream", false
                ))
                .retrieve()
                .toEntity(Map.class);

        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(resp.getBody()).isNotNull();
        assertThat(resp.getBody().get("id")).isEqualTo("chatcmpl-req-001");
        Map<?, ?> usage = (Map<?, ?>) resp.getBody().get("usage");
        assertThat(usage.get("prompt_tokens")).isEqualTo(20);
        assertThat(usage.get("completion_tokens")).isEqualTo(32);
        assertThat(usage.get("total_tokens")).isEqualTo(52);
    }

    @Test
    void simulates503And429FaultsViaAdminOverride() {
        RestClient client = RestClient.create("http://localhost:" + port);

        client.post()
                .uri("/mock/admin/faults")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("override_enabled", true, "fail_rate", 1.0, "fail_status", 503, "delay_ms", 0))
                .retrieve()
                .toBodilessEntity();

        try {
            client.post()
                    .uri("/mock/completions")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("model", "gpt-4o-mini-mock", "delay_ms", 0))
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 503");
        } catch (HttpServerErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        }

        client.post()
                .uri("/mock/admin/faults")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("override_enabled", true, "fail_rate", 1.0, "fail_status", 429, "delay_ms", 0))
                .retrieve()
                .toBodilessEntity();

        try {
            client.post()
                    .uri("/mock/completions")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("model", "gpt-4o-mini-mock", "delay_ms", 0))
                    .retrieve()
                    .toEntity(String.class);
            throw new AssertionError("Expected 429");
        } catch (HttpClientErrorException ex) {
            assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        }
    }
}
