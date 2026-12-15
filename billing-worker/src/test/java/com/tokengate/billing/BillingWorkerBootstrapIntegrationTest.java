package com.tokengate.billing;

import static org.assertj.core.api.Assertions.assertThat;

import com.tokengate.billing.support.AbstractBillingIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestClient;

class BillingWorkerBootstrapIntegrationTest extends AbstractBillingIntegrationTest {

    @LocalServerPort
    private int port;

    @Test
    void contextLoadsAndExposesPrometheusMetrics() {
        RestClient client = RestClient.create("http://localhost:" + port);

        ResponseEntity<String> response = client.get()
                .uri("/actuator/prometheus")
                .retrieve()
                .toEntity(String.class);

        assertThat(response.getStatusCode().is2xxSuccessful()).isTrue();
        assertThat(response.getBody()).contains("jvm_memory_used_bytes");
    }
}
