package com.tokengate.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import com.tokengate.gateway.common.logging.RequestIdMdcFilter;
import com.tokengate.gateway.support.AbstractIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.client.RestClient;

class GatewayBootstrapIntegrationTest extends AbstractIntegrationTest {

    @LocalServerPort
    private int port;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Test
    void flywayMigratesSchemaAndSeeds1002ApiKeys() {
        Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM api_keys", Integer.class);
        assertThat(count).isEqualTo(1002);

        Integer hotCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM api_keys WHERE key_prefix LIKE 'tg_bench_hot_%'", Integer.class);
        assertThat(hotCount).isEqualTo(2);
    }

    @Test
    void redisConnectionIsHealthy() {
        redisTemplate.opsForValue().set("tg:smoke:ping", "pong");
        assertThat(redisTemplate.opsForValue().get("tg:smoke:ping")).isEqualTo("pong");
    }

    @Test
    void actuatorEndpointsAndRequestIdHeaderWork() {
        RestClient client = RestClient.create("http://localhost:" + port);

        ResponseEntity<String> healthResp = client.get()
                .uri("/actuator/health")
                .retrieve()
                .toEntity(String.class);

        assertThat(healthResp.getStatusCode().is2xxSuccessful()).isTrue();
        assertThat(healthResp.getHeaders().getFirst(RequestIdMdcFilter.REQUEST_ID_HEADER))
                .isNotBlank();

        ResponseEntity<String> prometheusResp = client.get()
                .uri("/actuator/prometheus")
                .header(RequestIdMdcFilter.REQUEST_ID_HEADER, "req-smoke-001")
                .retrieve()
                .toEntity(String.class);

        assertThat(prometheusResp.getStatusCode().is2xxSuccessful()).isTrue();
        assertThat(prometheusResp.getHeaders().getFirst(RequestIdMdcFilter.REQUEST_ID_HEADER))
                .isEqualTo("req-smoke-001");
        assertThat(prometheusResp.getBody()).contains("jvm_memory_used_bytes");
    }
}
