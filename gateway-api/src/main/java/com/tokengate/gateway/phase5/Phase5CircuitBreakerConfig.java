package com.tokengate.gateway.phase5;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/**
 * T5-1: Programmatic Resilience4j Circuit Breaker (core library only, no spring-boot3 starter).
 * Configured with failureRateThreshold=50%, slowCallRateThreshold=50%, slowCallDurationThreshold=3s,
 * slidingWindowSize=20, waitDurationInOpenState=15s, permittedNumberOfCallsInHalfOpenState=5.
 */
@Configuration
@Profile("phase5")
public class Phase5CircuitBreakerConfig {

    private static final Logger log = LoggerFactory.getLogger(Phase5CircuitBreakerConfig.class);

    @Bean
    public CircuitBreaker upstreamPrimaryCircuitBreaker(
            MeterRegistry meterRegistry,
            @Value("${tokengate.cb.wait-open-seconds:15}") long waitOpenSeconds,
            @Value("${tokengate.cb.sliding-window-size:20}") int slidingWindowSize,
            @Value("${tokengate.cb.min-calls:10}") int minimumNumberOfCalls) {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .failureRateThreshold(50.0f)
                .slowCallRateThreshold(50.0f)
                .slowCallDurationThreshold(Duration.ofSeconds(3))
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(slidingWindowSize)
                .minimumNumberOfCalls(minimumNumberOfCalls)
                .waitDurationInOpenState(Duration.ofSeconds(waitOpenSeconds))
                .permittedNumberOfCallsInHalfOpenState(5)
                .automaticTransitionFromOpenToHalfOpenEnabled(false)
                .build();

        CircuitBreakerRegistry registry = CircuitBreakerRegistry.of(config);
        CircuitBreaker cb = registry.circuitBreaker("upstream-primary");

        cb.getEventPublisher().onStateTransition(event ->
                log.warn("CircuitBreaker [upstream-primary] transition: {}", event.getStateTransition()));

        Gauge.builder("tokengate_circuitbreaker_state", cb, c -> switch (c.getState()) {
                    case CLOSED -> 0.0;
                    case OPEN, FORCED_OPEN -> 1.0;
                    case HALF_OPEN -> 2.0;
                    default -> -1.0;
                })
                .tag("name", "upstream-primary")
                .register(meterRegistry);

        return cb;
    }
}
