package com.tokengate.mockllm.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.stereotype.Component;

@Component
public class FaultInjectionState {

    public record FaultConfig(
            @JsonProperty("override_enabled") boolean overrideEnabled,
            @JsonProperty("fail_rate") double failRate,
            @JsonProperty("fail_status") int failStatus,
            @JsonProperty("delay_ms") Integer delayMs
    ) {
        public static FaultConfig disabled() {
            return new FaultConfig(false, 0.0, 503, null);
        }
    }

    private final AtomicReference<FaultConfig> current = new AtomicReference<>(FaultConfig.disabled());

    public FaultConfig get() {
        return current.get();
    }

    public FaultConfig update(FaultConfig next) {
        FaultConfig normalized = next == null
                ? FaultConfig.disabled()
                : new FaultConfig(
                        next.overrideEnabled(),
                        Math.max(0.0, Math.min(1.0, next.failRate())),
                        (next.failStatus() == 429 || next.failStatus() == 503) ? next.failStatus() : 503,
                        next.delayMs()
                );
        current.set(normalized);
        return normalized;
    }
}
