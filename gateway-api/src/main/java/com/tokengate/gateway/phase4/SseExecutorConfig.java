package com.tokengate.gateway.phase4;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/**
 * T4-4: Switches SseEmitter relay Executor alongside Tomcat threads:
 * - thread-platform: Fixed 200 Platform ThreadPool
 * - thread-virtual (or default in phase4/phase5): Java 25 VirtualThreadPerTaskExecutor
 */
@Configuration
@Profile({"phase4", "phase5"})
public class SseExecutorConfig {

    @Bean(name = "sseRelayExecutor", destroyMethod = "shutdownNow")
    @Profile("thread-platform")
    public ExecutorService platformSseRelayExecutor() {
        return Executors.newFixedThreadPool(200, Thread.ofPlatform().name("sse-platform-", 0).factory());
    }

    @Bean(name = "sseRelayExecutor", destroyMethod = "shutdownNow")
    @Profile("!thread-platform")
    public ExecutorService virtualSseRelayExecutor() {
        return Executors.newVirtualThreadPerTaskExecutor();
    }
}
