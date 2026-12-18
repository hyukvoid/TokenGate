package com.tokengate.gateway.phase4;

import com.tokengate.gateway.api.ChatCompletionRequest;
import com.tokengate.gateway.api.GatewayException;
import com.tokengate.gateway.common.logging.RequestIdMdcFilter;
import com.tokengate.gateway.domain.GatewayCalculations;
import com.tokengate.gateway.domain.ModelPricing;
import com.tokengate.gateway.phase2.RedisQuotaAndCreditService;
import com.tokengate.gateway.phase3.KafkaUsageEventPublisher;
import com.tokengate.gateway.phase3.UsageEventPayload;
import com.tokengate.gateway.strategy.ApiKeyAuthStrategy;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.lang.management.MemoryUsage;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * T4-1 & T4-2: Spring MVC SseEmitter streaming relay with:
 * - 120s emitter timeout, 15s idle keep-alive heartbeat
 * - Client early disconnect (Broken Pipe / Timeout / Error): cancels upstream stream immediately,
 *   settles partial emitted tokens, refunds unused TPM & credit, publishes status=CANCELLED
 * - Upstream mid-stream fault (drop_after_tokens / premature EOF): emits SSE error frame,
 *   refunds 100% (cost=0), publishes status=FAILED
 */
@Service
@Profile({"phase4", "phase5"})
public class SseStreamingService {

    private static final Logger log = LoggerFactory.getLogger(SseStreamingService.class);

    private static final long SSE_TIMEOUT_MS = 120_000L;
    private static final long HEARTBEAT_IDLE_NS = TimeUnit.SECONDS.toNanos(15);

    private final ApiKeyAuthStrategy authStrategy;
    private final RedisQuotaAndCreditService quotaService;
    private final UpstreamSseClient upstreamSseClient;
    private final KafkaUsageEventPublisher eventPublisher;
    private final ExecutorService sseRelayExecutor;
    private final ObjectMapper objectMapper;

    private final ScheduledExecutorService heartbeatScheduler =
            Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon(true).name("sse-heartbeat").factory());

    private final AtomicInteger activeConnections = new AtomicInteger(0);
    private final int maxConcurrentConnections;
    private final double heapGuardRatio;
    private final MemoryPoolMXBean oldGenPool;
    private final Counter completedCounter;
    private final Counter cancelledCounter;
    private final Counter failedCounter;
    private final Counter rejectedCounter;
    private final Timer ttftTimer;

    public SseStreamingService(
            ApiKeyAuthStrategy authStrategy,
            RedisQuotaAndCreditService quotaService,
            UpstreamSseClient upstreamSseClient,
            KafkaUsageEventPublisher eventPublisher,
            @Qualifier("sseRelayExecutor") ExecutorService sseRelayExecutor,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            @Value("${tokengate.sse.max-concurrent-connections:1000}") int maxConcurrentConnections,
            @Value("${tokengate.sse.heap-guard-ratio:0.80}") double heapGuardRatio) {
        this.authStrategy = authStrategy;
        this.quotaService = quotaService;
        this.upstreamSseClient = upstreamSseClient;
        this.eventPublisher = eventPublisher;
        this.sseRelayExecutor = sseRelayExecutor;
        this.objectMapper = objectMapper;
        this.maxConcurrentConnections = Math.max(1, maxConcurrentConnections);
        this.heapGuardRatio = heapGuardRatio;
        this.oldGenPool = ManagementFactory.getMemoryPoolMXBeans().stream()
                .filter(p -> p.getType() == MemoryType.HEAP)
                .filter(p -> {
                    String n = p.getName().toLowerCase();
                    return n.contains("old") || n.contains("tenured");
                })
                .findFirst()
                .orElse(null);

        Gauge.builder("tokengate_sse_active_connections", activeConnections, AtomicInteger::get)
                .register(meterRegistry);
        this.completedCounter = Counter.builder("tokengate_sse_completed_total").register(meterRegistry);
        this.cancelledCounter = Counter.builder("tokengate_sse_cancelled_total").register(meterRegistry);
        this.failedCounter = Counter.builder("tokengate_sse_failed_total").register(meterRegistry);
        this.rejectedCounter = Counter.builder("tokengate_sse_rejected_total").register(meterRegistry);
        this.ttftTimer = Timer.builder("tokengate_sse_ttft_seconds")
                .publishPercentileHistogram()
                .register(meterRegistry);
    }

    public SseStreamResult startStream(String rawApiKey, String requestId, ChatCompletionRequest request) {
        long startNanos = System.nanoTime();

        // 0. Concurrency & JVM Heap Pressure Bulkhead (prevents OOM / GC thrashing under -Xmx256m spikes)
        int currentActive = activeConnections.get();
        if (currentActive >= maxConcurrentConnections) {
            rejectedCounter.increment();
            throw GatewayException.serviceUnavailable(
                    "SSE concurrent connection limit reached (" + maxConcurrentConnections + ")", 5L);
        }
        if (currentActive >= 50 && heapGuardRatio > 0.0 && heapGuardRatio < 1.0) {
            if (isOldGenUnderPressure()) {
                rejectedCounter.increment();
                throw GatewayException.serviceUnavailable(
                        "SSE load shedding active due to JVM Old Gen heap pressure", 5L);
            }
        }

        ModelPricing pricing = ModelPricing.findByName(request.model())
                .orElseThrow(() -> GatewayException.badRequest("Unsupported model: " + request.model()));

        ApiKeyAuthStrategy.ApiKeyInfo keyInfo = authStrategy.authenticate(rawApiKey);
        MDC.put(RequestIdMdcFilter.MDC_API_KEY_ID, String.valueOf(keyInfo.id()));

        List<GatewayCalculations.MessagePart> parts = request.messages().stream()
                .map(m -> new GatewayCalculations.MessagePart(m.role(), m.content()))
                .toList();
        int promptTokens = GatewayCalculations.estimatePromptTokens(parts);
        int maxTokens = request.resolvedMaxTokens();
        int reservedTokens = promptTokens + maxTokens;
        long reservedCostMicros = pricing.calculateCostMicros(promptTokens, maxTokens);

        // 1. Atomic Lua RPM/TPM/Credit reservation BEFORE opening upstream stream
        RedisQuotaAndCreditService.Reservation reservation =
                quotaService.reserve(keyInfo, requestId, reservedTokens, reservedCostMicros);

        // 2. Open upstream HTTP SSE stream (initial handshake — failures refund 100% and return HTTP error)
        UpstreamSseClient.UpstreamStreamHandle handle;
        try {
            handle = openUpstreamStream(requestId, request, promptTokens);
        } catch (RuntimeException ex) {
            quotaService.settle(reservation, 0, 0L);
            throw ex;
        }

        // 3. Create SseEmitter and hand off streaming relay to configured Executor (Platform vs Virtual)
        SseEmitter emitter = new SseEmitter(SSE_TIMEOUT_MS);
        activeConnections.incrementAndGet();

        AtomicBoolean finished = new AtomicBoolean(false);
        AtomicInteger emittedTokens = new AtomicInteger(0);
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        AtomicReference<InputStream> streamRef = new AtomicReference<>(handle.bodyStream());
        AtomicReference<Thread> workerThreadRef = new AtomicReference<>();
        AtomicReference<ScheduledFuture<?>> heartbeatRef = new AtomicReference<>();
        ReentrantLock sendLock = new ReentrantLock();

        Runnable cleanupCommon = () -> {
            ScheduledFuture<?> hb = heartbeatRef.getAndSet(null);
            if (hb != null) {
                hb.cancel(false);
            }
            UpstreamSseClient.closeQuietly(streamRef.getAndSet(null));
            activeConnections.decrementAndGet();
        };

        Runnable onClientDisconnect = () -> {
            if (!finished.compareAndSet(false, true)) {
                return;
            }
            try {
                Thread worker = workerThreadRef.get();
                UpstreamSseClient.closeQuietly(streamRef.getAndSet(null));
                if (worker != null && worker != Thread.currentThread()) {
                    worker.interrupt();
                }

                int actualCompletion = emittedTokens.get();
                int actualTotal = promptTokens + actualCompletion;
                long actualCost = pricing.calculateCostMicros(promptTokens, actualCompletion);

                quotaService.settle(reservation, actualTotal, actualCost);
                int latencyMs = (int) ((System.nanoTime() - startNanos) / 1_000_000L);
                eventPublisher.publish(UsageEventPayload.v1(
                        requestId,
                        keyInfo.id(),
                        request.model(),
                        "CANCELLED",
                        promptTokens,
                        actualCompletion,
                        actualTotal,
                        actualCost,
                        latencyMs,
                        true,
                        handle.upstreamNode(),
                        Instant.now()
                ));
                cancelledCounter.increment();
            } finally {
                cleanupCommon.run();
                completeQuietly(emitter);
            }
        };

        emitter.onTimeout(onClientDisconnect);
        emitter.onError(ex -> onClientDisconnect.run());
        emitter.onCompletion(() -> {
            // Safety net in case container completes emitter without calling onError/onTimeout
            if (finished.compareAndSet(false, true)) {
                try {
                    UpstreamSseClient.closeQuietly(streamRef.getAndSet(null));
                    int actualCompletion = emittedTokens.get();
                    int actualTotal = promptTokens + actualCompletion;
                    long actualCost = pricing.calculateCostMicros(promptTokens, actualCompletion);
                    quotaService.settle(reservation, actualTotal, actualCost);
                    int latencyMs = (int) ((System.nanoTime() - startNanos) / 1_000_000L);
                    eventPublisher.publish(UsageEventPayload.v1(
                            requestId,
                            keyInfo.id(),
                            request.model(),
                            "CANCELLED",
                            promptTokens,
                            actualCompletion,
                            actualTotal,
                            actualCost,
                            latencyMs,
                            true,
                            handle.upstreamNode(),
                            Instant.now()
                    ));
                    cancelledCounter.increment();
                } finally {
                    cleanupCommon.run();
                }
            }
        });

        // Check idle time every second: a 5s poll can miss a 15s idle deadline until nearly 20s.
        // Serialize with relayStream via ReentrantLock and re-check activity after taking the lock.
        ScheduledFuture<?> hbFuture = heartbeatScheduler.scheduleAtFixedRate(() -> {
            if (finished.get()) {
                return;
            }
            if (System.nanoTime() - lastActivityNanos.get() >= HEARTBEAT_IDLE_NS) {
                sendLock.lock();
                try {
                    if (!finished.get() && System.nanoTime() - lastActivityNanos.get() >= HEARTBEAT_IDLE_NS) {
                        emitter.send(SseEmitter.event().comment("keep-alive"));
                        lastActivityNanos.set(System.nanoTime());
                    }
                } catch (Exception ex) {
                    onClientDisconnect.run();
                } finally {
                    sendLock.unlock();
                }
            }
        }, 1, 1, TimeUnit.SECONDS);
        heartbeatRef.set(hbFuture);

        sseRelayExecutor.execute(() -> {
            workerThreadRef.set(Thread.currentThread());
            MDC.put(RequestIdMdcFilter.MDC_REQUEST_ID, requestId);
            MDC.put(RequestIdMdcFilter.MDC_API_KEY_ID, String.valueOf(keyInfo.id()));
            try {
                relayStream(
                        handle,
                        emitter,
                        request,
                        requestId,
                        keyInfo,
                        pricing,
                        promptTokens,
                        reservation,
                        startNanos,
                        finished,
                        emittedTokens,
                        lastActivityNanos,
                        onClientDisconnect,
                        cleanupCommon,
                        sendLock
                );
            } finally {
                MDC.remove(RequestIdMdcFilter.MDC_REQUEST_ID);
                MDC.remove(RequestIdMdcFilter.MDC_API_KEY_ID);
            }
        });

        return new SseStreamResult(emitter, handle.upstreamNode());
    }

    protected UpstreamSseClient.UpstreamStreamHandle openUpstreamStream(
            String requestId,
            ChatCompletionRequest request,
            int promptTokens) {
        return upstreamSseClient.openStream(requestId, request, promptTokens);
    }

    private void relayStream(
            UpstreamSseClient.UpstreamStreamHandle handle,
            SseEmitter emitter,
            ChatCompletionRequest request,
            String requestId,
            ApiKeyAuthStrategy.ApiKeyInfo keyInfo,
            ModelPricing pricing,
            int promptTokens,
            RedisQuotaAndCreditService.Reservation reservation,
            long startNanos,
            AtomicBoolean finished,
            AtomicInteger emittedTokens,
            AtomicLong lastActivityNanos,
            Runnable onClientDisconnect,
            Runnable cleanupCommon,
            ReentrantLock sendLock) {
        boolean receivedDone = false;
        boolean recordedTtft = false;
        int finalPromptTokens = promptTokens;
        int finalCompletionTokens = -1;

        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(handle.bodyStream(), StandardCharsets.UTF_8))) {
            String line;
            while (!finished.get() && (line = reader.readLine()) != null) {
                if (line.isEmpty() || line.startsWith(":")) {
                    continue;
                }
                if (!line.startsWith("data:")) {
                    continue;
                }
                String data = line.substring(5).trim();

                if ("[DONE]".equals(data)) {
                    receivedDone = true;
                    sendLock.lock();
                    try {
                        emitter.send(SseEmitter.event().data("[DONE]"));
                        lastActivityNanos.set(System.nanoTime());
                    } catch (IOException | IllegalStateException clientEx) {
                        onClientDisconnect.run();
                        return;
                    } finally {
                        sendLock.unlock();
                    }
                    break;
                }

                // Track emitted tokens and final usage block
                if (!recordedTtft) {
                    ttftTimer.record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
                    recordedTtft = true;
                }

                boolean hasDeltaContent = false;
                try {
                    JsonNode root = objectMapper.readTree(data);
                    JsonNode usageNode = root.get("usage");
                    if (usageNode != null && usageNode.isObject()) {
                        if (usageNode.has("prompt_tokens")) {
                            finalPromptTokens = usageNode.get("prompt_tokens").asInt(promptTokens);
                        }
                        if (usageNode.has("completion_tokens")) {
                            finalCompletionTokens = usageNode.get("completion_tokens").asInt(-1);
                        }
                    }
                    JsonNode choices = root.get("choices");
                    if (choices != null && choices.isArray() && !choices.isEmpty()) {
                        JsonNode delta = choices.get(0).get("delta");
                        if (delta != null && delta.has("content") && !delta.get("content").isNull()) {
                            hasDeltaContent = true;
                        }
                    }
                } catch (Exception ignored) {
                }

                sendLock.lock();
                try {
                    emitter.send(SseEmitter.event().data(data));
                    lastActivityNanos.set(System.nanoTime());
                    if (hasDeltaContent) {
                        emittedTokens.incrementAndGet();
                    }
                } catch (IOException | IllegalStateException clientEx) {
                    // Client closed socket (Broken Pipe / Abort)
                    onClientDisconnect.run();
                    return;
                } finally {
                    sendLock.unlock();
                }
            }

            if (finished.get()) {
                return;
            }

            if (!receivedDone) {
                // Premature upstream EOF without [DONE] -> upstream mid-stream fault
                handleUpstreamMidStreamFault(
                        emitter, request, requestId, keyInfo, reservation, handle.upstreamNode(),
                        startNanos, finished, cleanupCommon, "Upstream stream terminated before [DONE]");
                return;
            }

            // Normal completion
            if (finished.compareAndSet(false, true)) {
                try {
                    int actualCompletion = finalCompletionTokens >= 0 ? finalCompletionTokens : emittedTokens.get();
                    int actualTotal = finalPromptTokens + actualCompletion;
                    long actualCost = pricing.calculateCostMicros(finalPromptTokens, actualCompletion);

                    quotaService.settle(reservation, actualTotal, actualCost);
                    int latencyMs = (int) ((System.nanoTime() - startNanos) / 1_000_000L);
                    eventPublisher.publish(UsageEventPayload.v1(
                            requestId,
                            keyInfo.id(),
                            request.model(),
                            "COMPLETED",
                            finalPromptTokens,
                            actualCompletion,
                            actualTotal,
                            actualCost,
                            latencyMs,
                            true,
                            handle.upstreamNode(),
                            Instant.now()
                    ));
                    completedCounter.increment();
                } finally {
                    cleanupCommon.run();
                    completeQuietly(emitter);
                }
            }
        } catch (IOException upstreamEx) {
            if (finished.get()) {
                return;
            }
            // Mid-stream upstream read error / socket drop -> 100% refund & SSE error frame
            handleUpstreamMidStreamFault(
                    emitter, request, requestId, keyInfo, reservation, handle.upstreamNode(),
                    startNanos, finished, cleanupCommon, "Upstream stream interrupted: " + upstreamEx.getMessage());
        } catch (Exception unexpected) {
            if (finished.get()) {
                return;
            }
            log.warn("Unexpected SSE relay error for request_id={}: {}", requestId, unexpected.getMessage());
            handleUpstreamMidStreamFault(
                    emitter, request, requestId, keyInfo, reservation, handle.upstreamNode(),
                    startNanos, finished, cleanupCommon, "Stream relay error");
        }
    }

    private void handleUpstreamMidStreamFault(
            SseEmitter emitter,
            ChatCompletionRequest request,
            String requestId,
            ApiKeyAuthStrategy.ApiKeyInfo keyInfo,
            RedisQuotaAndCreditService.Reservation reservation,
            String upstreamNode,
            long startNanos,
            AtomicBoolean finished,
            Runnable cleanupCommon,
            String message) {
        if (!finished.compareAndSet(false, true)) {
            return;
        }
        try {
            try {
                String errorJson = objectMapper.writeValueAsString(Map.of(
                        "error", Map.of(
                                "code", "UPSTREAM_STREAM_INTERRUPTED",
                                "type", "upstream_error",
                                "message", message,
                                "request_id", requestId
                        )
                ));
                emitter.send(SseEmitter.event().name("error").data(errorJson));
            } catch (Exception ignored) {
            }

            // Record mid-stream fault in Circuit Breaker stats (no re-streaming from backup)
            upstreamSseClient.recordMidStreamFault(
                    upstreamNode, System.nanoTime() - startNanos, new IOException(message));

            // Upstream fault -> 100% full refund (cost = 0, tokens = 0)
            quotaService.settle(reservation, 0, 0L);
            int latencyMs = (int) ((System.nanoTime() - startNanos) / 1_000_000L);
            eventPublisher.publish(UsageEventPayload.v1(
                    requestId,
                    keyInfo.id(),
                    request.model(),
                    "FAILED",
                    0,
                    0,
                    0,
                    0L,
                    latencyMs,
                    true,
                    upstreamNode,
                    Instant.now()
            ));
            failedCounter.increment();
        } finally {
            cleanupCommon.run();
            completeQuietly(emitter);
        }
    }

    private static void completeQuietly(SseEmitter emitter) {
        try {
            emitter.complete();
        } catch (Exception ignored) {
        }
    }

    private boolean isOldGenUnderPressure() {
        long maxHeap = Runtime.getRuntime().maxMemory();
        if (oldGenPool != null) {
            MemoryUsage usage = oldGenPool.getUsage();
            long poolMax = usage.getMax() > 0 ? usage.getMax() : maxHeap;
            return poolMax > 0 && ((double) usage.getUsed() / (double) poolMax) >= heapGuardRatio;
        }
        Runtime rt = Runtime.getRuntime();
        long usedHeap = rt.totalMemory() - rt.freeMemory();
        return maxHeap > 0 && ((double) usedHeap / (double) maxHeap) >= heapGuardRatio;
    }

    public int getActiveConnections() {
        return activeConnections.get();
    }

    @PreDestroy
    public void shutdown() {
        heartbeatScheduler.shutdownNow();
    }

    public record SseStreamResult(
            SseEmitter emitter,
            String upstreamNode
    ) {
    }
}
