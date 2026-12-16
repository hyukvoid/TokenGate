package com.tokengate.gateway.phase3;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * T3-1: Asynchronous Kafka UsageEvent publisher with 3-tier failure defense:
 * - Tier 1: Kafka Producer async send with internal retries (retries=3, delivery.timeout.ms=5000)
 * - Tier 2: Redis Fallback List (tg:fallback:usage_events, cap 100k) drained every 5s (batch 100)
 * - Tier 3: Bounded local in-memory queue (10k) flushed by dedicated writer thread to ./logs/usage-fallback.ndjson
 */
@Component
@Profile({"phase3", "phase4", "phase5"})
public class KafkaUsageEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaUsageEventPublisher.class);

    public static final String REDIS_FALLBACK_KEY = "tg:fallback:usage_events";
    private static final long REDIS_FALLBACK_MAX_SIZE = 100_000L;
    private static final int DRAIN_BATCH_SIZE = 500;
    private static final int LOCAL_QUEUE_CAPACITY = 10_000;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final Path localFallbackPath;
    private final BlockingQueue<String> localQueue = new ArrayBlockingQueue<>(LOCAL_QUEUE_CAPACITY);
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Thread diskWriterThread;

    private final Counter publishedCounter;
    private final Counter fallbackPushedCounter;
    private final Counter fallbackDrainedCounter;
    private final Counter droppedCounter;

    public KafkaUsageEventPublisher(
            KafkaTemplate<String, String> kafkaTemplate,
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            @Value("${tokengate.kafka.local-fallback-file:./logs/usage-fallback.ndjson}") String localFallbackFile) {
        this.kafkaTemplate = kafkaTemplate;
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.localFallbackPath = Path.of(localFallbackFile);

        this.publishedCounter = Counter.builder("tokengate_usage_events_published_total").register(meterRegistry);
        this.fallbackPushedCounter = Counter.builder("tokengate_kafka_fallback_pushed_total").register(meterRegistry);
        this.fallbackDrainedCounter = Counter.builder("tokengate_kafka_fallback_drained_total").register(meterRegistry);
        this.droppedCounter = Counter.builder("tokengate_usage_event_dropped_total").register(meterRegistry);

        this.diskWriterThread = Thread.ofPlatform()
                .daemon(true)
                .name("usage-fallback-disk-writer")
                .start(this::runDiskWriterLoop);
    }

    public void publish(UsageEventPayload event) {
        String key = String.valueOf(event.apiKeyId());
        String json = objectMapper.writeValueAsString(event);

        try {
            kafkaTemplate.send(KafkaTopicConfig.USAGE_EVENTS_TOPIC, key, json)
                    .whenComplete((result, ex) -> {
                        if (ex == null) {
                            publishedCounter.increment();
                        } else {
                            log.warn("Kafka async publish failed for request_id={}, routing to fallback: {}",
                                    event.requestId(), ex.getMessage());
                            routeToFallback(json);
                        }
                    });
        } catch (Exception ex) {
            log.warn("Kafka synchronous send error for request_id={}, routing to fallback: {}",
                    event.requestId(), ex.getMessage());
            routeToFallback(json);
        }
    }

    public void routeToFallback(String json) {
        try {
            Long size = redisTemplate.opsForList().rightPush(REDIS_FALLBACK_KEY, json);
            fallbackPushedCounter.increment();
            if (size != null && size > REDIS_FALLBACK_MAX_SIZE) {
                redisTemplate.opsForList().trim(REDIS_FALLBACK_KEY, -REDIS_FALLBACK_MAX_SIZE, -1);
            }
        } catch (Exception redisEx) {
            log.warn("Redis fallback list unavailable, routing to local NDJSON queue: {}", redisEx.getMessage());
            if (!localQueue.offer(json)) {
                droppedCounter.increment();
                log.error("Local fallback ring buffer full (cap={}); dropping usage event", LOCAL_QUEUE_CAPACITY);
            }
        }
    }

    @Scheduled(fixedDelay = 2_000L)
    public void scheduledDrainRedisFallback() {
        while (drainRedisFallbackOnce() == DRAIN_BATCH_SIZE) {
            // Continue draining until backlog is cleared or broker is unavailable
        }
    }

    public int drainRedisFallbackOnce() {
        int drained = 0;
        for (int i = 0; i < DRAIN_BATCH_SIZE; i++) {
            String json;
            try {
                json = redisTemplate.opsForList().leftPop(REDIS_FALLBACK_KEY);
            } catch (Exception ex) {
                break;
            }
            if (json == null) {
                break;
            }
            String partitionKey = extractApiKeyId(json);
            try {
                kafkaTemplate.send(KafkaTopicConfig.USAGE_EVENTS_TOPIC, partitionKey, json)
                        .get(3, TimeUnit.SECONDS);
                fallbackDrainedCounter.increment();
                drained++;
            } catch (Exception ex) {
                // Kafka still unavailable: push back to head of list and stop draining this tick
                try {
                    redisTemplate.opsForList().leftPush(REDIS_FALLBACK_KEY, json);
                } catch (Exception pushBackEx) {
                    if (!localQueue.offer(json)) {
                        droppedCounter.increment();
                    }
                }
                log.warn("Kafka fallback drain paused (broker unavailable): {}", ex.getMessage());
                break;
            }
        }
        return drained;
    }

    private String extractApiKeyId(String json) {
        try {
            JsonNode node = objectMapper.readTree(json);
            if (node.has("api_key_id")) {
                return node.get("api_key_id").asString();
            }
        } catch (Exception ignored) {
        }
        return "0";
    }

    private void runDiskWriterLoop() {
        while (running.get() || !localQueue.isEmpty()) {
            try {
                String line = localQueue.poll(1, TimeUnit.SECONDS);
                if (line == null) {
                    continue;
                }
                appendToDisk(line);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception ex) {
                log.error("Failed writing fallback NDJSON event", ex);
            }
        }
    }

    private void appendToDisk(String line) throws IOException {
        Path parent = localFallbackPath.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        try (BufferedWriter writer = Files.newBufferedWriter(
                localFallbackPath,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND)) {
            writer.write(line);
            writer.newLine();
        }
    }

    @PreDestroy
    public void shutdown() {
        running.set(false);
        diskWriterThread.interrupt();
    }
}
