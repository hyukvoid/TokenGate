package com.tokengate.gateway.verification;

import static org.assertj.core.api.Assertions.assertThat;

import com.tokengate.gateway.phase3.KafkaUsageEventPublisher;
import com.tokengate.gateway.phase3.UsageEventPayload;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Domain 5 (Gateway side): Partition Routing & 3-Tier Kafka Publish Failure Fallback (TC-041, TC-047, TC-048, TC-049).
 */
class KafkaFallbackVerificationTest extends AbstractPhase5VerificationTest {

    @Autowired
    private KafkaUsageEventPublisher publisher;

    @Test
    void tc041_sameApiKeyIdRoutesAll100EventsToSinglePartitionInOrder() {
        String batchTag = "tc041-" + System.nanoTime() + "-";
        for (int i = 0; i < 100; i++) {
            publisher.publish(UsageEventPayload.v1(
                    batchTag + i, 777L, "gpt-4o-mini-mock", "COMPLETED",
                    10, 20, 30, 15L, 25, false, "primary", Instant.now()));
        }

        List<ConsumerRecord<String, String>> records = pollKafkaRecordsMatching(batchTag, 100, 15_000L);
        assertThat(records).hasSize(100);
        Set<Integer> partitions = records.stream().map(ConsumerRecord::partition).collect(Collectors.toSet());
        assertThat(partitions).hasSize(1);
        long prevOffset = -1L;
        for (ConsumerRecord<String, String> rec : records) {
            assertThat(rec.key()).isEqualTo("777");
            assertThat(rec.offset()).isGreaterThan(prevOffset);
            prevOffset = rec.offset();
        }
    }

    @Test
    void tc047_kafkaFailureRoutesToTier2RedisFallbackAndDrainsZeroLoss() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> brokenKafka = Mockito.mock(KafkaTemplate.class);
        Mockito.when(brokenKafka.send(Mockito.anyString(), Mockito.anyString(), Mockito.anyString()))
                .thenReturn(CompletableFuture.failedFuture(new KafkaException("Simulated broker down")));

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        KafkaUsageEventPublisher failingPub = new KafkaUsageEventPublisher(
                brokenKafka, redisTemplate, objectMapper, registry, "./logs/tc047-unused.ndjson");

        String tag = "tc047-" + System.nanoTime() + "-";
        for (int i = 0; i < 15; i++) {
            failingPub.publish(UsageEventPayload.v1(
                    tag + i, 55L, "gpt-4o-mini-mock", "COMPLETED",
                    10, 10, 20, 10L, 12, false, "primary", Instant.now()));
        }
        failingPub.shutdown();

        assertThat(redisTemplate.opsForList().size(KafkaUsageEventPublisher.REDIS_FALLBACK_KEY)).isEqualTo(15L);
        assertThat(registry.counter("tokengate_kafka_fallback_pushed_total").count()).isEqualTo(15.0);

        // Drain using healthy Spring-managed publisher into real Kafka
        int drained = publisher.drainRedisFallbackOnce();
        assertThat(drained).isEqualTo(15);
        assertThat(redisTemplate.opsForList().size(KafkaUsageEventPublisher.REDIS_FALLBACK_KEY)).isEqualTo(0L);

        List<ConsumerRecord<String, String>> recovered = pollKafkaRecordsMatching(tag, 15, 10_000L);
        assertThat(recovered).hasSize(15);
    }

    @Test
    void tc048_redisFallbackListEnforces100kCapAndTracksMetrics() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> noopKafka = Mockito.mock(KafkaTemplate.class);
        StringRedisTemplate mockRedis = Mockito.mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        ListOperations<String, String> listOps = Mockito.mock(ListOperations.class);
        Mockito.when(mockRedis.opsForList()).thenReturn(listOps);
        Mockito.when(listOps.rightPush(Mockito.eq(KafkaUsageEventPublisher.REDIS_FALLBACK_KEY), Mockito.anyString()))
                .thenReturn(100_005L);

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        KafkaUsageEventPublisher pub = new KafkaUsageEventPublisher(
                noopKafka, mockRedis, objectMapper, registry, "./logs/tc048-unused.ndjson");
        try {
            pub.routeToFallback("{\"request_id\":\"tc048-cap\",\"api_key_id\":1}");
            Mockito.verify(listOps).trim(KafkaUsageEventPublisher.REDIS_FALLBACK_KEY, -100_000L, -1L);
            assertThat(registry.counter("tokengate_kafka_fallback_pushed_total").count()).isEqualTo(1.0);
        } finally {
            pub.shutdown();
        }
    }

    @Test
    void tc049_kafkaAndRedisBothDownRouteToTier3LocalNdjsonFile(@TempDir Path tempDir) throws Exception {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> brokenKafka = Mockito.mock(KafkaTemplate.class);
        Mockito.when(brokenKafka.send(Mockito.anyString(), Mockito.anyString(), Mockito.anyString()))
                .thenThrow(new KafkaException("Kafka down"));

        StringRedisTemplate brokenRedis = Mockito.mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        ListOperations<String, String> brokenList = Mockito.mock(ListOperations.class);
        Mockito.when(brokenRedis.opsForList()).thenReturn(brokenList);
        Mockito.when(brokenList.rightPush(Mockito.anyString(), Mockito.anyString()))
                .thenThrow(new QueryTimeoutException("Redis down"));

        Path ndjson = tempDir.resolve("usage-fallback.ndjson");
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        KafkaUsageEventPublisher pub = new KafkaUsageEventPublisher(
                brokenKafka, brokenRedis, objectMapper, registry, ndjson.toString());

        for (int i = 0; i < 5; i++) {
            pub.publish(UsageEventPayload.v1(
                    "tc049-ndjson-" + i, 99L, "gpt-4o-mini-mock", "COMPLETED",
                    10, 10, 20, 10L, 15, false, "primary", Instant.now()));
        }

        // Wait for daemon disk writer thread to flush all 5 NDJSON lines
        long deadline = System.currentTimeMillis() + 5_000L;
        List<String> lines = List.of();
        while (System.currentTimeMillis() < deadline) {
            if (Files.exists(ndjson)) {
                lines = Files.readAllLines(ndjson);
                if (lines.size() >= 5) {
                    break;
                }
            }
            Thread.sleep(100L);
        }
        pub.shutdown();

        assertThat(lines).hasSize(5);
        assertThat(lines.get(0)).contains("tc049-ndjson-0");
        assertThat(lines.get(4)).contains("tc049-ndjson-4");
        assertThat(registry.counter("tokengate_usage_event_dropped_total").count()).isEqualTo(0.0);
    }
}
