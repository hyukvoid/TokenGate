package com.tokengate.billing.consumer;

import com.tokengate.billing.model.UsageEventPayload;
import com.tokengate.billing.persistence.UsageBatchWriter;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * T3-2 & T3-3: Batch Kafka Consumer (max.poll.records=500, MANUAL_IMMEDIATE ack):
 * - Exponential backoff (1s -> 2s -> 4s, max 3 retries) on transient DB errors
 * - Single-record isolation on partial/permanent batch failure
 * - Publishes unrecoverable records to llm.usage.dlq with diagnostic headers
 */
@Component
public class UsageEventBatchConsumer {

    private static final Logger log = LoggerFactory.getLogger(UsageEventBatchConsumer.class);
    private static final long[] BACKOFF_MS = {1000L, 2000L, 4000L};

    private final UsageBatchWriter batchWriter;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final Counter persistedCounter;
    private final Counter dlqCounter;

    public UsageEventBatchConsumer(
            UsageBatchWriter batchWriter,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry) {
        this.batchWriter = batchWriter;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.persistedCounter = Counter.builder("tokengate_billing_persisted_total")
                .tag("mode", batchWriter.modeName())
                .register(meterRegistry);
        this.dlqCounter = Counter.builder("tokengate_billing_dlq_published_total")
                .register(meterRegistry);
    }

    @KafkaListener(
            topics = KafkaConsumerConfig.USAGE_EVENTS_TOPIC,
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void onBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        if (records == null || records.isEmpty()) {
            ack.acknowledge();
            return;
        }

        List<ParsedRecord> parsed = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            try {
                UsageEventPayload payload = objectMapper.readValue(record.value(), UsageEventPayload.class);
                if (payload.requestId() == null || payload.requestId().isBlank()) {
                    sendToDlq(record, "INVALID_PAYLOAD", "Missing request_id", 0);
                } else {
                    parsed.add(new ParsedRecord(record, payload));
                }
            } catch (Exception ex) {
                sendToDlq(record, ex.getClass().getSimpleName(), ex.getMessage(), 0);
            }
        }

        if (!parsed.isEmpty()) {
            List<UsageEventPayload> payloads = parsed.stream().map(ParsedRecord::payload).toList();
            try {
                int inserted = executeWithTransientRetry(() -> batchWriter.persistBatchAndDeductCredits(payloads));
                if (inserted > 0) {
                    persistedCounter.increment(inserted);
                }
            } catch (Exception batchEx) {
                log.warn("Batch persist failed for {} records ({}); isolating per-record",
                        parsed.size(), batchEx.getMessage());
                isolateRecordsIndividually(parsed);
            }
        }

        ack.acknowledge();
    }

    private void isolateRecordsIndividually(List<ParsedRecord> parsed) {
        for (ParsedRecord item : parsed) {
            int retriesUsed = 0;
            while (true) {
                try {
                    int inserted = batchWriter.persistBatchAndDeductCredits(List.of(item.payload()));
                    if (inserted > 0) {
                        persistedCounter.increment(inserted);
                    }
                    break;
                } catch (TransientDataAccessException transientEx) {
                    if (retriesUsed >= BACKOFF_MS.length) {
                        sendToDlq(item.record(), transientEx.getClass().getSimpleName(),
                                transientEx.getMessage(), retriesUsed);
                        break;
                    }
                    sleepQuietly(BACKOFF_MS[retriesUsed]);
                    retriesUsed++;
                } catch (Exception permanentEx) {
                    sendToDlq(item.record(), permanentEx.getClass().getSimpleName(),
                            permanentEx.getMessage(), retriesUsed);
                    break;
                }
            }
        }
    }

    private int executeWithTransientRetry(java.util.function.IntSupplier operation) {
        int attempt = 0;
        while (true) {
            try {
                return operation.getAsInt();
            } catch (TransientDataAccessException ex) {
                if (attempt >= BACKOFF_MS.length) {
                    throw ex;
                }
                sleepQuietly(BACKOFF_MS[attempt]);
                attempt++;
            }
        }
    }

    private void sendToDlq(
            ConsumerRecord<String, String> original,
            String errorType,
            String errorMessage,
            int retryCount) {
        String key = original.key() != null ? original.key() : "0";
        String value = original.value() != null ? original.value() : "{}";

        ProducerRecord<String, String> dlqRecord =
                new ProducerRecord<>(KafkaConsumerConfig.USAGE_DLQ_TOPIC, key, value);
        addHeader(dlqRecord, "X-Error-Type", errorType);
        addHeader(dlqRecord, "X-Error-Message", errorMessage != null ? errorMessage : "");
        addHeader(dlqRecord, "X-Retry-Count", String.valueOf(retryCount));
        addHeader(dlqRecord, "X-Original-Topic", original.topic());
        addHeader(dlqRecord, "X-Original-Partition", String.valueOf(original.partition()));
        addHeader(dlqRecord, "X-Original-Offset", String.valueOf(original.offset()));

        try {
            kafkaTemplate.send(dlqRecord).get();
            dlqCounter.increment();
        } catch (Exception ex) {
            log.error("Failed to publish record partition={} offset={} to DLQ",
                    original.partition(), original.offset(), ex);
        }
    }

    private static void addHeader(ProducerRecord<String, String> record, String key, String value) {
        record.headers().add(key, value.getBytes(StandardCharsets.UTF_8));
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private record ParsedRecord(ConsumerRecord<String, String> record, UsageEventPayload payload) {
    }
}
