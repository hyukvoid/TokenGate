package com.tokengate.billing.consumer;

import com.tokengate.billing.persistence.FailedEventRepository;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * T3-3: Consumes llm.usage.dlq and persists failed events into MySQL failed_events (status = PENDING).
 */
@Component
public class UsageDlqConsumer {

    private static final Logger log = LoggerFactory.getLogger(UsageDlqConsumer.class);

    private final FailedEventRepository failedEventRepository;
    private final ObjectMapper objectMapper;

    public UsageDlqConsumer(FailedEventRepository failedEventRepository, ObjectMapper objectMapper) {
        this.failedEventRepository = failedEventRepository;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = KafkaConsumerConfig.USAGE_DLQ_TOPIC,
            groupId = "tokengate-billing-dlq-worker",
            containerFactory = "dlqKafkaListenerContainerFactory"
    )
    public void onDlqRecord(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String topic = headerOrDefault(record, "X-Original-Topic", KafkaConsumerConfig.USAGE_EVENTS_TOPIC);
        int partition = parseIntOrDefault(headerOrDefault(record, "X-Original-Partition", "0"), 0);
        long offset = parseLongOrDefault(headerOrDefault(record, "X-Original-Offset", "0"), 0L);
        String errorType = headerOrDefault(record, "X-Error-Type", "UNKNOWN");
        String errorMessage = headerOrDefault(record, "X-Error-Message", "");
        int retryCount = parseIntOrDefault(headerOrDefault(record, "X-Retry-Count", "0"), 0);

        String rawPayload = record.value() != null ? record.value() : "{}";
        String validJsonPayload = ensureValidJson(rawPayload);

        Long apiKeyId = null;
        String requestId = null;
        try {
            JsonNode node = objectMapper.readTree(validJsonPayload);
            if (node.has("api_key_id") && node.get("api_key_id").isNumber()) {
                apiKeyId = node.get("api_key_id").asLong();
            }
            if (node.has("request_id") && node.get("request_id").isString()) {
                requestId = node.get("request_id").asString();
            }
        } catch (Exception ignored) {
        }

        String eventId = UUID.randomUUID().toString();
        failedEventRepository.savePending(
                eventId,
                topic,
                partition,
                offset,
                apiKeyId,
                requestId,
                validJsonPayload,
                errorType,
                errorMessage,
                retryCount
        );
        log.info("Persisted DLQ record to failed_events: event_id={}, request_id={}, error_type={}",
                eventId, requestId, errorType);

        ack.acknowledge();
    }

    private String ensureValidJson(String raw) {
        try {
            objectMapper.readTree(raw);
            return raw;
        } catch (Exception ex) {
            return objectMapper.writeValueAsString(java.util.Map.of("raw_payload", raw));
        }
    }

    private static String headerOrDefault(ConsumerRecord<?, ?> record, String name, String fallback) {
        Header h = record.headers().lastHeader(name);
        if (h == null || h.value() == null) {
            return fallback;
        }
        return new String(h.value(), StandardCharsets.UTF_8);
    }

    private static int parseIntOrDefault(String val, int fallback) {
        try {
            return Integer.parseInt(val);
        } catch (NumberFormatException ex) {
            return fallback;
        }
    }

    private static long parseLongOrDefault(String val, long fallback) {
        try {
            return Long.parseLong(val);
        } catch (NumberFormatException ex) {
            return fallback;
        }
    }
}
