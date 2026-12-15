package com.tokengate.gateway.phase3;

import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
@Profile({"phase3", "phase4", "phase5"})
public class KafkaTopicConfig {

    public static final String USAGE_EVENTS_TOPIC = "llm.usage.events";
    public static final String USAGE_DLQ_TOPIC = "llm.usage.dlq";

    @Bean
    public NewTopic usageEventsTopic(
            @Value("${tokengate.kafka.usage-events-partitions:6}") int partitions) {
        return TopicBuilder.name(USAGE_EVENTS_TOPIC)
                .partitions(partitions)
                .replicas(1)
                .configs(Map.of(
                        TopicConfig.RETENTION_MS_CONFIG, "604800000",
                        TopicConfig.COMPRESSION_TYPE_CONFIG, "lz4"
                ))
                .build();
    }

    @Bean
    public NewTopic usageDlqTopic() {
        return TopicBuilder.name(USAGE_DLQ_TOPIC)
                .partitions(3)
                .replicas(1)
                .configs(Map.of(
                        TopicConfig.RETENTION_MS_CONFIG, "2592000000",
                        TopicConfig.COMPRESSION_TYPE_CONFIG, "lz4"
                ))
                .build();
    }
}
