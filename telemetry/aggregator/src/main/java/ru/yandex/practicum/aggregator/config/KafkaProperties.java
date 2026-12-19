package ru.yandex.practicum.aggregator.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Getter
@Setter
@ConfigurationProperties(prefix = "aggregator.kafka")
public class KafkaProperties {

    private String bootstrapServers;

    private Consumer consumer = new Consumer();
    private Producer producer = new Producer();
    private Topics topics = new Topics();

    @Getter
    @Setter
    public static class Consumer {
        private String groupId;
        private String clientId;
        private String autoOffsetReset;
        private boolean enableAutoCommit;
        private int maxPollRecords;
        private long pollTimeoutMs;
    }

    @Getter
    @Setter
    public static class Producer {
        private String clientId;
        private String acks;
        private boolean enableIdempotence;
        private int lingerMs;
    }

    @Getter
    @Setter
    public static class Topics {
        private String sensors;
        private String snapshots;
    }
}