package ru.yandex.practicum.analyzer.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Getter
@Setter
@ConfigurationProperties(prefix = "analyzer.kafka")
public class KafkaProperties {

    private String bootstrapServers;
    private Consumer consumer = new Consumer();
    private Topics topics = new Topics();

    @Getter
    @Setter
    public static class Consumer {
        private String autoOffsetReset;
        private boolean enableAutoCommit;
        private int maxPollRecords;
        private long pollTimeoutMs;
        private String hubsGroupId;
        private String snapshotsGroupId;
    }

    @Getter
    @Setter
    public static class Topics {
        private String hubs;
        private String snapshots;
    }
}