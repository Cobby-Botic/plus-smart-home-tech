package ru.yandex.practicum.analyzer.processor;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.config.KafkaProperties;
import ru.yandex.practicum.analyzer.service.SnapshotService;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class SnapshotProcessor {

    private final Consumer<String, SensorsSnapshotAvro> snapshotConsumer;
    private final SnapshotService snapshotService;
    private final KafkaProperties properties;

    private final Map<TopicPartition, OffsetAndMetadata>
            currentOffsets = new HashMap<>();

    public void start() {
        try {
            snapshotConsumer.subscribe(
                    List.of(properties.getTopics().getSnapshots())
            );

            Duration pollTimeout = Duration.ofMillis(
                    properties.getConsumer().getPollTimeoutMs()
            );

            log.info("Snapshot processor started");

            while (true) {
                ConsumerRecords<String, SensorsSnapshotAvro> records =
                        snapshotConsumer.poll(pollTimeout);

                for (ConsumerRecord<String, SensorsSnapshotAvro> record
                        : records) {

                    if (record.value() != null) {
                        snapshotService.handle(record.value());
                    }

                    currentOffsets.put(
                            new TopicPartition(
                                    record.topic(),
                                    record.partition()
                            ),
                            new OffsetAndMetadata(
                                    record.offset() + 1
                            )
                    );
                }

                if (!records.isEmpty()) {
                    snapshotConsumer.commitAsync(
                            new HashMap<>(currentOffsets),
                            (offsets, exception) -> {
                                if (exception != null) {
                                    log.warn(
                                            "Failed to commit snapshot offsets",
                                            exception
                                    );
                                }
                            }
                    );
                }
            }

        } catch (WakeupException e) {
            log.info("Stopping snapshot processor");

        } catch (Exception e) {
            log.error("Snapshot processing failed", e);

        } finally {
            try {
                if (!currentOffsets.isEmpty()) {
                    snapshotConsumer.commitSync(currentOffsets);
                }
            } finally {
                snapshotConsumer.close();
                log.info("Snapshot processor stopped");
            }
        }
    }

    public void shutdown() {
        snapshotConsumer.wakeup();
    }
}