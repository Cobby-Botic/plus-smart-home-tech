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
import ru.yandex.practicum.analyzer.service.HubEventService;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class HubEventProcessor implements Runnable {

    private final Consumer<String, HubEventAvro> hubEventConsumer;
    private final HubEventService hubEventService;
    private final KafkaProperties properties;

    private final Map<TopicPartition, OffsetAndMetadata>
            currentOffsets = new HashMap<>();

    @Override
    public void run() {
        try {
            hubEventConsumer.subscribe(
                    List.of(properties.getTopics().getHubs())
            );

            Duration pollTimeout = Duration.ofMillis(
                    properties.getConsumer().getPollTimeoutMs()
            );

            log.info("Hub event processor started");

            while (true) {
                ConsumerRecords<String, HubEventAvro> records =
                        hubEventConsumer.poll(pollTimeout);

                for (ConsumerRecord<String, HubEventAvro> record
                        : records) {

                    if (record.value() != null) {
                        hubEventService.handle(record.value());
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
                    hubEventConsumer.commitAsync(
                            new HashMap<>(currentOffsets),
                            (offsets, exception) -> {
                                if (exception != null) {
                                    log.warn(
                                            "Failed to commit hub offsets",
                                            exception
                                    );
                                }
                            }
                    );
                }
            }

        } catch (WakeupException e) {
            log.info("Stopping hub event processor");

        } catch (Exception e) {
            log.error("Hub event processing failed", e);

        } finally {
            try {
                if (!currentOffsets.isEmpty()) {
                    hubEventConsumer.commitSync(currentOffsets);
                }
            } finally {
                hubEventConsumer.close();
                log.info("Hub event processor stopped");
            }
        }
    }

    public void shutdown() {
        hubEventConsumer.wakeup();
    }
}