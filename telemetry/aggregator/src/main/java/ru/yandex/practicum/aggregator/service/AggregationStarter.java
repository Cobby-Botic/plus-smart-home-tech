package ru.yandex.practicum.aggregator.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.aggregator.config.KafkaProperties;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;

@Slf4j
@Component
@RequiredArgsConstructor
public class AggregationStarter {

    private final Consumer<String, SensorEventAvro> consumer;
    private final Producer<String, SpecificRecord> producer;
    private final SnapshotService snapshotService;
    private final KafkaProperties properties;

    private final Map<TopicPartition, OffsetAndMetadata> currentOffsets =
            new HashMap<>();

    private final CountDownLatch shutdownLatch = new CountDownLatch(1);

    public void start() {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();

            try {
                shutdownLatch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));

        try {
            consumer.subscribe(List.of(properties.getTopics().getSensors()));

            Duration pollTimeout = Duration.ofMillis(
                    properties.getConsumer().getPollTimeoutMs()
            );

            log.info("Aggregator started");

            while (true) {
                ConsumerRecords<String, SensorEventAvro> records =
                        consumer.poll(pollTimeout);

                for (ConsumerRecord<String, SensorEventAvro> record : records) {
                    handleRecord(record);

                    currentOffsets.put(
                            new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1)
                    );
                }

                if (!records.isEmpty()) {
                    consumer.commitAsync(
                            new HashMap<>(currentOffsets),
                            (offsets, exception) -> {
                                if (exception != null) {
                                    log.warn(
                                            "Failed to commit offsets: {}",
                                            offsets,
                                            exception
                                    );
                                }
                            }
                    );
                }
            }

        } catch (WakeupException ignored) {
            log.info("Aggregator shutdown requested");
        } catch (Exception e) {
            log.error("Failed to process sensor events", e);
        } finally {
            try {
                producer.flush();

                if (!currentOffsets.isEmpty()) {
                    consumer.commitSync(currentOffsets);
                }
            } finally {
                try {
                    log.info("Closing Kafka consumer");
                    consumer.close();
                } finally {
                    try {
                        log.info("Closing Kafka producer");
                        producer.close();
                    } finally {
                        shutdownLatch.countDown();
                    }
                }
            }
        }
    }

    private void handleRecord(
            ConsumerRecord<String, SensorEventAvro> record
    ) throws Exception {

        SensorEventAvro event = record.value();

        if (event == null) {
            return;
        }

        Optional<SensorsSnapshotAvro> updatedSnapshot =
                snapshotService.updateState(event);

        if (updatedSnapshot.isPresent()) {
            SensorsSnapshotAvro snapshot = updatedSnapshot.get();

            ProducerRecord<String, SpecificRecord> producerRecord =
                    new ProducerRecord<>(
                            properties.getTopics().getSnapshots(),
                            null,
                            snapshot.getTimestamp().toEpochMilli(),
                            snapshot.getHubId(),
                            snapshot
                    );

            producer.send(producerRecord).get();

            log.debug("Snapshot sent for hub: {}", snapshot.getHubId());
        }
    }
}