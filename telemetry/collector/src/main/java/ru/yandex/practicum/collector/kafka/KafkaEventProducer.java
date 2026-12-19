package ru.yandex.practicum.collector.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaEventProducer {

    private final Producer<String, SpecificRecord> producer;

    public void send(
            String topic,
            String key,
            Instant timestamp,
            SpecificRecord event
    ) {
        ProducerRecord<String, SpecificRecord> record =
                new ProducerRecord<>(
                        topic,
                        null,
                        timestamp.toEpochMilli(),
                        key,
                        event
                );

        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error(
                        "Failed to send event to topic {}", topic, exception
                );
            } else {
                log.debug(
                        "Event sent to topic {}, partition {}, offset {}",
                        metadata.topic(),
                        metadata.partition(),
                        metadata.offset()
                );
            }
        });
    }
}