package ru.yandex.practicum.aggregator.config;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.avro.specific.SpecificRecord;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.yandex.practicum.kafka.deserializer.SensorEventDeserializer;
import ru.yandex.practicum.kafka.serializer.AvroSerializer;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.util.HashMap;
import java.util.Map;

@Configuration
@RequiredArgsConstructor
@EnableConfigurationProperties(KafkaProperties.class)
public class KafkaConfig {

    private final KafkaProperties properties;

    @Bean(destroyMethod = "")
    public Consumer<String, SensorEventAvro> kafkaConsumer() {
        Map<String, Object> config = new HashMap<>();

        KafkaProperties.Consumer consumer = properties.getConsumer();

        config.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                properties.getBootstrapServers()
        );
        config.put(
                ConsumerConfig.GROUP_ID_CONFIG,
                consumer.getGroupId()
        );
        config.put(
                ConsumerConfig.CLIENT_ID_CONFIG,
                consumer.getClientId()
        );
        config.put(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class
        );
        config.put(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                SensorEventDeserializer.class
        );
        config.put(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                consumer.getAutoOffsetReset()
        );
        config.put(
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
                consumer.isEnableAutoCommit()
        );
        config.put(
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG,
                consumer.getMaxPollRecords()
        );

        return new KafkaConsumer<>(config);
    }

    @Bean(destroyMethod = "")
    public Producer<String, SpecificRecord> kafkaProducer() {
        Map<String, Object> config = new HashMap<>();

        KafkaProperties.Producer producer = properties.getProducer();

        config.put(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                properties.getBootstrapServers()
        );
        config.put(
                ProducerConfig.CLIENT_ID_CONFIG,
                producer.getClientId()
        );
        config.put(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class
        );
        config.put(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                AvroSerializer.class
        );
        config.put(
                ProducerConfig.ACKS_CONFIG,
                producer.getAcks()
        );
        config.put(
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
                producer.isEnableIdempotence()
        );
        config.put(
                ProducerConfig.LINGER_MS_CONFIG,
                producer.getLingerMs()
        );

        return new KafkaProducer<>(config);
    }
}