package ru.yandex.practicum.collector.service;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.collector.kafka.KafkaEventProducer;
import ru.yandex.practicum.collector.mapper.HubEventMapper;
import ru.yandex.practicum.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

@Service
@RequiredArgsConstructor
public class CollectorService {

    private final SensorEventMapper sensorEventMapper;
    private final HubEventMapper hubEventMapper;
    private final KafkaEventProducer producer;

    @Value("${collector.kafka.topics.sensors}")
    private String sensorsTopic;

    @Value("${collector.kafka.topics.hubs}")
    private String hubsTopic;

    public void collectSensorEvent(SensorEventProto event) {
        SensorEventAvro avroEvent = sensorEventMapper.toAvro(event);

        producer.send(
                sensorsTopic,
                avroEvent.getHubId(),
                avroEvent.getTimestamp(),
                avroEvent
        );
    }

    public void collectHubEvent(HubEventProto event) {
        HubEventAvro avroEvent = hubEventMapper.toAvro(event);

        producer.send(
                hubsTopic,
                avroEvent.getHubId(),
                avroEvent.getTimestamp(),
                avroEvent
        );
    }
}