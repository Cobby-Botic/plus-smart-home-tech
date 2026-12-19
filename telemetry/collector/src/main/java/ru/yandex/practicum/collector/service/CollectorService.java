package ru.yandex.practicum.collector.service;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.collector.kafka.KafkaEventProducer;
import ru.yandex.practicum.collector.mapper.HubEventMapper;
import ru.yandex.practicum.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;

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

    public void collectSensorEvent(SensorEvent event) {
        producer.send(
                sensorsTopic,
                event.getHubId(),
                event.getTimestamp(),
                sensorEventMapper.toAvro(event)
        );
    }

    public void collectHubEvent(HubEvent event) {
        producer.send(
                hubsTopic,
                event.getHubId(),
                event.getTimestamp(),
                hubEventMapper.toAvro(event)
        );
    }
}