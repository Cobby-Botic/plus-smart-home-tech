package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

@Slf4j
@Service
@RequiredArgsConstructor
public class HubEventService {

    private final SensorService sensorService;
    private final ScenarioService scenarioService;

    public void handle(HubEventAvro event) {
        String hubId = event.getHubId();

        switch (event.getPayload()) {
            case DeviceAddedEventAvro payload ->
                    sensorService.addDevice(hubId, payload);

            case DeviceRemovedEventAvro payload ->
                    sensorService.removeDevice(hubId, payload);

            case ScenarioAddedEventAvro payload ->
                    scenarioService.addScenario(hubId, payload);

            case ScenarioRemovedEventAvro payload ->
                    scenarioService.removeScenario(hubId, payload);

            case null, default ->
                    log.warn("Unknown hub event: {}", event);
        }
    }
}