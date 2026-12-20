package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.util.HashSet;
import java.util.Set;

@Slf4j
@Service
@RequiredArgsConstructor
public class HubEventService {

    private final SensorRepository sensorRepository;
    private final ScenarioRepository scenarioRepository;

    @Transactional
    public void handle(HubEventAvro event) {
        String hubId = event.getHubId();

        switch (event.getPayload()) {
            case DeviceAddedEventAvro payload ->
                    addDevice(hubId, payload);

            case DeviceRemovedEventAvro payload ->
                    removeDevice(hubId, payload);

            case ScenarioAddedEventAvro payload ->
                    addScenario(hubId, payload);

            case ScenarioRemovedEventAvro payload ->
                    removeScenario(hubId, payload);

            case null, default ->
                    log.warn("Unsupported hub event: {}", event);
        }
    }

    private void addDevice(
            String hubId,
            DeviceAddedEventAvro event
    ) {
        sensorRepository.findById(event.getId())
                .ifPresentOrElse(
                        sensor -> {
                            if (!hubId.equals(sensor.getHubId())) {
                                log.warn(
                                        "Device {} belongs to another hub",
                                        sensor.getId()
                                );
                            }
                        },
                        () -> sensorRepository.save(
                                Sensor.builder()
                                        .id(event.getId())
                                        .hubId(hubId)
                                        .build()
                        )
                );

        log.debug("Device added: {}", event.getId());
    }

    private void removeDevice(
            String hubId,
            DeviceRemovedEventAvro event
    ) {
        String sensorId = event.getId();

        sensorRepository.findByIdAndHubId(sensorId, hubId)
                .ifPresent(sensor -> {

                    for (Scenario scenario :
                            scenarioRepository.findByHubId(hubId)) {

                        if (scenario.getConditions()
                                .containsKey(sensorId)
                                || scenario.getActions()
                                .containsKey(sensorId)) {

                            scenarioRepository.delete(scenario);
                        }
                    }

                    scenarioRepository.flush();

                    sensorRepository.delete(sensor);

                    log.debug("Device removed: {}", sensorId);
                });
    }

    private void addScenario(
            String hubId,
            ScenarioAddedEventAvro event
    ) {
        Set<String> sensorIds = new HashSet<>();

        for (ScenarioConditionAvro condition :
                event.getConditions()) {
            sensorIds.add(condition.getSensorId());
        }

        for (DeviceActionAvro action : event.getActions()) {
            sensorIds.add(action.getSensorId());
        }

        boolean allSensorsExist = sensorIds.stream()
                .allMatch(sensorId ->
                        sensorRepository
                                .findByIdAndHubId(sensorId, hubId)
                                .isPresent()
                );

        if (!allSensorsExist) {
            log.warn(
                    "Scenario {} contains unknown devices",
                    event.getName()
            );
            return;
        }

        Scenario scenario = scenarioRepository
                .findByHubIdAndName(hubId, event.getName())
                .orElseGet(() -> Scenario.builder()
                        .hubId(hubId)
                        .name(event.getName())
                        .build());

        scenario.getConditions().clear();
        scenario.getActions().clear();

        for (ScenarioConditionAvro condition :
                event.getConditions()) {

            Condition entity = Condition.builder()
                    .type(condition.getType())
                    .operation(condition.getOperation())
                    .value(convertValue(condition.getValue()))
                    .build();

            scenario.getConditions()
                    .put(condition.getSensorId(), entity);
        }

        for (DeviceActionAvro action : event.getActions()) {

            Action entity = Action.builder()
                    .type(action.getType())
                    .value(action.getValue())
                    .build();

            scenario.getActions()
                    .put(action.getSensorId(), entity);
        }

        scenarioRepository.save(scenario);

        log.debug(
                "Scenario saved: {}, hub: {}",
                event.getName(),
                hubId
        );
    }

    private void removeScenario(
            String hubId,
            ScenarioRemovedEventAvro event
    ) {
        scenarioRepository
                .findByHubIdAndName(hubId, event.getName())
                .ifPresent(scenarioRepository::delete);

        log.debug("Scenario removed: {}", event.getName());
    }

    private Integer convertValue(Object value) {
        return switch (value) {
            case Boolean bool -> bool ? 1 : 0;
            case Integer number -> number;
            case null -> null;
            default -> throw new IllegalArgumentException(
                    "Unsupported condition value: " + value
            );
        };
    }
}