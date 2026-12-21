package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

import java.util.HashSet;
import java.util.Set;

@Slf4j
@Service
@RequiredArgsConstructor
public class ScenarioService {

    private final ScenarioRepository scenarioRepository;
    private final SensorRepository sensorRepository;

    @Transactional
    public void addScenario(
            String hubId,
            ScenarioAddedEventAvro event
    ) {
        validateSensors(hubId, event);

        Scenario scenario = scenarioRepository
                .findByHubIdAndName(hubId, event.getName())
                .orElseGet(() -> Scenario.builder()
                        .hubId(hubId)
                        .name(event.getName())
                        .build());

        scenario.getConditions().clear();
        scenario.getActions().clear();

        for (ScenarioConditionAvro condition : event.getConditions()) {
            scenario.getConditions().put(
                    condition.getSensorId(),
                    Condition.builder()
                            .type(condition.getType())
                            .operation(condition.getOperation())
                            .value(convertValue(condition.getValue()))
                            .build()
            );
        }

        for (DeviceActionAvro action : event.getActions()) {
            scenario.getActions().put(
                    action.getSensorId(),
                    Action.builder()
                            .type(action.getType())
                            .value(action.getValue())
                            .build()
            );
        }

        scenarioRepository.save(scenario);

        log.debug(
                "Scenario {} saved for hub {}",
                event.getName(),
                hubId
        );
    }

    @Transactional
    public void removeScenario(
            String hubId,
            ScenarioRemovedEventAvro event
    ) {
        scenarioRepository
                .findByHubIdAndName(hubId, event.getName())
                .ifPresent(scenarioRepository::delete);
    }

    @Transactional
    public void removeScenariosBySensor(
            String hubId,
            String sensorId
    ) {
        scenarioRepository.deleteAll(
                scenarioRepository.findByHubIdAndSensorId(
                        hubId,
                        sensorId
                )
        );

        scenarioRepository.flush();
    }

    private void validateSensors(
            String hubId,
            ScenarioAddedEventAvro event
    ) {
        Set<String> sensorIds = new HashSet<>();

        event.getConditions().forEach(condition ->
                sensorIds.add(condition.getSensorId())
        );

        event.getActions().forEach(action ->
                sensorIds.add(action.getSensorId())
        );

        if (!sensorIds.isEmpty()
                && sensorRepository.countByIdInAndHubId(
                sensorIds,
                hubId
        ) != sensorIds.size()) {

            throw new IllegalArgumentException(
                    String.format(
                            "Scenario '%s' contains unknown devices in hub '%s'",
                            event.getName(),
                            hubId
                    )
            );
        }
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