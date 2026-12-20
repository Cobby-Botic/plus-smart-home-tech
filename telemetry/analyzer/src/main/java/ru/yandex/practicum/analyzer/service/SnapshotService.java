package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.client.HubRouterClient;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.kafka.telemetry.event.*;

@Slf4j
@Service
@RequiredArgsConstructor
public class SnapshotService {

    private final ScenarioRepository scenarioRepository;
    private final HubRouterClient hubRouterClient;

    @Transactional(readOnly = true)
    public void handle(SensorsSnapshotAvro snapshot) {
        scenarioRepository.findByHubId(snapshot.getHubId())
                .stream()
                .filter(scenario -> matches(scenario, snapshot))
                .forEach(this::executeScenario);
    }

    private boolean matches(
            Scenario scenario,
            SensorsSnapshotAvro snapshot
    ) {
        return scenario.getConditions()
                .entrySet()
                .stream()
                .allMatch(entry -> checkCondition(
                        snapshot.getSensorsState().get(entry.getKey()),
                        entry.getValue()
                ));
    }

    private boolean checkCondition(
            SensorStateAvro sensorState,
            Condition condition
    ) {
        if (sensorState == null || condition.getValue() == null) {
            return false;
        }

        Integer actualValue = extractValue(
                sensorState.getData(),
                condition.getType()
        );

        if (actualValue == null) {
            return false;
        }

        Integer expectedValue = condition.getValue();

        return switch (condition.getOperation()) {
            case EQUALS -> actualValue.equals(expectedValue);
            case GREATER_THAN -> actualValue > expectedValue;
            case LOWER_THAN -> actualValue < expectedValue;
        };
    }

    private Integer extractValue(
            Object data,
            ConditionTypeAvro type
    ) {
        return switch (type) {
            case MOTION ->
                    data instanceof MotionSensorAvro sensor
                            ? (sensor.getMotion() ? 1 : 0)
                            : null;

            case SWITCH ->
                    data instanceof SwitchSensorAvro sensor
                            ? (sensor.getState() ? 1 : 0)
                            : null;

            case LUMINOSITY ->
                    data instanceof LightSensorAvro sensor
                            ? sensor.getLuminosity()
                            : null;

            case TEMPERATURE -> switch (data) {
                case TemperatureSensorAvro sensor ->
                        sensor.getTemperatureC();

                case ClimateSensorAvro sensor ->
                        sensor.getTemperatureC();

                case null, default -> null;
            };

            case CO2LEVEL ->
                    data instanceof ClimateSensorAvro sensor
                            ? sensor.getCo2Level()
                            : null;

            case HUMIDITY ->
                    data instanceof ClimateSensorAvro sensor
                            ? sensor.getHumidity()
                            : null;
        };
    }

    private void executeScenario(Scenario scenario) {
        log.debug(
                "Executing scenario: {}, hub: {}",
                scenario.getName(),
                scenario.getHubId()
        );

        scenario.getActions().forEach((sensorId, action) ->
                hubRouterClient.sendAction(
                        scenario.getHubId(),
                        scenario.getName(),
                        sensorId,
                        action
                )
        );
    }
}