package ru.yandex.practicum.collector.mapper;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.model.hub.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

@Component
public class HubEventMapper {

    public HubEventAvro toAvro(HubEvent event) {

        Object payload = switch (event) {
            case DeviceAddedEvent device ->
                    DeviceAddedEventAvro.newBuilder()
                            .setId(device.getId())
                            .setType(DeviceTypeAvro.valueOf(
                                    device.getDeviceType().name()))
                            .build();

            case DeviceRemovedEvent device ->
                    DeviceRemovedEventAvro.newBuilder()
                            .setId(device.getId())
                            .build();

            case ScenarioAddedEvent scenario ->
                    ScenarioAddedEventAvro.newBuilder()
                            .setName(scenario.getName())
                            .setConditions(scenario.getConditions()
                                    .stream()
                                    .map(this::mapCondition)
                                    .toList())
                            .setActions(scenario.getActions()
                                    .stream()
                                    .map(this::mapAction)
                                    .toList())
                            .build();

            case ScenarioRemovedEvent scenario ->
                    ScenarioRemovedEventAvro.newBuilder()
                            .setName(scenario.getName())
                            .build();

            default -> throw new IllegalArgumentException(
                    "Unsupported hub event: " + event.getType()
            );
        };

        return HubEventAvro.newBuilder()
                .setHubId(event.getHubId())
                .setTimestamp(event.getTimestamp())
                .setPayload(payload)
                .build();
    }

    private ScenarioConditionAvro mapCondition(
            ScenarioCondition condition) {

        return ScenarioConditionAvro.newBuilder()
                .setSensorId(condition.getSensorId())
                .setType(ConditionTypeAvro.valueOf(
                        condition.getType().name()))
                .setOperation(ConditionOperationAvro.valueOf(
                        condition.getOperation().name()))
                .setValue(condition.getValue())
                .build();
    }

    private DeviceActionAvro mapAction(DeviceAction action) {

        return DeviceActionAvro.newBuilder()
                .setSensorId(action.getSensorId())
                .setType(ActionTypeAvro.valueOf(
                        action.getType().name()))
                .setValue(action.getValue())
                .build();
    }
}