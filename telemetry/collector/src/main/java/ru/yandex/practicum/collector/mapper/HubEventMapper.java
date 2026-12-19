package ru.yandex.practicum.collector.mapper;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;

@Component
public class HubEventMapper {

    public HubEventAvro toAvro(HubEventProto event) {

        Instant timestamp = Instant.ofEpochSecond(
                event.getTimestamp().getSeconds(),
                event.getTimestamp().getNanos()
        );

        Object payload = switch (event.getPayloadCase()) {

            case DEVICE_ADDED -> {
                DeviceAddedEventProto device = event.getDeviceAdded();

                yield DeviceAddedEventAvro.newBuilder()
                        .setId(device.getId())
                        .setType(DeviceTypeAvro.valueOf(
                                device.getType().name()))
                        .build();
            }

            case DEVICE_REMOVED -> {
                DeviceRemovedEventProto device = event.getDeviceRemoved();

                yield DeviceRemovedEventAvro.newBuilder()
                        .setId(device.getId())
                        .build();
            }

            case SCENARIO_ADDED -> {
                ScenarioAddedEventProto scenario = event.getScenarioAdded();

                yield ScenarioAddedEventAvro.newBuilder()
                        .setName(scenario.getName())
                        .setConditions(scenario.getConditionList()
                                .stream()
                                .map(this::mapCondition)
                                .toList())
                        .setActions(scenario.getActionList()
                                .stream()
                                .map(this::mapAction)
                                .toList())
                        .build();
            }

            case SCENARIO_REMOVED -> {
                ScenarioRemovedEventProto scenario =
                        event.getScenarioRemoved();

                yield ScenarioRemovedEventAvro.newBuilder()
                        .setName(scenario.getName())
                        .build();
            }

            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException(
                    "Hub event payload is not set"
            );
        };

        return HubEventAvro.newBuilder()
                .setHubId(event.getHubId())
                .setTimestamp(timestamp)
                .setPayload(payload)
                .build();
    }

    private ScenarioConditionAvro mapCondition(
            ScenarioConditionProto condition) {

        Object value = switch (condition.getValueCase()) {
            case BOOL_VALUE -> condition.getBoolValue();
            case INT_VALUE -> condition.getIntValue();
            case VALUE_NOT_SET -> null;
        };

        return ScenarioConditionAvro.newBuilder()
                .setSensorId(condition.getSensorId())
                .setType(ConditionTypeAvro.valueOf(
                        condition.getType().name()))
                .setOperation(ConditionOperationAvro.valueOf(
                        condition.getOperation().name()))
                .setValue(value)
                .build();
    }

    private DeviceActionAvro mapAction(DeviceActionProto action) {

        return DeviceActionAvro.newBuilder()
                .setSensorId(action.getSensorId())
                .setType(ActionTypeAvro.valueOf(
                        action.getType().name()))
                .setValue(action.hasValue() ? action.getValue() : null)
                .build();
    }
}