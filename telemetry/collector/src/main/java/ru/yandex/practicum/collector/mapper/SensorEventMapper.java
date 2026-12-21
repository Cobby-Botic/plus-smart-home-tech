package ru.yandex.practicum.collector.mapper;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.*;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.time.Instant;

@Component
public class SensorEventMapper {

    public SensorEventAvro toAvro(SensorEventProto event) {

        Instant timestamp = Instant.ofEpochSecond(
                event.getTimestamp().getSeconds(),
                event.getTimestamp().getNanos()
        );

        Object payload = switch (event.getPayloadCase()) {

            case CLIMATE_SENSOR -> {
                ClimateSensorProto climate = event.getClimateSensor();

                yield ClimateSensorAvro.newBuilder()
                        .setTemperatureC(climate.getTemperatureC())
                        .setHumidity(climate.getHumidity())
                        .setCo2Level(climate.getCo2Level())
                        .build();
            }

            case LIGHT_SENSOR -> {
                LightSensorProto light = event.getLightSensor();

                yield LightSensorAvro.newBuilder()
                        .setLinkQuality(light.getLinkQuality())
                        .setLuminosity(light.getLuminosity())
                        .build();
            }

            case MOTION_SENSOR -> {
                MotionSensorProto motion = event.getMotionSensor();

                yield MotionSensorAvro.newBuilder()
                        .setLinkQuality(motion.getLinkQuality())
                        .setMotion(motion.getMotion())
                        .setVoltage(motion.getVoltage())
                        .build();
            }

            case SWITCH_SENSOR -> {
                SwitchSensorProto sensor = event.getSwitchSensor();

                yield SwitchSensorAvro.newBuilder()
                        .setState(sensor.getState())
                        .build();
            }

            case TEMPERATURE_SENSOR -> {
                TemperatureSensorProto temperature =
                        event.getTemperatureSensor();

                yield TemperatureSensorAvro.newBuilder()
                        .setId(event.getId())
                        .setHubId(event.getHubId())
                        .setTimestamp(timestamp)
                        .setTemperatureC(temperature.getTemperatureC())
                        .setTemperatureF(temperature.getTemperatureF())
                        .build();
            }

            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException(
                    "Sensor event payload is not set"
            );
        };

        return SensorEventAvro.newBuilder()
                .setId(event.getId())
                .setHubId(event.getHubId())
                .setTimestamp(timestamp)
                .setPayload(payload)
                .build();
    }
}