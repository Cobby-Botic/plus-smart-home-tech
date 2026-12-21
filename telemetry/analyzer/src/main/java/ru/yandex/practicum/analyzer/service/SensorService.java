package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;

@Slf4j
@Service
@RequiredArgsConstructor
public class SensorService {

    private final SensorRepository sensorRepository;
    private final ScenarioService scenarioService;

    @Transactional
    public void addDevice(
            String hubId,
            DeviceAddedEventAvro event
    ) {
        String sensorId = event.getId();

        var existingSensor = sensorRepository.findById(sensorId);

        if (existingSensor.isPresent()) {
            if (!hubId.equals(existingSensor.get().getHubId())) {
                log.warn(
                        "Sensor {} already belongs to another hub",
                        sensorId
                );
            }
            return;
        }

        Sensor sensor = Sensor.builder()
                .id(sensorId)
                .hubId(hubId)
                .build();

        sensorRepository.save(sensor);

        log.debug("Sensor {} added to hub {}", sensorId, hubId);
    }

    @Transactional
    public void removeDevice(
            String hubId,
            DeviceRemovedEventAvro event
    ) {
        String sensorId = event.getId();

        sensorRepository.findByIdAndHubId(sensorId, hubId)
                .ifPresent(sensor -> {
                    scenarioService.removeScenariosBySensor(
                            hubId,
                            sensorId
                    );

                    sensorRepository.delete(sensor);

                    log.debug(
                            "Sensor {} removed from hub {}",
                            sensorId,
                            hubId
                    );
                });
    }
}