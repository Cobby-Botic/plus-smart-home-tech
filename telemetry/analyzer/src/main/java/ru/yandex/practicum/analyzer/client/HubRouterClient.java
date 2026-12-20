package ru.yandex.practicum.analyzer.client;

import com.google.protobuf.Timestamp;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
public class HubRouterClient {

    private final HubRouterControllerBlockingStub hubRouterClient;

    public HubRouterClient(
            @GrpcClient("hub-router")
            HubRouterControllerBlockingStub hubRouterClient
    ) {
        this.hubRouterClient = hubRouterClient;
    }

    public void sendAction(
            String hubId,
            String scenarioName,
            String sensorId,
            Action action
    ) {
        DeviceActionProto.Builder actionBuilder =
                DeviceActionProto.newBuilder()
                        .setSensorId(sensorId)
                        .setType(ActionTypeProto.valueOf(
                                action.getType().name()
                        ));

        if (action.getValue() != null) {
            actionBuilder.setValue(action.getValue());
        }

        Instant now = Instant.now();

        Timestamp timestamp = Timestamp.newBuilder()
                .setSeconds(now.getEpochSecond())
                .setNanos(now.getNano())
                .build();

        DeviceActionRequest request =
                DeviceActionRequest.newBuilder()
                        .setHubId(hubId)
                        .setScenarioName(scenarioName)
                        .setAction(actionBuilder.build())
                        .setTimestamp(timestamp)
                        .build();

        hubRouterClient
                .withDeadlineAfter(5, TimeUnit.SECONDS)
                .handleDeviceAction(request);

        log.debug(
                "Action sent: hub={}, scenario={}, sensor={}, type={}",
                hubId,
                scenarioName,
                sensorId,
                action.getType()
        );
    }
}