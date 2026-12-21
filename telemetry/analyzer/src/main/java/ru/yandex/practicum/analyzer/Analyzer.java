package ru.yandex.practicum.analyzer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import ru.yandex.practicum.analyzer.processor.HubEventProcessor;
import ru.yandex.practicum.analyzer.processor.SnapshotProcessor;

import java.util.concurrent.CountDownLatch;

@SpringBootApplication
public class Analyzer {

    public static void main(String[] args) {
        SpringApplication application =
                new SpringApplication(Analyzer.class);

        application.setRegisterShutdownHook(false);

        try (ConfigurableApplicationContext context =
                     application.run(args)) {

            HubEventProcessor hubEventProcessor =
                    context.getBean(HubEventProcessor.class);

            SnapshotProcessor snapshotProcessor =
                    context.getBean(SnapshotProcessor.class);

            CountDownLatch shutdownLatch = new CountDownLatch(1);

            Thread hubEventsThread = new Thread(
                    hubEventProcessor,
                    "HubEventHandlerThread"
            );

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                hubEventProcessor.shutdown();
                snapshotProcessor.shutdown();

                try {
                    shutdownLatch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));

            hubEventsThread.start();

            try {
                snapshotProcessor.start();
            } finally {
                hubEventProcessor.shutdown();

                try {
                    hubEventsThread.join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    shutdownLatch.countDown();
                }
            }
        }
    }
}