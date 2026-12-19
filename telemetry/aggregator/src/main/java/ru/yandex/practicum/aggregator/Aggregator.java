package ru.yandex.practicum.aggregator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import ru.yandex.practicum.aggregator.service.AggregationStarter;

@SpringBootApplication
public class Aggregator {

    public static void main(String[] args) {
        try (ConfigurableApplicationContext context =
                     SpringApplication.run(Aggregator.class, args)) {

            AggregationStarter aggregator =
                    context.getBean(AggregationStarter.class);

            aggregator.start();
        }
    }
}