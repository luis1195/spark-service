package com.pe.example.spark_service.config;

import com.pe.example.spark_service.service.OrderDataLoader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

@Component
public class OrderLoadRunner implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(OrderLoadRunner.class);

    private final OrderDataLoader orderDataLoader;

    public OrderLoadRunner(OrderDataLoader orderDataLoader) {
        this.orderDataLoader = orderDataLoader;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        log.info("Starting automatic loading");

        orderDataLoader.load();

        log.info("Automatic order loading finished");
    }
}
