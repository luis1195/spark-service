package com.pe.example.spark_service;

import com.pe.example.spark_service.processing.OrderDataProcessor;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;

import java.net.URL;
import java.nio.file.Paths;

import static org.junit.jupiter.api.Assertions.*;

public class CsvReadingTest {

    @Test
    void shouldReadOrdersCsv() throws Exception {

        SparkSession spark = SparkSession.builder()
                .appName("OrderCsvReadingTest")
                .master("local[1]")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "127.0.0.1")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .getOrCreate();

        try {

            URL resource = getClass().getClassLoader().getResource("orders.csv");

            assertNotNull(resource, "orders.csv not found");

            String csvPath = Paths.get(resource.toURI()).toString();

            Dataset<Row> orders = spark.read()
                    .option("header", "true")
                    .option("inferSchema", "false")
                    .csv(csvPath);

            orders.printSchema();
            orders.show(20, false);

            assertEquals(12L, orders.count());

            OrderDataProcessor processor = new OrderDataProcessor();

            OrderDataProcessor.ProcessingResult result = processor.process(orders);

            System.out.println("REJECTED ORDERS:");
            result.rejectedOrders().show(false);

            System.out.println("VALID ORDERS:");
            result.validOrders().show(false);

            System.out.println("UNIQUE ORDERS:");
            result.uniqueOrders().orderBy("order_id").show(false);

            assertEquals(4L, result.rejectedOrders().count());
            assertEquals(8L, result.validOrders().count());
            assertEquals(7L, result.uniqueOrders().count());

        }finally {
            spark.stop();
        }
    }
}
