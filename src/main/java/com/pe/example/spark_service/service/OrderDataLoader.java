package com.pe.example.spark_service.service;

import com.pe.example.spark_service.iceberg.IcebergOrderRepository;
import com.pe.example.spark_service.processing.OrderDataProcessor;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

@Service
public class OrderDataLoader {
    private static final Logger log = LoggerFactory.getLogger(OrderDataLoader.class);

    private final SparkSession spark;
    private final IcebergOrderRepository repository;
    private final OrderDataProcessor processor = new OrderDataProcessor();

    public OrderDataLoader(SparkSession spark, IcebergOrderRepository repository){
        this.spark = spark;
        this.repository = repository;
    }

    public void load() throws Exception {
        spark.sql("CREATE NAMESPACE IF NOT EXISTS local.sales");

        spark.sql("""
                CREATE TABLE IF NOT EXISTS local.sales.orders (
                    order_id BIGINT,
                    customer_id STRING,
                    product STRING,
                    category STRING,
                    quantity INT,
                    unit_price DECIMAL(10,2),
                    order_date DATE,
                    country STRING
                )
                USING iceberg
                PARTITIONED BY (order_date)
                """);


        Path tempCsv = Files.createTempFile("orders-", ".csv");

        try{
            try(InputStream inputStream = getClass().getClassLoader().getResourceAsStream("orders.csv")) {
                if(inputStream == null) {
                    throw new IllegalStateException("orders.csv was not found");
                }

                Files.copy(inputStream, tempCsv, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            }


            Dataset<Row> rawOrders = spark.read()
                    .option("header", "true")
                    .option("inferSchema", "false")
                    .csv(tempCsv.toAbsolutePath().toString());

            OrderDataProcessor.ProcessingResult result = processor.process(rawOrders);

            long rawCount = rawOrders.count();
            long rejectedCount = result.rejectedOrders().count();
            long uniqueCount = result.uniqueOrders().count();
            long duplicateCount = rawCount - rejectedCount - uniqueCount;

            log.info("Rejected orders:");
            result.rejectedOrders().show(false);

            log.info("Orders with duplicate IDs:");
            result.duplicateOrders().show(false);

            log.info(
                    "Csv load: total={}, rejected={}, duplicates={}, unique={}",
                    rawCount, rejectedCount, duplicateCount, uniqueCount
            );

            repository.mergeOrders(result.uniqueOrders());

            log.info("Order loading completed successfully.");

        } finally {
            Files.deleteIfExists(tempCsv);
        }
    }
}
