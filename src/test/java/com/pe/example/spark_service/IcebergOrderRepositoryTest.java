package com.pe.example.spark_service;

import com.pe.example.spark_service.config.SparkConfig;
import com.pe.example.spark_service.iceberg.IcebergOrderRepository;
import com.pe.example.spark_service.model.Order;
import com.pe.example.spark_service.processing.OrderDataProcessor;
import com.pe.example.spark_service.service.OrderService;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class IcebergOrderRepositoryTest {

    @Test
    void shouldLoadOrdersWithoutDuplicates() throws Exception {

        SparkConfig config = new SparkConfig();
        SparkSession spark = config.sparkSession(
                Files.createTempDirectory("iceberg-repository-test-").toString()
        );


        try {

            URL resource = getClass().getClassLoader().getResource("orders.csv");

            assertNotNull(resource, "orders.csv not found");

            String csvPath = Paths.get(resource.toURI()).toString();

            Dataset<Row> rawOrders = spark.read()
                    .option("header", "true")
                    .option("inferSchema", "false")
                    .csv(csvPath);

            OrderDataProcessor processor = new OrderDataProcessor();

            OrderDataProcessor.ProcessingResult result = processor.process(rawOrders);

            assertEquals(7L, result.uniqueOrders().count());

            IcebergOrderRepository repository = new IcebergOrderRepository(spark);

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

            //FIRST INSERT
            repository.mergeOrders(result.uniqueOrders());

            long firstCount = spark.sql("SELECT COUNT(*) FROM local.sales.orders").first().getLong(0);

            assertEquals(7L, firstCount);

            //SECOND INSERT
            repository.mergeOrders(result.uniqueOrders());

            long secondCount = spark.sql("SELECT COUNT(*) FROM local.sales.orders").first().getLong(0);

            assertEquals(7L, secondCount);

            spark.sql("""
                    SELECT * FROM local.sales.orders
                    ORDER BY order_id
                    """).show(false);

            Dataset<Row> storedOrders = repository.findAll();
            assertEquals(7L, storedOrders.count());
            storedOrders.show(false);

            OrderService orderService = new OrderService(repository);
            List<Order> orders = orderService.findAll();

            assertEquals(7, orders.size());


            Order firstOrder = orders.get(0);

            assertEquals(1001L, firstOrder.orderId());
            assertEquals("C001", firstOrder.customerId());
            assertEquals("Laptop Stand", firstOrder.product());
            assertEquals(2, firstOrder.quantity());

            assertEquals(
                    new BigDecimal("29.99"),
                    firstOrder.unitPrice()
            );

            assertEquals(
                    LocalDate.of(2026, 1, 5),
                    firstOrder.orderDate()
            );

        } finally {
            spark.stop();
        }
    }
}
