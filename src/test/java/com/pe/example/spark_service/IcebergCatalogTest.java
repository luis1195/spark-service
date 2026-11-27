package com.pe.example.spark_service;

import com.pe.example.spark_service.config.SparkConfig;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

public class IcebergCatalogTest {

    @Test
    void shouldInitializeIcebergCatalog() throws Exception {

        Path warehousePath = Files.createTempDirectory("iceberg-catalog-test-");

        SparkConfig config = new SparkConfig();
        SparkSession spark = config.sparkSession(warehousePath.toString());

        try {
            assertEquals("org.apache.iceberg.spark.SparkCatalog",
                    spark.conf().get("spark.sql.catalog.local"));

            String warehouseUri = spark.conf()
                    .get("spark.sql.catalog.local.warehouse");

            System.out.println("WAREHOUSE URI: " + warehouseUri);

            assertTrue(
                    Files.isDirectory(warehousePath),
                    "The test warehouse directory should exist"
            );

            org.apache.hadoop.fs.Path hadoopPath =
                    new org.apache.hadoop.fs.Path(warehouseUri);

            org.apache.hadoop.fs.FileSystem fs =
                    hadoopPath.getFileSystem(
                            spark.sparkContext().hadoopConfiguration()
                    );

            assertTrue(
                    fs.exists(hadoopPath),
                    "WAREHOUSE EXISTS IN HADOOP"
            );

            assertTrue(
                    fs.isDirectory(hadoopPath),
                    "WAREHOUSE IS DIRECTORY IN HADOOP"
            );


            spark.sql("CREATE NAMESPACE IF NOT EXISTS local.sales");

            spark.sql("SHOW NAMESPACES IN local").show(false);

            assertTrue(
                    spark.catalog().databaseExists("sales"),
                    "El namespace sales debería existir"
            );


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

            spark.sql("SHOW TABLES IN local.sales").show(false);

            spark.sql("DESCRIBE TABLE local.sales.orders").show(false);

            assertTrue(
                    spark.catalog().tableExists("local.sales.orders"),
                    "La tabla orders debería existir"
            );


        } finally {
            spark.stop();
        }
    }
}
