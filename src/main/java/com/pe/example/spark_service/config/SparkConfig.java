package com.pe.example.spark_service.config;

import org.apache.spark.sql.SparkSession;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.nio.file.Paths;

@Configuration
public class SparkConfig {

    @Bean(destroyMethod = "stop")
    public SparkSession sparkSession(@Value("${app.iceberg.warehouse:./warehouse}")
                                     String warehousePath) {

        String warehouseUri = Paths.get(warehousePath)
                .toAbsolutePath()
                .normalize()
                .toUri()
                .toString();

        return SparkSession.builder()
                .appName("SparkIcebergDataService")
                .master("local[1]")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "127.0.0.1")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .config(
                        "spark.sql.extensions",
                        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
                )
                .config(
                        "spark.sql.catalog.local",
                        "org.apache.iceberg.spark.SparkCatalog"
                )
                .config("spark.sql.catalog.local.type", "hadoop")
                .config("spark.sql.catalog.local.warehouse", warehouseUri)
                .config("spark.sql.defaultCatalog", "local")
                .getOrCreate();

    }
}
