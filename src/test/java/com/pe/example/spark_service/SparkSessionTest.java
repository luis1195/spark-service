package com.pe.example.spark_service;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class SparkSessionTest {

    @Test
    void shouldCreateSparkSessionAndProcessData() {

        SparkSession spark = SparkSession.builder()
                .appName("SparkTest")
                .master("local[1]")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "127.0.0.1")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .getOrCreate();

        try {
            Dataset<Row> data = spark.range(1, 6).toDF();
            data.show();

            assertEquals(5L, data.count());
        } finally {
            spark.stop();
        }
    }
}
