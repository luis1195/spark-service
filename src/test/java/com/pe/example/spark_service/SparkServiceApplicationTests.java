package com.pe.example.spark_service;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
		"app.iceberg.warehouse=/tmp/spark-service-context-test"
})
class SparkServiceApplicationTests {

	@Test
	void contextLoads() {
	}

}
