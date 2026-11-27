package com.pe.example.spark_service.iceberg;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.springframework.stereotype.Repository;

@Repository
public class IcebergOrderRepository {

    private final SparkSession spark;

    public IcebergOrderRepository(SparkSession spark) {
        this.spark = spark;
    }

    public void mergeOrders(Dataset<Row> orders) {

        orders.createOrReplaceTempView("incoming_orders");

        spark.sql("""
                MERGE INTO local.sales.orders AS target
                USING incoming_orders AS source
                ON target.order_id = source.order_id
                
                WHEN MATCHED THEN UPDATE SET *
                
                WHEN NOT MATCHED THEN INSERT *
                """);
    }

    public Dataset<Row> findAll() {
        return spark.sql(
                """
                        SELECT
                        order_id,
                        customer_id,
                        product,
                        category,
                        quantity,
                        unit_price,
                        order_date,
                        country
                        
                        FROM local.sales.orders
                        ORDER BY order_id
                        """
        );
    }

}
