package com.pe.example.spark_service.processing;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.when;

public class OrderDataProcessor {

    public ProcessingResult process(Dataset<Row> rawOrders){

        Dataset<Row> typedOrders = rawOrders.selectExpr(
                "try_cast(order_id AS BIGINT) AS order_id",
                "customer_id",
                "product",
                "category",
                "try_cast(quantity AS INT) AS quantity",
                "try_cast(unit_price AS DECIMAL(10,2)) AS unit_price",
                "try_cast(order_date AS DATE) AS order_date",
                "country"
        );

        Dataset<Row> validatedOrders = typedOrders.withColumn(
                "rejection_reason",
                when(col("order_id").isNull(), "Invalid or missing order_id")
                        .when(col("quantity").isNull().or(col("quantity").leq(0)),
                                "Invalid quantity")
                        .when(col("unit_price").isNull().or(col("unit_price").leq(0)),
                                "Invalid unit_price")
                        .when(col("order_date").isNull(), "Invalid order_date")
        );

        Dataset<Row> rejectedOrders = validatedOrders.filter(col("rejection_reason").isNotNull());

        Dataset<Row> validOrders = validatedOrders.
                filter(col("rejection_reason").isNull()).drop("rejection_reason");

        Dataset<Row> duplicateIds = validOrders
                .groupBy("order_id")
                .count()
                .filter("count > 1")
                .select("order_id");

        Dataset<Row> duplicateOrders = validOrders.join(duplicateIds, "order_id", "inner");

        Dataset<Row> uniqueOrders = validOrders.dropDuplicates("order_id");

        return new ProcessingResult(rejectedOrders, validOrders, duplicateOrders, uniqueOrders);
    }

    public record ProcessingResult(
            Dataset<Row> rejectedOrders,
            Dataset<Row> validOrders,
            Dataset<Row> duplicateOrders,
            Dataset<Row> uniqueOrders
    ){}
}
