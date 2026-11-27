package com.pe.example.spark_service.model;

import java.math.BigDecimal;
import java.time.LocalDate;

public record Order(
        Long orderId,
        String customerId,
        String product,
        String category,
        Integer quantity,
        BigDecimal unitPrice,
        LocalDate orderDate,
        String country
) {
}
