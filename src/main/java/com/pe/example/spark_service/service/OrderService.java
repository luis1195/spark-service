package com.pe.example.spark_service.service;

import com.pe.example.spark_service.iceberg.IcebergOrderRepository;
import com.pe.example.spark_service.model.Order;
import org.apache.spark.sql.Row;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.sql.Date;
import java.util.List;

@Service
public class OrderService {

    private final IcebergOrderRepository repository;

    public OrderService(IcebergOrderRepository repository) {
        this.repository = repository;
    }

    public List<Order> findAll() {
        return repository.findAll()
                .collectAsList()
                .stream()
                .map(this::toOrder)
                .toList();
    }

    private Order toOrder(Row row) {
        return new Order(
          row.getAs("order_id"),
          row.getAs("customer_id"),
          row.getAs("product"),
          row.getAs("category"),
          row.getAs("quantity"),
          row.<BigDecimal>getAs("unit_price"),
          row.<Date>getAs("order_date").toLocalDate(),
          row.getAs("country")
        );
    }
}
