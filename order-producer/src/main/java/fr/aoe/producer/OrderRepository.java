package fr.aoe.producer;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class OrderRepository {
    private final JdbcTemplate jdbc;

    public OrderRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public void insert(OrderCreatedEvent order) {
        jdbc.update("""
                INSERT INTO orders (order_id, customer_id, amount, created_at)
                VALUES (?, ?, ?, ?)
                """, order.orderId(), order.customerId(), order.amount(),
                OffsetDateTime.ofInstant(order.createdAt(), ZoneOffset.UTC));
    }
}
