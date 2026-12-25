package fr.aoe.worker;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class LedgerRepository {
    private final JdbcTemplate jdbc;

    public LedgerRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public boolean insert(OrderCreatedEvent event, String workerId, int partition, long offset) {
        return jdbc.update("""
                INSERT INTO ledger_entries
                    (order_id, customer_id, amount, event_created_at, worker_id,
                     kafka_partition, kafka_offset)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (order_id) DO NOTHING
                """, event.orderId(), event.customerId(), event.amount(),
                OffsetDateTime.ofInstant(event.createdAt(), ZoneOffset.UTC),
                workerId, partition, offset) == 1;
    }
}
