package fr.aoe.worker;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class LedgerListener {
    private static final Logger LOG = LoggerFactory.getLogger(LedgerListener.class);
    private final LedgerRepository repository;
    private final ObjectMapper json;
    private final long delayMs;
    private final String workerId;

    public LedgerListener(LedgerRepository repository, ObjectMapper json,
                          @Value("${app.worker.delay-ms}") long delayMs,
                          @Value("${app.worker.id}") String workerId) {
        if (delayMs < 0 || workerId.isBlank() || workerId.length() > 253) {
            throw new IllegalArgumentException("Invalid worker configuration");
        }
        this.repository = repository;
        this.json = json;
        this.delayMs = delayMs;
        this.workerId = workerId;
    }

    @KafkaListener(topics = "${app.kafka.topic}", groupId = "${app.kafka.group-id}")
    public void consume(ConsumerRecord<String, String> record, Acknowledgment ack)
            throws JsonProcessingException, InterruptedException {
        var event = json.readValue(record.value(), OrderCreatedEvent.class);
        validate(event, record.key());

        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw error;
        }

        // The repository transaction must commit successfully before acknowledgment.
        boolean inserted = repository.insert(event, workerId, record.partition(), record.offset());
        ack.acknowledge();
        LOG.info("Worker {} | order {} | partition {} | offset {} | {}",
                workerId, event.orderId(), record.partition(), record.offset(),
                inserted ? "inserted" : "duplicate ignored");
    }

    private static void validate(OrderCreatedEvent event, String key) {
        if (event == null || event.orderId() == null || event.createdAt() == null
                || event.customerId() == null || event.customerId().isBlank()
                || event.customerId().length() > 128 || !event.customerId().equals(key)
                || event.amount() == null || event.amount().compareTo(new BigDecimal("0.01")) < 0
                || event.amount().scale() > 2
                || event.amount().compareTo(new BigDecimal("999999999999.99")) > 0) {
            throw new IllegalArgumentException("Invalid order event or partitioning key");
        }
    }
}
