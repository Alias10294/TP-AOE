package fr.aoe.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class OrderService {
    private static final Logger LOG = LoggerFactory.getLogger(OrderService.class);
    private final OrderRepository repository;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;
    private final String topic;
    private final long ackTimeoutMs;

    public OrderService(OrderRepository repository, KafkaTemplate<String, String> kafka,
                        ObjectMapper json, @Value("${app.kafka.topic}") String topic,
                        @Value("${app.kafka.ack-timeout-ms}") long ackTimeoutMs) {
        this.repository = repository;
        this.kafka = kafka;
        this.json = json;
        this.topic = topic;
        this.ackTimeoutMs = ackTimeoutMs;
    }

    public OrderCreatedEvent create(CreateOrderRequest request) {
        var order = new OrderCreatedEvent(UUID.randomUUID(), request.customerId().strip(),
                request.amount().setScale(2), Instant.now());

        final String payload;
        try {
            payload = json.writeValueAsString(order);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize order", e);
        }

        // Separate transactional bean: the SQL transaction is committed on return.
        repository.insert(order);
        try {
            // KafkaFuture must complete successfully before an HTTP 201 is returned.
            kafka.send(topic, order.customerId(), payload)
                    .get(ackTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OrderPublicationException(order.orderId(), e);
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            throw new OrderPublicationException(order.orderId(), e);
        }
        LOG.info("Order {} persisted and Kafka publication confirmed", order.orderId());
        return order;
    }
}
