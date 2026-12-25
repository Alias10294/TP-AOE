package fr.aoe.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

class LedgerListenerTest {
    private final ObjectMapper json = new ObjectMapper().findAndRegisterModules();
    private final LedgerRepository repository = mock(LedgerRepository.class);
    private final Acknowledgment ack = mock(Acknowledgment.class);
    private final LedgerListener listener = new LedgerListener(repository, json, 0, "worker-test");
    private final OrderCreatedEvent event = new OrderCreatedEvent(
            UUID.randomUUID(), "client-42", new BigDecimal("19.99"), Instant.now());

    private ConsumerRecord<String, String> record(String key) throws Exception {
        return new ConsumerRecord<>("orders.created", 2, 17L, key, json.writeValueAsString(event));
    }

    @Test
    void acknowledgesOnlyAfterPersistence() throws Exception {
        when(repository.insert(event, "worker-test", 2, 17L)).thenReturn(true);
        listener.consume(record("client-42"), ack);
        var sequence = inOrder(repository, ack);
        sequence.verify(repository).insert(event, "worker-test", 2, 17L);
        sequence.verify(ack).acknowledge();
    }

    @Test
    void acknowledgesAlreadyProcessedEvent() throws Exception {
        when(repository.insert(event, "worker-test", 2, 17L)).thenReturn(false);
        listener.consume(record("client-42"), ack);
        verify(ack).acknowledge();
    }

    @Test
    void doesNotAcknowledgeWhenDatabaseFails() throws Exception {
        when(repository.insert(any(), anyString(), anyInt(), anyLong()))
                .thenThrow(new IllegalStateException("database unavailable"));
        var record = record("client-42");
        assertThrows(IllegalStateException.class, () -> listener.consume(record, ack));
        verifyNoInteractions(ack);
    }

    @Test
    void rejectsIncorrectPartitioningKey() throws Exception {
        var record = record("other-client");
        assertThrows(IllegalArgumentException.class, () -> listener.consume(record, ack));
        verifyNoInteractions(repository, ack);
    }
}
