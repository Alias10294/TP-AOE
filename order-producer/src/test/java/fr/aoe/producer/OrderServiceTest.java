package fr.aoe.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class OrderServiceTest {
    private final OrderRepository repository = mock(OrderRepository.class);
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final ObjectMapper json = new ObjectMapper().findAndRegisterModules();
    private OrderService service;

    @BeforeEach
    void configure() {
        service = new OrderService(repository, kafka, json, "orders.created", 100);
    }

    private CreateOrderRequest request() {
        return new CreateOrderRequest("client-42", new BigDecimal("19.99"));
    }

    @Test
    void persistsBeforeSendingAndUsesCustomerIdAsKey() throws Exception {
        when(kafka.send(eq("orders.created"), eq("client-42"), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        var order = service.create(request());

        assertNotNull(order.orderId());
        var payload = ArgumentCaptor.forClass(String.class);
        var sequence = inOrder(repository, kafka);
        sequence.verify(repository).insert(order);
        sequence.verify(kafka).send(eq("orders.created"), eq("client-42"), payload.capture());
        assertEquals(order, json.readValue(payload.getValue(), OrderCreatedEvent.class));
    }

    @Test
    void brokerFailureDoesNotReturnSuccess() {
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")));
        var error = assertThrows(OrderPublicationException.class, () -> service.create(request()));
        var order = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        verify(repository).insert(order.capture());
        assertEquals(order.getValue().orderId(), error.getOrderId());
    }

    @Test
    void noAcknowledgementBeforeTimeoutDoesNotReturnSuccess() {
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenReturn(new CompletableFuture<SendResult<String, String>>());
        var error = assertThrows(OrderPublicationException.class, () -> service.create(request()));
        assertInstanceOf(TimeoutException.class, error.getCause());
    }

    @Test
    void databaseFailurePreventsPublication() {
        doThrow(new IllegalStateException("database unavailable")).when(repository).insert(any());
        assertThrows(IllegalStateException.class, () -> service.create(request()));
        verifyNoInteractions(kafka);
    }
}
