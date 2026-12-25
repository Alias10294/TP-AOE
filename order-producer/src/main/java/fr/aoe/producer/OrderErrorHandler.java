package fr.aoe.producer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.*;

@RestControllerAdvice
public class OrderErrorHandler {
    private static final Logger LOG = LoggerFactory.getLogger(OrderErrorHandler.class);

    @ExceptionHandler(OrderPublicationException.class)
    @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
    public ProblemDetail publicationFailed(OrderPublicationException error) {
        LOG.error("Publication not confirmed for {}", error.getOrderId(), error);
        var problem = ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
                "Order stored in PostgreSQL, but Kafka publication was not confirmed.");
        problem.setTitle("Kafka publication not confirmed");
        problem.setProperty("orderId", error.getOrderId());
        return problem;
    }
}
