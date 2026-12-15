package com.eventflow.messaging;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.eventflow.config.RabbitMQConfig;
import com.eventflow.repository.OrderDeliveryRepository;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Scheduled;

public class EventPublisher {

    private final RabbitTemplate rabbit;
    private final OrderDeliveryRepository orders;

    public EventPublisher(RabbitTemplate rabbit, OrderDeliveryRepository orders) {
        this.rabbit = rabbit;
        this.orders = orders;
    }

    // Committed inbox rows double as the outbox until the broker confirms routing.
    @Scheduled(fixedDelayString = "${eventflow.messaging.poll-ms:500}")
    public void publishReadyOrders() throws InterruptedException, ExecutionException, TimeoutException {
        for (var order : orders.readyOrders()) {
            String eventId = order.eventId();
            int priority = switch (order.priority()) {
                case "LOW" -> 0;
                case "NORMAL" -> 1;
                case "HIGH" -> 2;
                default -> throw new IllegalArgumentException(
                        "Unexpected priority for event" + eventId + ":" + order.priority());
            };

            var correlation = new CorrelationData();
            rabbit.convertAndSend(RabbitMQConfig.EXCHANGE, RabbitMQConfig.ROUTING_KEY, eventId, message -> {
                message.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                message.getMessageProperties().setPriority(priority);
                return message;
            }, correlation);

            var confirm = correlation.getFuture().get(5, TimeUnit.SECONDS);
            if (!confirm.ack() || correlation.getReturned() != null) {
                throw new IllegalStateException("RabbitMQ rejected or returned order " + eventId);
            }
            orders.markPublished(eventId);
        }
    }
}
