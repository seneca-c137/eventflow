package com.eventflow.messaging;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

import com.eventflow.config.RabbitMQConfig;
import com.eventflow.repository.OrderDeliveryRepository;
import com.eventflow.repository.OrderDeliveryRepository.ReadyOrder;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;

public class EventPublisher {

    private static final Logger LOG = LoggerFactory.getLogger(EventPublisher.class);
    private static final int DEFAULT_MAX_IN_FLIGHT = 100;
    private static final Duration DEFAULT_CONFIRM_TIMEOUT = Duration.ofSeconds(5);

    private final RabbitTemplate rabbit;
    private final OrderDeliveryRepository orders;
    private final Timer publishConfirmTimer;
    private final int maxInFlight;
    private final long confirmTimeoutNanos;

    public EventPublisher(RabbitTemplate rabbit, OrderDeliveryRepository orders, Timer publishConfirmTimer) {
        this(rabbit, orders, publishConfirmTimer, DEFAULT_MAX_IN_FLIGHT, DEFAULT_CONFIRM_TIMEOUT);
    }

    public EventPublisher(RabbitTemplate rabbit, OrderDeliveryRepository orders, Timer publishConfirmTimer,
            int maxInFlight, Duration confirmTimeout) {
        if (maxInFlight < 1) {
            throw new IllegalArgumentException("maxInFlight must be positive");
        }
        if (confirmTimeout == null || confirmTimeout.isNegative() || confirmTimeout.isZero()) {
            throw new IllegalArgumentException("confirmTimeout must be positive");
        }
        this.rabbit = rabbit;
        this.orders = orders;
        this.publishConfirmTimer = publishConfirmTimer;
        this.maxInFlight = maxInFlight;
        this.confirmTimeoutNanos = confirmTimeout.toNanos();
    }

    // Committed inbox rows double as the outbox until the broker confirms routing.
    @Scheduled(fixedDelayString = "${eventflow.messaging.poll-ms:500}")
    public void publishReadyOrders() throws InterruptedException {
        List<ReadyOrder> ready = orders.readyOrders();
        for (int start = 0; start < ready.size(); start += maxInFlight) {
            int end = Math.min(start + maxInFlight, ready.size());
            List<InFlightOrder> inFlight = new ArrayList<>(end - start);

            for (int index = start; index < end; index++) {
                InFlightOrder sent = sendOrder(ready.get(index));
                if (sent != null) {
                    inFlight.add(sent);
                }
            }

            for (InFlightOrder pending : inFlight) {
                collectConfirmation(pending);
            }
        }
    }

    @Scheduled(fixedDelayString = "${eventflow.recovery.dlq-poll-ms:1000}")
    public void publishDeadLetters() throws InterruptedException, ExecutionException, TimeoutException {
        for (String eventId : orders.unpublishedDeadLetters()) {
            publish("", RabbitMQConfig.DEAD_LETTER_QUEUE, eventId, 0);
            orders.markDeadLetterPublished(eventId);
        }
    }

    private InFlightOrder sendOrder(ReadyOrder order) {
        String eventId = order.eventId();
        int priority;
        switch (order.priority()) {
            case "LOW" -> priority = 0;
            case "NORMAL" -> priority = 1;
            case "HIGH" -> priority = 2;
            default -> {
                LOG.warn("Unexpected priority for event {}: {}", eventId, order.priority());
                return null;
            }
        }

        var correlation = new CorrelationData();
        var confirmedNanos = new AtomicLong(-1L);
        long startNanos = System.nanoTime();
        long deadlineNanos = startNanos + confirmTimeoutNanos;
        CompletableFuture<CorrelationData.Confirm> future = correlation.getFuture()
                .whenComplete((confirm, failure) -> {
                    if (failure == null && confirm != null && confirm.ack()) {
                        confirmedNanos.compareAndSet(-1L, System.nanoTime() - startNanos);
                    }
                });

        try {
            sendMessage(RabbitMQConfig.EXCHANGE, RabbitMQConfig.ROUTING_KEY, eventId, priority, correlation);
        } catch (RuntimeException failure) {
            LOG.warn("Failed to send order {} (attempt {})", eventId, order.failedAttempts(), failure);
            return null;
        }
        return new InFlightOrder(order, correlation, future, confirmedNanos, deadlineNanos);
    }

    private void collectConfirmation(InFlightOrder inFlight) throws InterruptedException {
        String eventId = inFlight.order().eventId();
        int failedAttempts = inFlight.order().failedAttempts();
        CorrelationData.Confirm confirm;
        try {
            if (inFlight.future().isDone()) {
                confirm = inFlight.future().get();
            } else {
                long remainingNanos = inFlight.deadlineNanos() - System.nanoTime();
                if (remainingNanos <= 0) {
                    LOG.warn("Timed out waiting for RabbitMQ confirm for order {} (attempt {})",
                            eventId, failedAttempts);
                    return;
                }
                confirm = inFlight.future().get(remainingNanos, TimeUnit.NANOSECONDS);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw interrupted;
        } catch (TimeoutException timeout) {
            LOG.warn("Timed out waiting for RabbitMQ confirm for order {} (attempt {})",
                    eventId, failedAttempts);
            return;
        } catch (ExecutionException | RuntimeException failure) {
            LOG.warn("RabbitMQ confirmation failed for order {} (attempt {})",
                    eventId, failedAttempts, failure);
            return;
        }

        if (confirm == null || !confirm.ack() || inFlight.correlation().getReturned() != null) {
            LOG.warn("RabbitMQ rejected or returned order {} (attempt {})", eventId, failedAttempts);
            return;
        }

        long elapsedNanos = inFlight.confirmedNanos().get();
        if (elapsedNanos >= 0) {
            publishConfirmTimer.record(elapsedNanos, TimeUnit.NANOSECONDS);
        }
        try {
            orders.markPublished(eventId, failedAttempts);
        } catch (DataAccessException failure) {
            LOG.warn("Failed to mark order {} published (attempt {})", eventId, failedAttempts, failure);
        }
    }

    private void publish(String exchange, String routingKey, String eventId, int priority)
            throws InterruptedException, ExecutionException, TimeoutException {
        var correlation = new CorrelationData();
        sendMessage(exchange, routingKey, eventId, priority, correlation);

        var confirm = correlation.getFuture().get(DEFAULT_CONFIRM_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS);
        if (!confirm.ack() || correlation.getReturned() != null) {
            throw new IllegalStateException("RabbitMQ rejected or returned order " + eventId);
        }
    }

    private void sendMessage(String exchange, String routingKey, String eventId, int priority,
            CorrelationData correlation) {
        rabbit.convertAndSend(exchange, routingKey, eventId, message -> {
            message.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
            message.getMessageProperties().setPriority(priority);
            return message;
        }, correlation);
    }

    private record InFlightOrder(
            ReadyOrder order,
            CorrelationData correlation,
            CompletableFuture<CorrelationData.Confirm> future,
            AtomicLong confirmedNanos,
            long deadlineNanos) {
    }
}
