package com.eventflow.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.eventflow.config.RabbitMQConfig;
import com.eventflow.repository.OrderDeliveryRepository;
import com.eventflow.repository.OrderDeliveryRepository.ReadyOrder;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

class EventPublisherTest {

    private final RabbitTemplate rabbit = mock(RabbitTemplate.class);
    private final OrderDeliveryRepository orders = mock(OrderDeliveryRepository.class);
    private final Timer timer = new SimpleMeterRegistry().timer("eventflow.publish.confirm");
    private final EventPublisher publisher = new EventPublisher(rabbit, orders, timer);

    @Test
    void countsConfirmedOrdersAndRetriesBeforeTrackingAndSkipsDeadLetters() throws Exception {
        when(orders.readyOrders()).thenReturn(List.of(
                new ReadyOrder("first", "HIGH", 0), new ReadyOrder("retry", "LOW", 1)));
        when(orders.unpublishedDeadLetters()).thenReturn(List.of("dead"));
        simulateBroker(Map.of("first", "ack", "retry", "ack", "dead", "ack"));
        doAnswer(call -> {
            assertEquals(1, timer.count());
            return null;
        }).when(orders).markPublished("first", 0);

        publisher.publishReadyOrders();
        assertEquals(2, timer.count());
        verify(orders).markPublished("retry", 1);
        publisher.publishDeadLetters();
        assertEquals(2, timer.count());
        verify(orders).markDeadLetterPublished("dead");
    }

    @Test
    void sendsBatchBeforeWaitingAndBoundsInFlightWork() throws Exception {
        var boundedPublisher = new EventPublisher(rabbit, orders, timer, 2, Duration.ofSeconds(1));
        when(orders.readyOrders()).thenReturn(List.of(
                new ReadyOrder("high", "HIGH", 0),
                new ReadyOrder("normal", "NORMAL", 0),
                new ReadyOrder("low-retry", "LOW", 2)));

        List<String> sentOrder = new ArrayList<>();
        List<Integer> sentPriorities = new ArrayList<>();
        List<MessageDeliveryMode> deliveryModes = new ArrayList<>();
        List<CorrelationData> pending = new ArrayList<>();
        AtomicInteger activeInFlight = new AtomicInteger();
        AtomicInteger maxObservedInFlight = new AtomicInteger();
        ScheduledExecutorService broker = Executors.newSingleThreadScheduledExecutor();
        try {
            doAnswer(call -> {
                String eventId = call.getArgument(2);
                MessagePostProcessor processor = call.getArgument(3);
                CorrelationData correlation = call.getArgument(4);
                Message processed = processor.postProcessMessage(new Message(new byte[0], new MessageProperties()));
                sentOrder.add(eventId);
                sentPriorities.add(processed.getMessageProperties().getPriority());
                deliveryModes.add(processed.getMessageProperties().getDeliveryMode());
                pending.add(correlation);
                int current = activeInFlight.incrementAndGet();
                maxObservedInFlight.accumulateAndGet(current, Math::max);
                if (pending.size() == 2 || sentOrder.size() == 3) {
                    List<CorrelationData> toConfirm = List.copyOf(pending);
                    pending.clear();
                    broker.schedule(() -> {
                        for (CorrelationData item : toConfirm) {
                            activeInFlight.decrementAndGet();
                            item.getFuture().complete(new CorrelationData.Confirm(true, null));
                        }
                    }, 10, TimeUnit.MILLISECONDS);
                }
                return null;
            }).when(rabbit).convertAndSend(anyString(), anyString(), anyString(),
                    any(MessagePostProcessor.class), any(CorrelationData.class));

            boundedPublisher.publishReadyOrders();
        } finally {
            broker.shutdownNow();
        }

        assertEquals(List.of("high", "normal", "low-retry"), sentOrder);
        assertEquals(List.of(2, 1, 0), sentPriorities);
        assertEquals(List.of(
                MessageDeliveryMode.PERSISTENT,
                MessageDeliveryMode.PERSISTENT,
                MessageDeliveryMode.PERSISTENT), deliveryModes);
        assertEquals(2, maxObservedInFlight.get());
        assertEquals(3, timer.count());
        verify(orders).markPublished("high", 0);
        verify(orders).markPublished("normal", 0);
        verify(orders).markPublished("low-retry", 2);
    }

    @Test
    void isolatesMixedResultsAndPreservesSuccessfulConfirmationsAndAttempts() throws Exception {
        when(orders.readyOrders()).thenReturn(List.of(
                new ReadyOrder("send-error", "HIGH", 0),
                new ReadyOrder("nack", "NORMAL", 0),
                new ReadyOrder("returned", "NORMAL", 1),
                new ReadyOrder("confirm-error", "NORMAL", 0),
                new ReadyOrder("good-new", "HIGH", 0),
                new ReadyOrder("good-retry", "LOW", 2)));
        simulateBroker(Map.of(
                "send-error", "send-exception",
                "nack", "nack",
                "returned", "returned",
                "confirm-error", "exception",
                "good-new", "ack",
                "good-retry", "ack"));

        publisher.publishReadyOrders();

        assertEquals(2, timer.count());
        verify(orders).markPublished("good-new", 0);
        verify(orders).markPublished("good-retry", 2);
        verify(orders, never()).markPublished("send-error", 0);
        verify(orders, never()).markPublished("nack", 0);
        verify(orders, never()).markPublished("returned", 1);
        verify(orders, never()).markPublished("confirm-error", 0);
    }

    @Test
    void timesConfirmationsWhenBrokerAcknowledgesEvenIfCollectorWaitsOnEarlierTimeout() throws Exception {
        var fastTimeoutPublisher = new EventPublisher(rabbit, orders, timer, 10, Duration.ofMillis(150));
        when(orders.readyOrders()).thenReturn(List.of(
                new ReadyOrder("timed-out", "HIGH", 0),
                new ReadyOrder("fast-ack", "NORMAL", 1)));

        ScheduledExecutorService broker = Executors.newSingleThreadScheduledExecutor();
        try {
            doAnswer(call -> {
                String eventId = call.getArgument(2);
                CorrelationData correlation = call.getArgument(4);
                if (eventId.equals("fast-ack")) {
                    broker.schedule(() -> correlation.getFuture().complete(new CorrelationData.Confirm(true, null)),
                            5, TimeUnit.MILLISECONDS);
                }
                return null;
            }).when(rabbit).convertAndSend(anyString(), anyString(), anyString(),
                    any(MessagePostProcessor.class), any(CorrelationData.class));

            fastTimeoutPublisher.publishReadyOrders();
        } finally {
            broker.shutdownNow();
        }

        assertEquals(1, timer.count());
        assertTrue(timer.totalTime(TimeUnit.MILLISECONDS) < 100.0,
                "Expected confirm timer to reflect broker ack time, not collector timeout wait; got "
                        + timer.totalTime(TimeUnit.MILLISECONDS) + " ms");
        verify(orders, never()).markPublished("timed-out", 0);
        verify(orders).markPublished("fast-ack", 1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"nack", "returned", "exception", "send-exception", "timeout"})
    void skipsUnsuccessfulPublicationsWithoutMarkingPublished(String outcome) throws Exception {
        var shortTimeoutPublisher = new EventPublisher(rabbit, orders, timer, 10, Duration.ofMillis(50));
        when(orders.readyOrders()).thenReturn(List.of(new ReadyOrder("order", "NORMAL", 0)));
        simulateBroker(Map.of("order", outcome));

        shortTimeoutPublisher.publishReadyOrders();

        assertEquals(0, timer.count());
        verify(orders, never()).markPublished(anyString(), anyInt());
    }

    @Test
    void preservesInterruptFlagWhenConfirmationWaitIsInterrupted() {
        when(orders.readyOrders()).thenReturn(List.of(new ReadyOrder("interrupted", "NORMAL", 0)));
        simulateBroker(Map.of("interrupted", "timeout"));

        Thread.currentThread().interrupt();
        try {
            assertThrows(InterruptedException.class, publisher::publishReadyOrders);
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
        assertEquals(0, timer.count());
        verify(orders, never()).markPublished("interrupted", 0);
    }

    private void simulateBroker(Map<String, String> outcomes) {
        doAnswer(call -> {
            String exchange = call.getArgument(0);
            String routingKey = call.getArgument(1);
            String eventId = call.getArgument(2);
            CorrelationData correlation = call.getArgument(4);
            String outcome = outcomes.getOrDefault(eventId, "ack");
            if (!exchange.equals("") && !exchange.equals(RabbitMQConfig.EXCHANGE)) {
                throw new IllegalArgumentException("Unexpected exchange: " + exchange);
            }
            if (exchange.equals(RabbitMQConfig.EXCHANGE) && !routingKey.equals(RabbitMQConfig.ROUTING_KEY)) {
                throw new IllegalArgumentException("Unexpected routing key: " + routingKey);
            }
            if (outcome.equals("send-exception")) {
                throw new IllegalStateException("send failed");
            }
            if (outcome.equals("returned")) {
                correlation.setReturned(mock(ReturnedMessage.class));
            }
            if (outcome.equals("exception")) {
                correlation.getFuture().completeExceptionally(new IllegalStateException("connection closed"));
            } else if (!outcome.equals("timeout")) {
                correlation.getFuture().complete(new CorrelationData.Confirm(!outcome.equals("nack"), null));
            }
            return null;
        }).when(rabbit).convertAndSend(anyString(), anyString(), anyString(),
                any(MessagePostProcessor.class), any(CorrelationData.class));
    }
}
