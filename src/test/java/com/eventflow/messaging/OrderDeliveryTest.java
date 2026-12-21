package com.eventflow.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.OffsetDateTime;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.eventflow.dto.InboxEvent;
import com.eventflow.repository.EventInboxRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;

@SpringBootTest
@EnabledIfEnvironmentVariable(named = "EVENTFLOW_TEST_RABBITMQ", matches = "true")
@DirtiesContext
class OrderDeliveryTest {

    @Autowired
    private EventInboxRepository inbox;

    @Autowired
    private EventConsumer consumer;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @Autowired
    private Queue orderQueue;

    @Autowired
    private RabbitTemplate rabbit;

    // A committed order completes through RabbitMQ and retains one outcome on redelivery.
    @Test
    void deliversCommittedOrderAndIgnoresRedelivery() throws InterruptedException {
        String id = "delivery-" + UUID.randomUUID();
        var order = new InboxEvent(id, "ORDER_CREATED", "user-42", OffsetDateTime.now(),
                null, "NORMAL", """
                {"orderId":"order-501","amountMinor":250000,"currency":"INR"}
                """, "a".repeat(64));
        try {
            assertEquals(EventInboxRepository.Admission.ACCEPTED, inbox.admit(order));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (!delivered(id) && System.nanoTime() < deadline) {
                Thread.sleep(100);
            }
            assertTrue(delivered(id), "Expected broker confirmation and a completed order for " + id);
            consumer.receive(id);
            assertEquals(250000L, jdbc.queryForObject(
                    "SELECT amount_minor FROM order_outcome WHERE event_id = ?", Long.class, id));
        } finally {
            jdbc.update("DELETE FROM order_outcome WHERE event_id = ?", id);
            jdbc.update("DELETE FROM event_inbox WHERE event_id = ?", id);
        }
    }

    private boolean delivered(String id) {
        return Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM event_inbox
                    WHERE event_id = ? AND published_at IS NOT NULL AND status = 'COMPLETED')
                """, Boolean.class, id));
    }

    // RabbitMQ delivers a waiting high-priority message ahead of an earlier low-priority one.
    @Test
    void deliversHighPriorityBeforeEarlierLowPriority() throws Exception {
        String queueName = "priority-test-" + UUID.randomUUID();
        amqpAdmin.declareQueue(
                new Queue(queueName, true, false, false, orderQueue.getArguments()));

        try {
            publishAndConfirm(queueName, "low", 0);
            publishAndConfirm(queueName, "high", 2);

            assertEquals("high", rabbit.receiveAndConvert(queueName, 5_000));
            assertEquals("low", rabbit.receiveAndConvert(queueName, 5_000));
        } finally {
            amqpAdmin.deleteQueue(queueName);
        }
    }

    private void publishAndConfirm(String queueName, String body, int priority)
            throws Exception {
        var correlation = new CorrelationData();
        rabbit.convertAndSend("", queueName, body, message -> {
            message.getMessageProperties().setPriority(priority);
            return message;
        }, correlation);

        assertTrue(correlation.getFuture().get(5, TimeUnit.SECONDS).ack());
        assertEquals(null, correlation.getReturned());
    }
}
