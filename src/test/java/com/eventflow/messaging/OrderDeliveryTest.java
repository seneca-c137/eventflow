package com.eventflow.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.time.OffsetDateTime;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.eventflow.config.RabbitMQConfig;
import com.eventflow.dto.InboxEvent;
import com.eventflow.repository.OrderDeliveryRepository;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.awaitility.Awaitility;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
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
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest
@EnabledIfEnvironmentVariable(named = "EVENTFLOW_TEST_RABBITMQ", matches = "true")
@DirtiesContext
class OrderDeliveryTest {

    @MockitoSpyBean
    private OrderDeliveryRepository orders;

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

    @Autowired
    private MeterRegistry registry;

    @Autowired
    private TransactionTemplate transactions;

    private Timer completionTimer() {
        return registry.get("eventflow.order.e2e").timer();
    }

    // A committed order completes through RabbitMQ and retains one outcome on redelivery.
    @Test
    void deliversCommittedOrderAndIgnoresRedelivery() throws InterruptedException {
        String id = "delivery-" + UUID.randomUUID();
        long before = completionTimer().count();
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
            Awaitility.await().until(() -> completionTimer().count() == before + 1);
            consumer.receive(id);
            assertEquals(before + 1, completionTimer().count());
            assertEquals(250000L, jdbc.queryForObject(
                    "SELECT amount_minor FROM order_outcome WHERE event_id = ?", Long.class, id));
        } finally {
            jdbc.update("DELETE FROM order_outcome WHERE event_id = ?", id);
            jdbc.update("DELETE FROM event_inbox WHERE event_id = ?", id);
        }
    }

    @Test
    void enclosingRollbackDiscardsCompletionSample() {
        String id = "rollback-" + UUID.randomUUID();
        long before = completionTimer().count();
        transactions.executeWithoutResult(status -> {
            admit(id);
            consumer.receive(id);
            assertEquals(1, outcomes(id));
            assertEquals(before, completionTimer().count());
            status.setRollbackOnly();
        });
        assertEquals(0, outcomes(id));
        assertEquals(before, completionTimer().count());
    }

    // A partial outcome rolls back, waits for its due time and succeeds on the next delivery.
    @Test
    void transientFailureRetriesOnce() throws Exception {
        String id = "retry-" + UUID.randomUUID();
        Timer timer = completionTimer();
        long before = timer.count();
        double previousMicros = timer.totalTime(TimeUnit.MICROSECONDS);
        try {
            doAnswer(invocation -> {
                invocation.callRealMethod();
                throw new TransientDataAccessResourceException("temporary failure after write");
            }).doCallRealMethod().when(orders).complete(id);
            admit(id);
            await(id, "failed_attempts = 1 AND next_attempt_at > clock_timestamp()");
            orders.markPublished(id, 0);
            consumer.receive(id);
            assertEquals(0, outcomes(id));
            assertEquals(before, timer.count());
            await(id, "status = 'COMPLETED'");
            Awaitility.await().until(() -> timer.count() == before + 1);
            long storedMicros = jdbc.queryForObject("""
                    SELECT (EXTRACT(EPOCH FROM completed_at - received_at) * 1000000)::bigint
                    FROM event_inbox JOIN order_outcome USING (event_id) WHERE event_id = ?
                    """, Long.class, id);
            assertEquals(storedMicros, timer.totalTime(TimeUnit.MICROSECONDS) - previousMicros, 0.01);
            assertEquals(1, outcomes(id));
            verify(orders, times(2)).complete(id);
        } finally {
            cleanup(id);
        }
    }

    // Exhaustion persists one dead letter and publishes its ID without a fourth attempt.
    @Test
    void exhaustsThreeAttemptsAndPublishesDeadLetter() throws Exception {
        String id = "dead-" + UUID.randomUUID();
        long before = completionTimer().count();
        try {
            doAnswer(invocation -> {
                throw new TransientDataAccessResourceException("persistent failure");
            }).when(orders).complete(id);
            admit(id);
            await(id, "status = 'DEAD_LETTERED' AND failed_attempts = 3 AND dlq_published_at IS NOT NULL");
            consumer.receive(id);
            verify(orders, times(3)).complete(id);
            assertEquals(before, completionTimer().count());
            assertEquals(0, outcomes(id));
            assertTrue(amqpAdmin.getQueueInfo(RabbitMQConfig.DEAD_LETTER_QUEUE).getMessageCount() >= 1);
        } finally {
            cleanup(id);
        }
    }

    // A database constraint violation goes straight to the terminal state.
    @Test
    void permanentFailureSkipsRetries() throws Exception {
        String id = "invalid-" + UUID.randomUUID();
        try {
            inbox.admit(new InboxEvent(id, "ORDER_CREATED", "user", OffsetDateTime.now(),
                    null, "NORMAL", "{}", "a".repeat(64)));
            await(id, "status = 'DEAD_LETTERED' AND failed_attempts = 1 AND dlq_published_at IS NOT NULL");
            assertEquals(0, outcomes(id));
        } finally {
            cleanup(id);
        }
    }

    private void admit(String id) {
        inbox.admit(new InboxEvent(id, "ORDER_CREATED", "user", OffsetDateTime.now(),
                null, "NORMAL", """
                {"orderId":"order-1","amountMinor":100,"currency":"INR"}
                """, "a".repeat(64)));
    }

    private void await(String id, String condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        do {
            if (Boolean.TRUE.equals(jdbc.queryForObject(
                    "SELECT EXISTS (SELECT 1 FROM event_inbox WHERE event_id = ? AND " + condition + ")",
                    Boolean.class, id))) {
                return;
            }
            Thread.sleep(50);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("Timed out waiting for " + id + " to satisfy " + condition);
    }

    private int outcomes(String id) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM order_outcome WHERE event_id = ?", Integer.class, id);
    }

    private void cleanup(String id) {
        jdbc.update("DELETE FROM order_outcome WHERE event_id = ?", id);
        jdbc.update("DELETE FROM event_inbox WHERE event_id = ?", id);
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
