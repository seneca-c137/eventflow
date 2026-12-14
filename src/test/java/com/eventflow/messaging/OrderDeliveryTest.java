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
}
