
package com.eventflow.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(properties = "eventflow.messaging.enabled=false")
@Transactional
class OrderDeliveryRepositoryTest {

    @Autowired
    private OrderDeliveryRepository repository;

    @Autowired
    private JdbcTemplate jdbc;

    // Dispatch skips future events and orders ready events by priority, then
    // arrival.
    @Test
    void selectsReadyEventsByPriorityThenArrivalTime() {
        String prefix = "dispatch-test-" + UUID.randomUUID() + "-";
        var now = OffsetDateTime.now();

        insert(prefix + "normal", "NORMAL", now.minusMinutes(3), null);
        insert(prefix + "high-first", "HIGH", now.minusMinutes(2), null);
        insert(prefix + "high-second", "HIGH", now.minusMinutes(1), null);
        insert(prefix + "future-high", "HIGH", now, now.plusDays(1));

        var selected = repository.readyOrders().stream()
                .map(OrderDeliveryRepository.ReadyOrder::eventId)
                .filter(id -> id.startsWith(prefix))
                .toList();

        assertEquals(
                List.of(prefix + "high-first", prefix + "high-second", prefix + "normal"),
                selected);
    }

    // An overdue LOW event gets a slot ahead of 100 fresh HIGH events.
    @Test
    void includesOverdueLowPriorityEventWhenHighPriorityFillsBatch() {
        String prefix = "aging-test-" + UUID.randomUUID() + "-";
        var now = OffsetDateTime.now();
        String overdueId = prefix + "overdue-low";

        insert(overdueId, "LOW", now.minusMinutes(10), null);

        for (int index = 0; index < 100; index++) {
            insert(prefix + "high-" + index, "HIGH", now.minusSeconds(10), null);
        }

        var firstSelectedId = repository.readyOrders().stream()
                .map(OrderDeliveryRepository.ReadyOrder::eventId)
                .filter(id -> id.startsWith(prefix))
                .findFirst()
                .orElseThrow();

        assertEquals(overdueId, firstSelectedId);
    }

    private void insert(String id, String priority, OffsetDateTime receivedAt,
            OffsetDateTime availableAt) {
        jdbc.update("""
                INSERT INTO event_inbox (
                    event_id, event_type, user_id, event_time, received_at,
                    available_at, priority, payload, request_fingerprint
                )
                VALUES (?, 'ORDER_CREATED', 'test-user', ?, ?, ?, ?, '{}'::jsonb, ?)
                """, id, receivedAt, receivedAt, availableAt, priority, "a".repeat(64));
    }

    @Test
    void measuresTheEntireEligibleBacklogByPriority() {
        var now = jdbc.queryForObject(
                "SELECT CURRENT_TIMESTAMP",
                (row, rowNumber) -> row.getObject(1, OffsetDateTime.class));

        for (var backlog : repository.readyBacklog()) {
            assertEquals(0, backlog.count());
            assertEquals(0.0, backlog.oldestReadyAgeSeconds(), 0.001);
        }

        insert("metrics-low", "LOW", now.minusMinutes(10), now.minusMinutes(2));
        insert("metrics-future", "NORMAL", now, now.plusHours(1));
        insert("metrics-published", "NORMAL", now.minusMinutes(5), null);
        repository.markPublished("metrics-published");

        for (int index = 0; index < 101; index++) {
            insert("metrics-high-" + index, "HIGH", now.minusSeconds(30), null);
        }

        var backlog = repository.readyBacklog();
        assertEquals(List.of(
                new OrderDeliveryRepository.ReadyBacklog("HIGH", 101, 30.0),
                new OrderDeliveryRepository.ReadyBacklog("NORMAL", 0, 0.0),
                new OrderDeliveryRepository.ReadyBacklog("LOW", 1, 120.0)), backlog);
    }

}
