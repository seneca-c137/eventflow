
package com.eventflow.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;

import com.eventflow.metrics.ReadyBacklogMetrics;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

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
    void reportsOnlyOrdersWaitingForRetryPublication() {
        String prefix = "retry-metrics-" + UUID.randomUUID() + "-";
        var now = OffsetDateTime.now();

        var registry = new SimpleMeterRegistry();
        try {
            var metrics = new ReadyBacklogMetrics(repository, registry);
            var gauge = registry.get("eventflow.orders.waiting.to.retry").gauge();
            metrics.refresh();
            double initialCount = gauge.value();

            insert(prefix + "new", "NORMAL", now, null);
            insert(prefix + "scheduled", "NORMAL", now, null);
            insert(prefix + "due", "LOW", now, null);
            repository.scheduleRetry(prefix + "scheduled", "temporary", 60_000);
            repository.scheduleRetry(prefix + "due", "temporary", 0);

            assertEquals(initialCount, gauge.value(), 0.001);
            metrics.refresh();
            assertEquals(initialCount + 2, gauge.value(), 0.001);

            repository.markPublished(prefix + "due", 1);
            repository.deadLetter(prefix + "scheduled", "permanent");
            metrics.refresh();
            assertEquals(initialCount, gauge.value(), 0.001);
        } finally {
            registry.close();
        }
    }

    @Test
    void reportsDeadLetterCountsUsingCachedSnapshot() {
        String prefix = "dlq-metrics-" + UUID.randomUUID() + "-";
        var now = OffsetDateTime.now();

        var registry = new SimpleMeterRegistry();
        try {
            var spiedRepository = spy(new OrderDeliveryRepository(jdbc, 300));
            var metrics = new ReadyBacklogMetrics(spiedRepository, registry);
            var totalGauge = registry.get("eventflow.orders.dead.lettered").gauge();
            var unpublishedGauge = registry.get("eventflow.orders.dlq.unpublished").gauge();
            var lastSuccessGauge = registry.get("eventflow.inbox.ready.last.success.timestamp.seconds").gauge();

            assertTrue(Double.isNaN(totalGauge.value()));
            assertTrue(Double.isNaN(unpublishedGauge.value()));
            assertTrue(Double.isNaN(lastSuccessGauge.value()));

            metrics.refresh();
            double initialTotal = totalGauge.value();
            double initialUnpublished = unpublishedGauge.value();
            double initialTimestamp = lastSuccessGauge.value();

            insert(prefix + "pending", "NORMAL", now, null);
            insert(prefix + "processing", "NORMAL", now, null);
            jdbc.update("UPDATE event_inbox SET status = 'PROCESSING' WHERE event_id = ?", prefix + "processing");
            insert(prefix + "completed", "NORMAL", now, null);
            jdbc.update("UPDATE event_inbox SET status = 'COMPLETED' WHERE event_id = ?", prefix + "completed");
            insert(prefix + "dlq-unpublished", "HIGH", now, null);
            repository.deadLetter(prefix + "dlq-unpublished", "temporary");
            insert(prefix + "dlq-published", "LOW", now, null);
            repository.deadLetter(prefix + "dlq-published", "permanent");
            repository.markDeadLetterPublished(prefix + "dlq-published");

            assertEquals(initialTotal, totalGauge.value(), 0.001);
            assertEquals(initialUnpublished, unpublishedGauge.value(), 0.001);

            metrics.refresh();
            assertEquals(initialTotal + 2, totalGauge.value(), 0.001);
            assertEquals(initialUnpublished + 1, unpublishedGauge.value(), 0.001);
            assertTrue(lastSuccessGauge.value() >= initialTimestamp);

            repository.markDeadLetterPublished(prefix + "dlq-unpublished");
            assertEquals(initialTotal + 2, totalGauge.value(), 0.001);
            assertEquals(initialUnpublished + 1, unpublishedGauge.value(), 0.001);

            metrics.refresh();
            assertEquals(initialTotal + 2, totalGauge.value(), 0.001);
            assertEquals(initialUnpublished, unpublishedGauge.value(), 0.001);

            double stableTimestamp = lastSuccessGauge.value();
            doThrow(new DataAccessResourceFailureException("db unavailable"))
                    .when(spiedRepository).deadLetterBacklog();
            metrics.refresh();
            assertEquals(initialTotal + 2, totalGauge.value(), 0.001);
            assertEquals(initialUnpublished, unpublishedGauge.value(), 0.001);
            assertEquals(stableTimestamp, lastSuccessGauge.value(), 0.001);
        } finally {
            registry.close();
        }
    }

    @Test
    void fencesStaleAttemptWhenMarkingPublished() {
        String id = "stale-fence-" + UUID.randomUUID();
        insert(id, "NORMAL", OffsetDateTime.now(), null);

        repository.scheduleRetry(id, "temporary", 0);
        repository.markPublished(id, 0);

        Integer unpublishedAfterStale = jdbc.queryForObject(
                "SELECT COUNT(*) FROM event_inbox WHERE event_id = ? AND published_at IS NULL",
                Integer.class, id);
        assertEquals(1, unpublishedAfterStale);

        repository.markPublished(id, 1);
        Integer publishedAfterCurrent = jdbc.queryForObject(
                "SELECT COUNT(*) FROM event_inbox WHERE event_id = ? AND published_at IS NOT NULL",
                Integer.class, id);
        assertEquals(1, publishedAfterCurrent);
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
        repository.markPublished("metrics-published", 0);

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
