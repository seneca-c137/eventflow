package com.eventflow.repository;

import static com.eventflow.repository.EventInboxRepository.Admission.ACCEPTED;
import static com.eventflow.repository.EventInboxRepository.Admission.CONFLICT;
import static com.eventflow.repository.EventInboxRepository.Admission.DUPLICATE;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.eventflow.dto.InboxEvent;
import com.eventflow.repository.EventInboxRepository.Admission;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(properties = "eventflow.messaging.enabled=false")
class EventInboxRepositoryTest {

    @Autowired
    private EventInboxRepository repository;

    @Autowired
    private JdbcTemplate jdbc;

    // Concurrent identical submissions share one row, and changed content conflicts.
    @Test
    void admitsOneRowForConcurrentRetriesAndRejectsChangedContent() throws Exception {
        String eventId = "test-" + UUID.randomUUID();
        OffsetDateTime eventTime = OffsetDateTime.parse("2026-12-13T10:30:00Z");
        var original = new InboxEvent(
                eventId, "ORDER_CREATED", "user-42", eventTime, null, "NORMAL",
                """
                {"orderId":"order-501","amountMinor":250000,"currency":"INR"}
                """,
                "a".repeat(64)
        );
        var changed = new InboxEvent(
                eventId, "ORDER_CREATED", "user-42", eventTime, null, "NORMAL",
                """
                {"orderId":"order-501","amountMinor":350000,"currency":"INR"}
                """,
                "b".repeat(64)
        );

        var start = new CyclicBarrier(2);
        Callable<Admission> submitEvent = () -> {
            start.await(10, TimeUnit.SECONDS);
            return repository.admit(original);
        };
        try (var workers = Executors.newFixedThreadPool(2)) {
            var first = workers.submit(submitEvent);
            var second = workers.submit(submitEvent);

            assertEquals(Set.of(ACCEPTED, DUPLICATE), Set.copyOf(List.of(
                    first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS))));
            assertEquals(CONFLICT, repository.admit(changed));

            Long rows = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM event_inbox WHERE event_id = ?", Long.class, eventId);
            assertEquals(1L, rows);
        } finally {
            jdbc.update("DELETE FROM event_inbox WHERE event_id = ?", eventId);
        }
    }
}
