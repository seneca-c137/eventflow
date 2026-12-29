package com.eventflow.repository;

import java.time.Duration;
import java.util.List;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.beans.factory.annotation.Value;

@Repository
public class OrderDeliveryRepository {

    private final JdbcTemplate jdbc;
    private final int agingSeconds;

    public OrderDeliveryRepository(JdbcTemplate jdbc,
            @Value("${eventflow.messaging.aging-seconds:300}") int agingSeconds) {
        if (agingSeconds < 1) {
            throw new IllegalArgumentException("aging-second must be positive");
        }
        this.jdbc = jdbc;
        this.agingSeconds = agingSeconds;
    }

    public record ReadyOrder(String eventId, String priority, int failedAttempts) {
    }

    public List<ReadyOrder> readyOrders() {
        return jdbc.query("""
                WITH ready AS (
                    SELECT event_id, priority, failed_attempts, received_at,
                           GREATEST(received_at, available_at, next_attempt_at) AS ready_since
                    FROM event_inbox
                    WHERE event_type = 'ORDER_CREATED' AND status = 'PENDING'
                      AND published_at IS NULL
                      AND (available_at IS NULL OR available_at <= CURRENT_TIMESTAMP)
                      AND (next_attempt_at IS NULL OR next_attempt_at <= CURRENT_TIMESTAMP)
                )
                SELECT event_id, priority, failed_attempts
                FROM ready
                ORDER BY CASE
                             WHEN ready_since <= CURRENT_TIMESTAMP
                                     - CAST(? AS integer) * INTERVAL '1 second'
                             THEN ready_since
                         END ASC NULLS LAST,
                         CASE priority
                             WHEN 'HIGH' THEN 0
                             WHEN 'NORMAL' THEN 1
                             WHEN 'LOW' THEN 2
                         END,
                         received_at,
                         event_id
                LIMIT 100
                """, (row, rowNumber) -> new ReadyOrder(
                row.getString("event_id"),
                row.getString("priority"), row.getInt("failed_attempts")), agingSeconds);
    }

    public void markPublished(String eventId, int failedAttempts) {
        // A late confirmation from an earlier attempt must not hide its pending retry.
        jdbc.update("""
                UPDATE event_inbox SET published_at = clock_timestamp()
                WHERE event_id = ? AND failed_attempts = ? AND published_at IS NULL
                """, eventId, failedAttempts);
    }

    public Integer claim(String eventId) {
        var attempts = jdbc.query("""
                UPDATE event_inbox SET status = 'PROCESSING'
                WHERE event_id = ? AND status = 'PENDING' AND event_type = 'ORDER_CREATED'
                  AND (available_at IS NULL OR available_at <= CURRENT_TIMESTAMP)
                  AND (next_attempt_at IS NULL OR next_attempt_at <= CURRENT_TIMESTAMP)
                RETURNING failed_attempts + 1
                """, (row, index) -> row.getInt(1), eventId);
        return attempts.isEmpty() ? null : attempts.getFirst();
    }

    public void scheduleRetry(String eventId, String reason, long delayMillis) {
        jdbc.update("""
                UPDATE event_inbox SET status = 'PENDING', failed_attempts = failed_attempts + 1,
                    failure_reason = ?, published_at = NULL,
                    next_attempt_at = clock_timestamp() + ? * interval '1 millisecond'
                WHERE event_id = ?
                """, reason, delayMillis, eventId);
    }

    public void deadLetter(String eventId, String reason) {
        jdbc.update("""
                UPDATE event_inbox SET status = 'DEAD_LETTERED', failed_attempts = failed_attempts + 1,
                    failure_reason = ?, next_attempt_at = NULL, dead_lettered_at = clock_timestamp()
                WHERE event_id = ?
                """, reason, eventId);
    }

    public List<String> unpublishedDeadLetters() {
        return jdbc.queryForList("""
                SELECT event_id FROM event_inbox WHERE status = 'DEAD_LETTERED'
                  AND dlq_published_at IS NULL ORDER BY dead_lettered_at, event_id LIMIT 100
                """, String.class);
    }

    public void markDeadLetterPublished(String eventId) {
        jdbc.update("""
                UPDATE event_inbox SET dlq_published_at = clock_timestamp()
                WHERE event_id = ? AND status = 'DEAD_LETTERED' AND dlq_published_at IS NULL
                """, eventId);
    }

    public Duration complete(String eventId) {
        jdbc.update("""
                INSERT INTO order_outcome (event_id, order_id, amount_minor, currency)
                SELECT event_id, payload ->> 'orderId', (payload ->> 'amountMinor')::bigint,
                       payload ->> 'currency'
                FROM event_inbox WHERE event_id = ?
                """, eventId);
        return jdbc.queryForObject("""
                UPDATE event_inbox AS inbox SET status = 'COMPLETED', next_attempt_at = NULL
                FROM order_outcome AS outcome
                WHERE inbox.event_id = ? AND outcome.event_id = inbox.event_id
                RETURNING inbox.received_at, outcome.completed_at
                """, (row, index) -> Duration.between(row.getTimestamp("received_at").toInstant(),
                        row.getTimestamp("completed_at").toInstant()), eventId);
    }

    public record ReadyBacklog(String priority, long count, double oldestReadyAgeSeconds) {
    }

    public List<ReadyBacklog> readyBacklog() {
        return jdbc.query("""
                WITH ready_by_priority AS (
                    SELECT priority,
                           COUNT(*) AS ready_count,
                           MIN(GREATEST(received_at, available_at, next_attempt_at)) AS oldest_ready_since
                    FROM event_inbox
                    WHERE event_type = 'ORDER_CREATED'
                      AND status = 'PENDING'
                      AND published_at IS NULL
                      AND (available_at IS NULL OR available_at <= CURRENT_TIMESTAMP)
                      AND (next_attempt_at IS NULL OR next_attempt_at <= CURRENT_TIMESTAMP)
                    GROUP BY priority
                )
                SELECT priorities.priority,
                       COALESCE(ready.ready_count, 0) AS ready_count,
                       COALESCE(
                           EXTRACT(EPOCH FROM CURRENT_TIMESTAMP - ready.oldest_ready_since),
                           0
                       ) AS oldest_ready_age_seconds
                FROM (VALUES ('HIGH'), ('NORMAL'), ('LOW')) AS priorities(priority)
                LEFT JOIN ready_by_priority ready ON ready.priority = priorities.priority
                """, (row, rowNumber) -> new ReadyBacklog(
                row.getString("priority"),
                row.getLong("ready_count"),
                row.getDouble("oldest_ready_age_seconds")));
    }

    public record DeadLetterBacklog(long total, long unpublished) {
    }

    public DeadLetterBacklog deadLetterBacklog() {
        return jdbc.queryForObject("""
                SELECT COUNT(*) AS total,
                       COUNT(*) FILTER (WHERE dlq_published_at IS NULL) AS unpublished
                FROM event_inbox
                WHERE status = 'DEAD_LETTERED'
                """, (row, rowNumber) -> new DeadLetterBacklog(
                row.getLong("total"),
                row.getLong("unpublished")));
    }

    public long countOrdersWaitingToRetry() {
        return jdbc.queryForObject("""
                SELECT COUNT(*)
                FROM event_inbox
                WHERE event_type = 'ORDER_CREATED'
                  AND status = 'PENDING'
                  AND next_attempt_at IS NOT NULL
                  AND published_at IS NULL
                """, Long.class);
    }
}
