package com.eventflow.repository;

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

    public record ReadyOrder(String eventId, String priority) {
    }

    public List<ReadyOrder> readyOrders() {
        return jdbc.query("""
                WITH ready AS (
                    SELECT event_id, priority, received_at,
                           GREATEST(received_at, available_at) AS ready_since
                    FROM event_inbox
                    WHERE event_type = 'ORDER_CREATED' AND status = 'PENDING'
                      AND published_at IS NULL
                      AND (available_at IS NULL OR available_at <= CURRENT_TIMESTAMP)
                )
                SELECT event_id, priority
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
                row.getString("priority")), agingSeconds);
    }

    public void markPublished(String eventId) {
        jdbc.update("""
                UPDATE event_inbox SET published_at = clock_timestamp()
                WHERE event_id = ? AND published_at IS NULL
                """, eventId);
    }

    public boolean claim(String eventId) {
        return jdbc.update("""
                UPDATE event_inbox SET status = 'PROCESSING'
                WHERE event_id = ? AND status = 'PENDING' AND event_type = 'ORDER_CREATED'
                  AND (available_at IS NULL OR available_at <= CURRENT_TIMESTAMP)
                """, eventId) == 1;
    }

    public void complete(String eventId) {
        jdbc.update("""
                INSERT INTO order_outcome (event_id, order_id, amount_minor, currency)
                SELECT event_id, payload ->> 'orderId', (payload ->> 'amountMinor')::bigint,
                       payload ->> 'currency'
                FROM event_inbox WHERE event_id = ?
                """, eventId);
        jdbc.update("UPDATE event_inbox SET status = 'COMPLETED' WHERE event_id = ?", eventId);
    }

    public record ReadyBacklog(String priority, long count, double oldestReadyAgeSeconds) {
    }

    public List<ReadyBacklog> readyBacklog() {
        return jdbc.query("""
                WITH ready_by_priority AS (
                    SELECT priority,
                           COUNT(*) AS ready_count,
                           MIN(GREATEST(received_at, available_at)) AS oldest_ready_since
                    FROM event_inbox
                    WHERE event_type = 'ORDER_CREATED'
                      AND status = 'PENDING'
                      AND published_at IS NULL
                      AND (available_at IS NULL OR available_at <= CURRENT_TIMESTAMP)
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
}
