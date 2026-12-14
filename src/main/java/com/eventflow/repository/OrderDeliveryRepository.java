package com.eventflow.repository;

import java.util.List;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class OrderDeliveryRepository {

    private final JdbcTemplate jdbc;

    public OrderDeliveryRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public List<String> readyIds() {
        return jdbc.queryForList("""
                SELECT event_id FROM event_inbox
                WHERE event_type = 'ORDER_CREATED' AND status = 'PENDING'
                  AND published_at IS NULL
                  AND (available_at IS NULL OR available_at <= CURRENT_TIMESTAMP)
                ORDER BY received_at, event_id
                LIMIT 100
                """, String.class);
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
}
