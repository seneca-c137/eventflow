ALTER TABLE event_inbox ADD COLUMN published_at TIMESTAMPTZ;

CREATE INDEX event_inbox_unpublished ON event_inbox (received_at, event_id)
    WHERE status = 'PENDING' AND published_at IS NULL;

CREATE TABLE order_outcome (
    event_id TEXT PRIMARY KEY REFERENCES event_inbox(event_id),
    order_id TEXT NOT NULL,
    amount_minor BIGINT NOT NULL CHECK (amount_minor >= 0),
    currency TEXT NOT NULL,
    completed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
