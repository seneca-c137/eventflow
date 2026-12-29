ALTER TABLE event_inbox
    DROP CONSTRAINT event_inbox_status_check,
    ADD CHECK (status IN ('PENDING', 'PROCESSING', 'COMPLETED', 'DEAD_LETTERED')),
    ADD COLUMN failed_attempts integer NOT NULL DEFAULT 0 CHECK (failed_attempts >= 0),
    ADD COLUMN next_attempt_at timestamptz,
    ADD COLUMN failure_reason text,
    ADD COLUMN dead_lettered_at timestamptz,
    ADD COLUMN dlq_published_at timestamptz;

CREATE INDEX event_inbox_pending_dead_letter ON event_inbox (dead_lettered_at, event_id)
    WHERE status = 'DEAD_LETTERED' AND dlq_published_at IS NULL;
