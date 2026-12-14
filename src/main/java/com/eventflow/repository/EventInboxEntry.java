package com.eventflow.repository;

import java.time.OffsetDateTime;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

@Entity
@Table(name = "event_inbox")
public class EventInboxEntry {

    @Id
    @Column(name = "event_id")
    private String eventId;

    @Column(name = "event_type")
    private String eventType;

    @Column(name = "user_id")
    private String userId;

    @Column(name = "event_time")
    private OffsetDateTime eventTime;

    @Column(name = "available_at")
    private OffsetDateTime availableAt;

    private String priority;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(columnDefinition = "jsonb")
    private String payload;

    @Column(name = "request_fingerprint")
    private String requestFingerprint;

    private String status;

    protected EventInboxEntry() {
    }
}
