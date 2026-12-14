package com.eventflow.dto;

import java.time.OffsetDateTime;

public record InboxEvent(
        String eventId,
        String eventType,
        String userId,
        OffsetDateTime eventTime,
        OffsetDateTime availableAt,
        String priority,
        String payloadJson,
        String requestFingerprint
) {
}
