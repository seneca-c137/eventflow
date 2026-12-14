package com.eventflow.ingestion;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import com.eventflow.dto.SubmitEventRequest;
import com.eventflow.dto.SubmitEventRequest.Priority;

public record EventRequest(
        String eventId,
        String eventType,
        String userId,
        OffsetDateTime eventTime,
        OffsetDateTime availableAt,
        String priority,
        OrderPayload payload
) {

    public static EventRequest fromValidated(SubmitEventRequest request) {
        var submittedPayload = request.payload();
        var payload = new OrderPayload(
                submittedPayload.orderId(),
                submittedPayload.amountMinor().longValueExact(),
                submittedPayload.currency()
        );
        var priority = request.priority() == null ? Priority.NORMAL : request.priority();
        var availableAt = request.availableAt();

        return new EventRequest(
                request.eventId(),
                request.eventType().name(),
                request.userId(),
                request.timestamp().withOffsetSameInstant(ZoneOffset.UTC),
                availableAt == null ? null : availableAt.withOffsetSameInstant(ZoneOffset.UTC),
                priority.name(),
                payload
        );
    }

    public record OrderPayload(String orderId, long amountMinor, String currency) {
    }
}
