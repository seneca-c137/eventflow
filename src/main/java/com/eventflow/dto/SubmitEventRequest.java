package com.eventflow.dto;

import java.math.BigDecimal;
import java.time.OffsetDateTime;

import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.PositiveOrZero;

public record SubmitEventRequest(
        @NotBlank String eventId,
        @NotNull EventType eventType,
        @NotBlank String userId,
        @NotNull OffsetDateTime timestamp,
        Priority priority,
        OffsetDateTime availableAt,
        @NotNull @Valid OrderPayload payload
) {

    public enum EventType {
        ORDER_CREATED
    }

    public enum Priority {
        LOW,
        NORMAL,
        HIGH
    }

    public record OrderPayload(
            @NotBlank String orderId,
            @NotNull @PositiveOrZero @Digits(integer = 19, fraction = 0)
            @DecimalMax("9223372036854775807") BigDecimal amountMinor,
            @NotNull @Pattern(regexp = "[A-Z]{3}") String currency
    ) {
    }
}
