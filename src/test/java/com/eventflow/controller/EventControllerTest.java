package com.eventflow.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(properties = "eventflow.messaging.enabled=false")
@AutoConfigureMockMvc
@Transactional
class EventControllerTest {

    @Autowired
    private MockMvc mvc;

    @Autowired
    private JdbcTemplate jdbc;

    // Equivalent retries return the stored status, while changed content returns 409.
    @Test
    void admitsAnEventAndReportsItsStoredStatusAcrossRetries() throws Exception {
        String eventId = "http-test-" + UUID.randomUUID();
        String original = """
                {
                    "eventId": "%s",
                    "eventType": "ORDER_CREATED",
                    "userId": "user-42",
                    "timestamp": "2026-12-13T10:30:00Z",
                    "payload": {"orderId": "order-501", "amountMinor": 250000, "currency": "INR"}
                }
                """.formatted(eventId);
        String retry = """
                {
                    "payload": {"currency": "INR", "amountMinor": 250000, "orderId": "order-501"},
                    "priority": "NORMAL",
                    "timestamp": "2026-12-13T16:00:00+05:30",
                    "userId": "user-42",
                    "eventType": "ORDER_CREATED",
                    "eventId": "%s"
                }
                """.formatted(eventId);

        mvc.perform(get("/api/events/{eventId}", eventId))
                .andExpect(status().isNotFound());

        mvc.perform(post("/api/events").contentType(MediaType.APPLICATION_JSON).content(original))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.eventId").value(eventId))
                .andExpect(jsonPath("$.status").value("PENDING"));

        mvc.perform(get("/api/events/{eventId}", eventId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.eventId").value(eventId))
                .andExpect(jsonPath("$.status").value("PENDING"));

        mvc.perform(post("/api/events").contentType(MediaType.APPLICATION_JSON).content(retry))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PENDING"));

        mvc.perform(post("/api/events").contentType(MediaType.APPLICATION_JSON)
                        .content(original.replace("250000", "350000")))
                .andExpect(status().isConflict());

        Long rows = jdbc.queryForObject(
                "SELECT COUNT(*) FROM event_inbox WHERE event_id = ?", Long.class, eventId);
        assertEquals(1L, rows);

        jdbc.update("UPDATE event_inbox SET status = 'PROCESSING' WHERE event_id = ?", eventId);
        mvc.perform(get("/api/events/{eventId}", eventId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSING"));
    }

    // The API returns 400 for a fractional amount in minor units.
    @Test
    void rejectsAFractionalOrderAmount() throws Exception {
        mvc.perform(post("/api/events").contentType(MediaType.APPLICATION_JSON).content("""
                {
                    "eventId": "invalid-amount",
                    "eventType": "ORDER_CREATED",
                    "userId": "user-42",
                    "timestamp": "2026-12-13T10:30:00Z",
                    "payload": {"orderId": "order-501", "amountMinor": 12.5, "currency": "INR"}
                }
                """))
                .andExpect(status().isBadRequest());
    }
}
