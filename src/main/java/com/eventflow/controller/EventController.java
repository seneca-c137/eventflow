package com.eventflow.controller;

import com.eventflow.dto.EventStatusResponse;
import com.eventflow.dto.SubmitEventRequest;
import com.eventflow.ingestion.EventAdmissionService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/events")
public class EventController {

    private final EventAdmissionService admissionService;

    public EventController(EventAdmissionService admissionService) {
        this.admissionService = admissionService;
    }

    @GetMapping("/{eventId}")
    public ResponseEntity<EventStatusResponse> status(@PathVariable("eventId") String eventId) {
        return ResponseEntity.of(admissionService.findStatus(eventId)
                .map(status -> new EventStatusResponse(eventId, status)));
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> submit(@Valid @RequestBody SubmitEventRequest request) {
        var submission = admissionService.admit(request);

        return switch (submission.admission()) {
            case ACCEPTED -> ResponseEntity.accepted()
                    .body(new EventStatusResponse(request.eventId(), submission.status()));
            case DUPLICATE -> ResponseEntity.ok(new EventStatusResponse(request.eventId(), submission.status()));
            case CONFLICT -> ResponseEntity.status(HttpStatus.CONFLICT).body(ProblemDetail.forStatusAndDetail(
                    HttpStatus.CONFLICT, "This event ID already belongs to a different request."));
        };
    }
}
