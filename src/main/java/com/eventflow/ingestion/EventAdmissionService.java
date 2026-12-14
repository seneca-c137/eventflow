package com.eventflow.ingestion;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Optional;

import com.eventflow.dto.InboxEvent;
import com.eventflow.dto.SubmitEventRequest;
import com.eventflow.repository.EventInboxRepository;
import com.eventflow.repository.EventInboxRepository.Admission;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectWriter;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@Service
public class EventAdmissionService {

    private final EventInboxRepository repository;
    private final JsonMapper jsonMapper;
    private final ObjectWriter writer;

    public EventAdmissionService(EventInboxRepository repository, JsonMapper jsonMapper) {
        this.repository = repository;
        this.jsonMapper = jsonMapper;
        this.writer = jsonMapper.writer().without(SerializationFeature.INDENT_OUTPUT);
    }

    @Transactional(readOnly = true)
    public Optional<String> findStatus(String eventId) {
        return repository.findStatus(eventId);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Submission admit(SubmitEventRequest request) {
        var event = EventRequest.fromValidated(request);
        var payload = jsonMapper.createObjectNode()
                .put("orderId", event.payload().orderId())
                .put("amountMinor", event.payload().amountMinor())
                .put("currency", event.payload().currency());
        var inboxEvent = new InboxEvent(
                event.eventId(), event.eventType(), event.userId(), event.eventTime(),
                event.availableAt(), event.priority(), writer.writeValueAsString(payload),
                fingerprint(event, payload)
        );

        Admission admission = repository.admit(inboxEvent);
        if (admission == Admission.CONFLICT) {
            return new Submission(admission, null);
        }

        String status = repository.findStatus(event.eventId())
                .orElseThrow(() -> new IllegalStateException("Admitted event is missing: " + event.eventId()));
        return new Submission(admission, status);
    }

    private String fingerprint(EventRequest event, ObjectNode payload) {
        var content = jsonMapper.createArrayNode()
                .add(event.eventId())
                .add(event.eventType())
                .add(event.userId())
                .add(event.eventTime().toString())
                .add(event.availableAt() == null ? null : event.availableAt().toString())
                .add(event.priority())
                .add(payload);

        try {
            var digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(writer.writeValueAsBytes(content)));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    public record Submission(Admission admission, String status) {
    }
}
