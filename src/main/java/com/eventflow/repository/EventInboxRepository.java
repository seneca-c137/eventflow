package com.eventflow.repository;

import java.util.Optional;

import com.eventflow.dto.InboxEvent;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import org.hibernate.Session;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class EventInboxRepository {

    @PersistenceContext
    private EntityManager entityManager;

    public Optional<String> findStatus(String eventId) {
        String status = entityManager.createQuery("""
                select entry.status
                from EventInboxEntry entry
                where entry.eventId = :eventId
                """, String.class)
                .setParameter("eventId", eventId)
                .getSingleResultOrNull();
        return Optional.ofNullable(status);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Admission admit(InboxEvent event) {
        int inserted = entityManager.unwrap(Session.class)
                .createMutationQuery("""
                        insert into EventInboxEntry (
                            eventId, eventType, userId, eventTime,
                            availableAt, priority, payload, requestFingerprint
                        ) values (
                            :eventId, :eventType, :userId, :eventTime,
                            :availableAt, :priority, :payload, :fingerprint
                        )
                        on conflict (eventId) do nothing
                        """)
                .setParameter("eventId", event.eventId())
                .setParameter("eventType", event.eventType())
                .setParameter("userId", event.userId())
                .setParameter("eventTime", event.eventTime())
                .setParameter("availableAt", event.availableAt())
                .setParameter("priority", event.priority())
                .setParameter("payload", event.payloadJson())
                .setParameter("fingerprint", event.requestFingerprint())
                .executeUpdate();

        if (inserted == 1) {
            return Admission.ACCEPTED;
        }

        String storedFingerprint = entityManager.createQuery("""
                select entry.requestFingerprint
                from EventInboxEntry entry
                where entry.eventId = :eventId
                """, String.class)
                .setParameter("eventId", event.eventId())
                .getSingleResult();

        if (event.requestFingerprint().equals(storedFingerprint)) {
            return Admission.DUPLICATE;
        }

        return Admission.CONFLICT;
    }

    public enum Admission {
        ACCEPTED,
        DUPLICATE,
        CONFLICT
    }
}
