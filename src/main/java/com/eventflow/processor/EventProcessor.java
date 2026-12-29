package com.eventflow.processor;

import java.sql.Savepoint;
import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

import com.eventflow.repository.OrderDeliveryRepository;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Service
public class EventProcessor {

    private final OrderDeliveryRepository orders;
    private final JdbcTemplate jdbc;
    private final Timer orderEndToEndTimer;
    private final int maxAttempts;

    public EventProcessor(OrderDeliveryRepository orders, JdbcTemplate jdbc, MeterRegistry registry,
            @Value("${eventflow.recovery.max-attempts:3}") int maxAttempts) {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("max-attempts must be positive");
        }
        this.orders = orders;
        this.jdbc = jdbc;
        this.orderEndToEndTimer = registry.timer("eventflow.order.e2e");
        this.maxAttempts = maxAttempts;
    }

    @Transactional
    public void process(String eventId) {
        Integer attempt = orders.claim(eventId);
        if (attempt == null) {
            return;
        }
        // Keep the claim lock while rolling back any partial outcome and recording recovery.
        Duration elapsed = jdbc.execute((ConnectionCallback<Duration>) connection -> {
            Savepoint beforeOutcome = connection.setSavepoint();
            Duration completedIn = null;
            try {
                completedIn = orders.complete(eventId);
            } catch (RuntimeException failure) {
                connection.rollback(beforeOutcome);
                String reason = failure.getClass().getSimpleName();
                if (failure instanceof DataIntegrityViolationException || attempt >= maxAttempts) {
                    orders.deadLetter(eventId, reason);
                } else {
                    long baseMillis = Math.min(60_000L, 5_000L << Math.min(attempt - 1, 4));
                    long jitter = ThreadLocalRandom.current().nextLong(baseMillis / 5 + 1);
                    orders.scheduleRetry(eventId, reason, Math.min(60_000L, baseMillis + jitter));
                }
            }
            connection.releaseSavepoint(beforeOutcome);
            return completedIn;
        });
        if (elapsed != null) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    orderEndToEndTimer.record(elapsed);
                }
            });
        }
    }
}
