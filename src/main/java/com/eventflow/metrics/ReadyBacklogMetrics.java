package com.eventflow.metrics;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.eventflow.repository.OrderDeliveryRepository;
import com.eventflow.repository.OrderDeliveryRepository.DeadLetterBacklog;
import com.eventflow.repository.OrderDeliveryRepository.ReadyBacklog;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

@Component
public class ReadyBacklogMetrics {

    private static final Logger LOG = LoggerFactory.getLogger(ReadyBacklogMetrics.class);

    private final OrderDeliveryRepository repository;
    private volatile Snapshot latest;

    public ReadyBacklogMetrics(OrderDeliveryRepository repository, MeterRegistry registry) {
        this.repository = repository;

        for (String priority : List.of("HIGH", "NORMAL", "LOW")) {
            Gauge.builder("eventflow.inbox.ready.count", this,
                    metrics -> metrics.readyCount(priority))
                    .description("Eligible unpublished orders")
                    .tag("priority", priority)
                    .register(registry);

            Gauge.builder("eventflow.inbox.oldest.ready.age.seconds", this,
                    metrics -> metrics.oldestReadyAge(priority))
                    .description("Age of the oldest eligible unpublished order")
                    .tag("priority", priority)
                    .register(registry);
        }

        Gauge.builder("eventflow.orders.waiting.to.retry", this,
                        ReadyBacklogMetrics::ordersWaitingToRetry)
                .description("Orders waiting for their next retry to be published")
                .register(registry);

        Gauge.builder("eventflow.orders.dead.lettered", this,
                        ReadyBacklogMetrics::deadLetteredOrders)
                .description("Orders with status DEAD_LETTERED")
                .register(registry);

        Gauge.builder("eventflow.orders.dlq.unpublished", this,
                        ReadyBacklogMetrics::unpublishedDeadLetterOrders)
                .description("Dead-lettered orders waiting for DLQ publication")
                .register(registry);

        Gauge.builder("eventflow.inbox.ready.last.success.timestamp.seconds", this,
                ReadyBacklogMetrics::lastSuccessTimestamp)
                .description("Unix timestamp of the last successful inbox metrics refresh")
                .register(registry);
    }

    @Scheduled(fixedDelayString = "${eventflow.metrics.ready-backlog-refresh-ms:15000}")

    public void refresh() {
        try {
            Map<String, ReadyBacklog> byPriority = repository.readyBacklog().stream()
                    .collect(Collectors.toUnmodifiableMap(
                            ReadyBacklog::priority, row -> row));

            long waitingToRetry = repository.countOrdersWaitingToRetry();
            DeadLetterBacklog deadLetters = repository.deadLetterBacklog();
            latest = new Snapshot(byPriority, waitingToRetry, deadLetters,
                    Instant.now().getEpochSecond());
        } catch (DataAccessException exception) {
            LOG.warn("Unable to refresh ready backlog metrics", exception);
        }
    }

    private double readyCount(String priority) {
        Snapshot snapshot = latest;
        return snapshot == null ? Double.NaN : snapshot.byPriority().get(priority).count();
    }

    private double oldestReadyAge(String priority) {
        Snapshot snapshot = latest;
        return snapshot == null ? Double.NaN
                : snapshot.byPriority().get(priority).oldestReadyAgeSeconds();
    }

    private double ordersWaitingToRetry() {
        Snapshot snapshot = latest;
        return snapshot == null ? Double.NaN : snapshot.waitingToRetry();
    }

    private double deadLetteredOrders() {
        Snapshot snapshot = latest;
        return snapshot == null ? Double.NaN : snapshot.deadLetters().total();
    }

    private double unpublishedDeadLetterOrders() {
        Snapshot snapshot = latest;
        return snapshot == null ? Double.NaN : snapshot.deadLetters().unpublished();
    }

    private double lastSuccessTimestamp() {
        Snapshot snapshot = latest;
        return snapshot == null ? Double.NaN : snapshot.timestampSeconds();
    }

    private record Snapshot(
            Map<String, ReadyBacklog> byPriority,
            long waitingToRetry,
            DeadLetterBacklog deadLetters,
            long timestampSeconds) {
    }
}