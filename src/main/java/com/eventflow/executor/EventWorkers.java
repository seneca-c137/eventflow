package com.eventflow.executor;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;
import java.util.concurrent.ThreadFactory;
import com.eventflow.queue.EventQueue;

public final class EventWorkers implements AutoCloseable {

    private static final System.Logger LOGGER = System.getLogger(EventWorkers.class.getName());

    private final ExecutorService executor;

    public EventWorkers(int workerCount, EventQueue queue, Consumer<String> processor) {
        this(workerCount, queue, processor,
                Thread.ofPlatform().name("event-worker-", 1).factory());
    }

    public EventWorkers(int workerCount, EventQueue queue, Consumer<String> processor, ThreadFactory threadFactory) {
        Objects.requireNonNull(queue, "queue");
        Objects.requireNonNull(processor, "processor");
        Objects.requireNonNull(threadFactory, "threadFactory");

        executor = Executors.newFixedThreadPool(workerCount, threadFactory);

        for (int worker = 0; worker < workerCount; worker++) {
            executor.execute(() -> runWorker(queue, processor));
        }
    }

    private static void runWorker(EventQueue queue, Consumer<String> processor) {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                String eventId = queue.take();
                try {
                    processor.accept(eventId);
                } catch (RuntimeException exception) {
                    LOGGER.log(System.Logger.Level.ERROR, "Could not process event " + eventId, exception);
                }
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}