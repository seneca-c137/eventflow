package com.eventflow.executor;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

import com.eventflow.queue.ReadyEventQueue;

public final class EventWorkers implements AutoCloseable {

    private static final System.Logger LOGGER = System.getLogger(EventWorkers.class.getName());

    private final ExecutorService executor;

    public EventWorkers(int workerCount, ReadyEventQueue queue, Consumer<String> processor) {
        Objects.requireNonNull(queue, "queue");
        Objects.requireNonNull(processor, "processor");

        executor = Executors.newFixedThreadPool(
                workerCount, Thread.ofPlatform().name("event-worker-", 1).factory());

        for (int worker = 0; worker < workerCount; worker++) {
            executor.execute(() -> runWorker(queue, processor));
        }
    }

    private static void runWorker(ReadyEventQueue queue, Consumer<String> processor) {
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