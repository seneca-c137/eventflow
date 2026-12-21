package com.eventflow.queue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.junit.jupiter.api.Test;
import java.util.concurrent.CompletableFuture;
import com.eventflow.dto.SubmitEventRequest.Priority;
import com.eventflow.executor.EventWorkers;

class PriorityEventWorkersTest {

    // Higher priorities run first, with ties processed in arrival order.
    @Test
    void oneWorkerProcessesWaitingEventsInPriorityOrder()
            throws InterruptedException {
        var queue = new PriorityEventQueue(4);
        assertTrue(queue.offer("low", Priority.LOW));
        assertTrue(queue.offer("high-first", Priority.HIGH));
        assertTrue(queue.offer("normal"));
        assertTrue(queue.offer("high-second", Priority.HIGH));

        var processed = new ConcurrentLinkedQueue<String>();
        var completed = new CountDownLatch(4);

        try (var workers = new EventWorkers(1, queue, id -> {
            processed.add(id);
            completed.countDown();
        })) {
            assertTrue(completed.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for the worker");
        }

        assertEquals(List.of("high-first", "high-second", "normal", "low"),
                List.copyOf(processed));
    }

    // Two workers sharing a queue process each event exactly once.
    @Test
    void twoWorkersProcessEveryQueuedIdOnce()
            throws InterruptedException {
        var queue = new PriorityEventQueue(4);
        assertTrue(queue.offer("A", Priority.LOW));
        assertTrue(queue.offer("B", Priority.HIGH));
        assertTrue(queue.offer("C", Priority.NORMAL));
        assertTrue(queue.offer("D", Priority.HIGH));

        var processed = new ConcurrentLinkedQueue<String>();
        var completed = new CountDownLatch(4);

        try (var workers = new EventWorkers(2, queue, id -> {
            processed.add(id);
            completed.countDown();
        })) {
            assertTrue(completed.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for the workers");
        }

        assertEquals(List.of("A", "B", "C", "D"),
                processed.stream().sorted().toList());
    }

    // A virtual-thread factory runs the processor on a virtual thread.
    @Test
    void procesessEventOnVirtualThread() throws Exception {
        var queue = new PriorityEventQueue(1);
        assertTrue(queue.offer("order-1"));

        var workerIsVirtual = new CompletableFuture<Boolean>();

        try (var workers = new EventWorkers(1, queue, evntId -> {
            workerIsVirtual.complete(Thread.currentThread().isVirtual());
        }, Thread.ofVirtual().factory())) {
            assertTrue(workerIsVirtual.get(5, TimeUnit.SECONDS),
                    "Excepted the event processor to run on virtual thread");
        }
    }

    // The default constructor runs the processor on a platform thread.
    @Test
    void usesPlatformThreadByDefault() throws Exception {
        var queue = new PriorityEventQueue(1);
        assertTrue(queue.offer("order-1"));

        var workerIsVirtual = new CompletableFuture<Boolean>();

        try (var workers = new EventWorkers(1, queue, eventId -> {
            workerIsVirtual.complete(Thread.currentThread().isVirtual());
        })) {
            assertFalse(workerIsVirtual.get(5, TimeUnit.SECONDS),
                    "Expected the default worker to use a platform thread");
        }
    }

    @Test
    void twoVirtualWorkersLeaveThirdEventQueuedWhileBusy() throws InterruptedException {
        var queue = new PriorityEventQueue(3);
        assertTrue(queue.offer("A"));
        assertTrue(queue.offer("B"));
        assertTrue(queue.offer("C"));

        var bothWorkersStarted = new CountDownLatch(2);
        var releaseWorkers = new CountDownLatch(1);
        var allCompleted = new CountDownLatch(3);

        try (var workers = new EventWorkers(2, queue, eventId -> {
            bothWorkersStarted.countDown();
            try {
                releaseWorkers.await();
                allCompleted.countDown();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, Thread.ofVirtual().factory())) {
            try {
                assertTrue(bothWorkersStarted.await(5, TimeUnit.SECONDS),
                        "Expected both workers to start");
                assertEquals(1, queue.size());
            } finally {
                releaseWorkers.countDown();
            }

            assertTrue(allCompleted.await(5, TimeUnit.SECONDS),
                    "Expected all three events to complete");
        }
    }

}
