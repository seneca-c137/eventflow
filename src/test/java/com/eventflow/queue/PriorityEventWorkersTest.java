package com.eventflow.queue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import com.eventflow.dto.SubmitEventRequest.Priority;
import com.eventflow.executor.EventWorkers;

class PriorityEventWorkersTest {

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
}
