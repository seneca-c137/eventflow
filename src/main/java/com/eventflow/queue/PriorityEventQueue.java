
package com.eventflow.queue;

import java.util.Comparator;
import java.util.Objects;
import java.util.PriorityQueue;
import com.eventflow.dto.SubmitEventRequest.Priority;

public final class PriorityEventQueue implements EventQueue {

    private final int capacity;
    private long sequence = 0;

    private record QueueEntry(
            String eventId,
            Priority priority,
            long sequence) {
    }

    private final PriorityQueue<QueueEntry> queue = new PriorityQueue<>(
            Comparator.comparing(QueueEntry::priority)
                    .reversed()
                    .thenComparingLong(QueueEntry::sequence));

    public PriorityEventQueue(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException(
                    "Capacity must be greater than zero");
        }

        this.capacity = capacity;
    }

    public synchronized boolean offer(
            String eventId,
            Priority priority) {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(priority, "priority");

        if (queue.size() >= capacity) {
            return false;
        }

        queue.offer(new QueueEntry(
                eventId,
                priority,
                sequence++));

        notifyAll();

        return true;
    }

    public synchronized String take()
            throws InterruptedException {

        while (queue.isEmpty()) {
            wait();
        }

        return queue.remove().eventId();
    }

    public synchronized int size() {
        return queue.size();
    }

    @Override
    public boolean offer(String eventId) {
        return offer(eventId, Priority.NORMAL);
    }

}
