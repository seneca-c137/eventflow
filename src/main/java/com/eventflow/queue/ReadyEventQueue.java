package com.eventflow.queue;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public final class ReadyEventQueue implements EventQueue {

    private final BlockingQueue<String> eventIds;

    public ReadyEventQueue(int capacity) {
        this(capacity, Implementation.ARRAY);
    }

    public ReadyEventQueue(
            int capacity,
            Implementation implementation
    ) {
        eventIds = switch (implementation) {
            case ARRAY -> new ArrayBlockingQueue<>(capacity);
            case LINKED -> new LinkedBlockingQueue<>(capacity);
        };
    }

    @Override
    public boolean offer(String eventId) {
        return eventIds.offer(eventId);
    }

    @Override
    public String take() throws InterruptedException {
        return eventIds.take();
    }

    @Override
    public int size() {
        return eventIds.size();
    }

    public enum Implementation {
        ARRAY,
        LINKED
    }
}
