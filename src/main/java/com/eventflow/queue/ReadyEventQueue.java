package com.eventflow.queue;

import java.util.concurrent.ArrayBlockingQueue;

public final class ReadyEventQueue {

    private final ArrayBlockingQueue<String> eventIds;

    public ReadyEventQueue(int capacity) {
        eventIds = new ArrayBlockingQueue<>(capacity);
    }

    public boolean offer(String eventId) {
        return eventIds.offer(eventId);
    }

    public String take() throws InterruptedException {
        return eventIds.take();
    }
}