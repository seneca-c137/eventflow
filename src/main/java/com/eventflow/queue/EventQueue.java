package com.eventflow.queue;

public interface EventQueue {

    boolean offer(String eventId);

    String take() throws InterruptedException;

    int size();
}