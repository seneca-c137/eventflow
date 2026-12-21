
package com.eventflow.queue;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import com.eventflow.dto.SubmitEventRequest.Priority;

@Timeout(5)
class PriorityEventQueueTest {

    // The queue serves HIGH, NORMAL, then LOW.
    @Test
    void shouldProcessHigherPriorityFirst()
            throws InterruptedException {

        var queue = new PriorityEventQueue(10);

        queue.offer("ORD-101", Priority.LOW);
        queue.offer("ORD-102", Priority.NORMAL);
        queue.offer("ORD-103", Priority.HIGH);

        assertEquals("ORD-103", queue.take());
        assertEquals("ORD-102", queue.take());
        assertEquals("ORD-101", queue.take());
    }

    // Events with equal priority leave in arrival order.
    @Test
    void shouldMaintainFifoForSamePriority()
            throws InterruptedException {

        var queue = new PriorityEventQueue(10);

        queue.offer("ORD-101", Priority.HIGH);
        queue.offer("ORD-102", Priority.HIGH);
        queue.offer("ORD-103", Priority.HIGH);

        assertEquals("ORD-101", queue.take());
        assertEquals("ORD-102", queue.take());
        assertEquals("ORD-103", queue.take());
    }

    // A full queue rejects even a high-priority event.
    @Test
    void shouldRejectWhenQueueIsFull() {

        var queue = new PriorityEventQueue(2);

        assertTrue(queue.offer("ORD-101", Priority.NORMAL));
        assertTrue(queue.offer("ORD-102", Priority.LOW));

        assertFalse(queue.offer("ORD-103", Priority.HIGH));

        assertEquals(2, queue.size());
    }

    // Taking an event frees a slot for the next offer.
    @Test
    void shouldAcceptAfterRemovingEvent()
            throws InterruptedException {

        var queue = new PriorityEventQueue(1);

        queue.offer("ORD-101", Priority.NORMAL);

        assertEquals("ORD-101", queue.take());

        assertTrue(queue.offer("ORD-102", Priority.HIGH));
        assertEquals(1, queue.size());
    }

    // A new queue contains zero events.
    @Test
    void shouldInitiallyBeEmpty() {

        var queue = new PriorityEventQueue(10);

        assertEquals(0, queue.size());
    }

    // Queue capacity must be positive.
    @Test
    void shouldRejectInvalidCapacity() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new PriorityEventQueue(0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new PriorityEventQueue(-1)
        );
    }

    // Every queued event needs an ID.
    @Test
    void shouldRejectNullEventId() {

        var queue = new PriorityEventQueue(10);

        assertThrows(
                NullPointerException.class,
                () -> queue.offer(null, Priority.HIGH)
        );
    }

    // An explicit priority must have a value.
    @Test
    void shouldRejectNullPriority() {

        var queue = new PriorityEventQueue(10);

        assertThrows(
                NullPointerException.class,
                () -> queue.offer("ORD-101", null)
        );
    }
}
