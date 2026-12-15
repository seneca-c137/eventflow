
package com.eventflow.queue;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import com.eventflow.dto.SubmitEventRequest.Priority;

@Timeout(5)
class PriorityEventQueueTest {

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

    @Test
    void shouldRejectWhenQueueIsFull() {

        var queue = new PriorityEventQueue(2);

        assertTrue(queue.offer("ORD-101", Priority.NORMAL));
        assertTrue(queue.offer("ORD-102", Priority.LOW));

        assertFalse(queue.offer("ORD-103", Priority.HIGH));

        assertEquals(2, queue.size());
    }

    @Test
    void shouldAcceptAfterRemovingEvent()
            throws InterruptedException {

        var queue = new PriorityEventQueue(1);

        queue.offer("ORD-101", Priority.NORMAL);

        assertEquals("ORD-101", queue.take());

        assertTrue(queue.offer("ORD-102", Priority.HIGH));
        assertEquals(1, queue.size());
    }

    @Test
    void shouldInitiallyBeEmpty() {

        var queue = new PriorityEventQueue(10);

        assertEquals(0, queue.size());
    }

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

    @Test
    void shouldRejectNullEventId() {

        var queue = new PriorityEventQueue(10);

        assertThrows(
                NullPointerException.class,
                () -> queue.offer(null, Priority.HIGH)
        );
    }

    @Test
    void shouldRejectNullPriority() {

        var queue = new PriorityEventQueue(10);

        assertThrows(
                NullPointerException.class,
                () -> queue.offer("ORD-101", null)
        );
    }
}
