import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.eventflow.executor.EventWorkers;
import com.eventflow.queue.ReadyEventQueue;
import com.eventflow.queue.ReadyEventQueue.Implementation;

public class WorkerSmokeTest {

    private static int passed;
    private static String location;

    public static void main(String[] args) throws InterruptedException {
        for (Implementation implementation : Implementation.values()) {
            System.out.printf("%n=== %s FIFO ===%n", implementation);
            checkQueueAndWorkers(implementation);
        }
        System.out.printf("%n  Worker checks    %d passed%n", passed);
    }

    private static void checkQueueAndWorkers(Implementation implementation) throws InterruptedException {
        section("FIFO queue", "Capacity 2. Taking A frees one slot for C.", "ReadyEventQueue.offer() and take()");
        var queue = new ReadyEventQueue(2, implementation);
        check("offer A", true, queue.offer("A"));
        check("offer B", true, queue.offer("B"));
        check("offer C while full", false, queue.offer("C"));
        check("take oldest ID", "A", queue.take());
        check("retry C after freeing a slot", true, queue.offer("C"));
        check("next ID", "B", queue.take());
        check("last ID", "C", queue.take());

        section("One worker", "Capacity 3. Processing should follow submission order.", "EventWorkers.runWorker()");
        var singleThreads = ConcurrentHashMap.<Thread>newKeySet();
        var ordered = new CopyOnWriteArrayList<String>();
        var finished = new CountDownLatch(3);
        var singleQueue = new ReadyEventQueue(3, implementation);
        try (var workers = new EventWorkers(1, singleQueue, id -> {
            ordered.add(id);
            singleThreads.add(Thread.currentThread());
            finished.countDown();
        })) {
            for (String id : List.of("A", "B", "C")) {
                check("enqueue " + id, true, singleQueue.offer(id));
            }
            await(finished, "one worker to finish all three IDs");
            check("distinct workers", 1, singleThreads.size());
            check("processing order", List.of("A", "B", "C"), ordered);
        }

        section("Two workers", "Both must start before either can finish.", "EventWorkers constructor and runWorker()");
        var parallelQueue = new ReadyEventQueue(2, implementation);
        var started = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        var completed = new CountDownLatch(2);
        var assignments = new ConcurrentHashMap<String, String>();
        var threads = ConcurrentHashMap.<Thread>newKeySet();
        var processed = ConcurrentHashMap.<String>newKeySet();
        try (var workers = new EventWorkers(2, parallelQueue, id -> {
            threads.add(Thread.currentThread());
            assignments.put(id, Thread.currentThread().getName());
            started.countDown();
            try {
                release.await();
                processed.add(id);
                completed.countDown();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        })) {
            try {
                check("enqueue A", true, parallelQueue.offer("A"));
                check("enqueue B", true, parallelQueue.offer("B"));
                await(started, "two simultaneous callbacks");
                check("workers active together", 2, threads.size());
            } finally {
                release.countDown();
            }
            await(completed, "both callbacks to finish");
            check("processed IDs (sorted)", List.of("A", "B"), processed.stream().sorted().toList());
        }
        System.out.printf("  Assignments    A -> %s    B -> %s%n", assignments.get("A"), assignments.get("B"));

        section("Shutdown", "Each worker has 2 seconds to exit after close().", "EventWorkers.close()");
        checkStopped(singleThreads);
        checkStopped(threads);
    }

    private static void checkStopped(java.util.Set<Thread> threads) throws InterruptedException {
        int stopped = 0;
        for (Thread thread : threads) {
            thread.join(2000);
            if (!thread.isAlive()) {
                stopped++;
            } else {
                System.err.printf("  Still running    %s (%s)%n", thread.getName(), thread.getState());
            }
        }
        check("threads stopped (pool of " + threads.size() + ")", threads.size(), stopped);
    }

    private static void section(String title, String explanation, String source) {
        location = source;
        System.out.printf("%n%s%n  %s%n", title, explanation);
        System.out.printf("  %-6s %-31s %-14s %s%n", "RESULT", "CHECK", "EXPECTED", "ACTUAL");
    }

    private static void await(CountDownLatch latch, String description) throws InterruptedException {
        if (!latch.await(5, TimeUnit.SECONDS)) {
            throw new AssertionError("Timed out waiting for " + description
                    + ". Remaining callbacks: " + latch.getCount() + ". Check EventWorkers.runWorker().");
        }
    }

    private static void check(String operation, Object expected, Object actual) {
        boolean matches = expected.equals(actual);
        System.out.printf("  %-6s %-31s %-14s %s%n", matches ? "PASS" : "FAIL", operation, expected, actual);
        if (!matches) {
            throw new AssertionError(operation + " failed. Inspect " + location);
        }
        passed++;
    }
}
