import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.locks.LockSupport;

import com.eventflow.executor.EventWorkers;
import com.eventflow.queue.ReadyEventQueue;

public class QueueBenchmark {
    private static final int COUNT = 1_000_000;
    private static final int CAPACITY = 1000;

    public static void main(String[] args) throws InterruptedException {
        System.out.println("trial,workers,completed,missing,duplicates,full_offers,completed_per_sec,p50_us,p95_us,p99_us,cpu_ms,heap_end_mib");
        for (int workers : new int[]{1, 4, 4, 1}) {
            trial(0, workers);
        }
        for (int round = 1; round <= 5; round++) {
            for (int workers : round % 2 == 1 ? new int[]{1, 4} : new int[]{4, 1}) {
                trial(round, workers);
            }
        }
    }

    private static void trial(int round, int workers) throws InterruptedException {
        var queue = new ReadyEventQueue(CAPACITY);
        var done = new CountDownLatch(COUNT);
        var seen = new AtomicIntegerArray(COUNT);
        var times = new long[COUNT];
        var ids = new String[COUNT];
        var random = new Random(42);
        for (int i = 0; i < COUNT; i++) {
            ids[i] = i + "-" + random.nextInt();
        }
        var os = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        long cpuStart = os.getProcessCpuTime();
        long start = System.nanoTime();
        int full = 0;
        try (var pool = new EventWorkers(workers, queue, id -> {
            int index = Integer.parseInt(id, 0, id.indexOf('-'), 10);
            if (seen.incrementAndGet(index) == 1) {
                times[index] = System.nanoTime() - times[index];
                done.countDown();
            }
        })) {
            for (int i = 0; i < COUNT; i++) {
                times[i] = System.nanoTime();
                while (!queue.offer(ids[i])) {
                    full++;
                    LockSupport.parkNanos(1000);
                    if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(30)) {
                        throw new IllegalStateException("Queue stalled at " + i);
                    }
                }
            }
            if (!done.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Missing IDs: " + done.getCount());
            }
        }
        long elapsed = System.nanoTime() - start;
        long cpu = os.getProcessCpuTime() - cpuStart;
        long heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
        int duplicates = 0;
        for (int i = 0; i < COUNT; i++) {
            duplicates += seen.get(i) - 1;
        }
        if (round > 0) {
            Arrays.sort(times);
            System.out.printf(java.util.Locale.ROOT, "%d,%d,%d,%d,%d,%d,%.0f,%.2f,%.2f,%.2f,%.1f,%.1f%n",
                    round, workers, COUNT - done.getCount(), done.getCount(), duplicates, full,
                    COUNT * 1e9 / elapsed, times[COUNT / 2 - 1] / 1e3,
                    times[COUNT * 95 / 100 - 1] / 1e3, times[COUNT * 99 / 100 - 1] / 1e3,
                    cpu / 1e6, heap / 1048576.0);
        }
    }
}
