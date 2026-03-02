package ru.utmn.ermakov.multithread2;

import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Multithread2Application {
    private static final List<Integer> TASK_COUNTS = List.of(2_000, 10_000);
    private static final int SAMPLE_THREAD_LOGS = 24;
    private static final int PLATFORM_BATCH_SIZE = 300;

    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Лабораторная: Virtual Threads vs Platform Threads ===");
        System.out.println("Java version: " + System.getProperty("java.version"));
        System.out.println();

        for (int taskCount : TASK_COUNTS) {
            System.out.println("--- Нагрузка: " + taskCount + " задач ---");

            RunMetrics virtualMetrics = runVirtualWithStructuredScope(taskCount);
            RunMetrics platformMetrics = runPlatformThreads(taskCount);

            printMetrics(virtualMetrics, platformMetrics);
            System.out.println();
        }

        StructuredFailureDemoResult failureResult = runStructuredFailureDemo(1_000, 321);
        printFailureDemo(failureResult);
    }

    private static RunMetrics runVirtualWithStructuredScope(int taskCount) throws InterruptedException {
        AtomicInteger completed = new AtomicInteger(0);
        AtomicInteger failed = new AtomicInteger(0);
        AtomicInteger sampleCounter = new AtomicInteger(0);

        forceGcQuietly();
        long memoryBefore = usedMemoryBytes();
        long started = System.nanoTime();

        try (var scope = new StructuredTaskScope.ShutdownOnFailure()) {
            for (int i = 0; i < taskCount; i++) {
                int taskId = i;
                scope.fork(() -> {
                    doIoLikeTask(taskId, "virtual", sampleCounter);
                    completed.incrementAndGet();
                    return true;
                });
            }

            scope.join();
            scope.throwIfFailed();
        } catch (ExecutionException e) {
            failed.incrementAndGet();
        }

        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        forceGcQuietly();
        long memoryAfter = usedMemoryBytes();

        return new RunMetrics(
            "virtual+StructuredTaskScope",
            taskCount,
            completed.get(),
            failed.get(),
            elapsedMs,
            Math.max(0L, memoryAfter - memoryBefore)
        );
    }

    private static RunMetrics runPlatformThreads(int taskCount) throws InterruptedException {
        AtomicInteger completed = new AtomicInteger(0);
        AtomicInteger failed = new AtomicInteger(0);
        AtomicInteger sampleCounter = new AtomicInteger(0);

        forceGcQuietly();
        long memoryBefore = usedMemoryBytes();
        long started = System.nanoTime();

        // Создаем platform threads через new Thread().start() батчами, чтобы избежать лимитов ОС.
        for (int offset = 0; offset < taskCount; offset += PLATFORM_BATCH_SIZE) {
            int end = Math.min(offset + PLATFORM_BATCH_SIZE, taskCount);
            List<Thread> batch = new ArrayList<>(end - offset);

            for (int taskId = offset; taskId < end; taskId++) {
                int id = taskId;
                Thread thread = new Thread(() -> {
                    try {
                        doIoLikeTask(id, "platform", sampleCounter);
                        completed.incrementAndGet();
                    } catch (Exception e) {
                        failed.incrementAndGet();
                    }
                }, "platform-task-" + id);
                batch.add(thread);
                thread.start();
            }

            for (Thread thread : batch) {
                thread.join();
            }
        }

        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        forceGcQuietly();
        long memoryAfter = usedMemoryBytes();

        return new RunMetrics(
            "platform-newThread",
            taskCount,
            completed.get(),
            failed.get(),
            elapsedMs,
            Math.max(0L, memoryAfter - memoryBefore)
        );
    }

    private static StructuredFailureDemoResult runStructuredFailureDemo(int taskCount, int failTaskId) throws InterruptedException {
        AtomicInteger startedTasks = new AtomicInteger(0);
        AtomicInteger completedTasks = new AtomicInteger(0);
        AtomicInteger interruptedTasks = new AtomicInteger(0);

        boolean failureCaught = false;
        String errorMessage = "-";

        try (var scope = new StructuredTaskScope.ShutdownOnFailure()) {
            for (int i = 0; i < taskCount; i++) {
                int id = i;
                scope.fork(() -> {
                    startedTasks.incrementAndGet();
                    try {
                        Thread.sleep(ThreadLocalRandom.current().nextInt(4, 20));
                        if (id == failTaskId) {
                            throw new IllegalStateException("Synthetic failure at task=" + id);
                        }
                        completedTasks.incrementAndGet();
                        return id;
                    } catch (InterruptedException e) {
                        interruptedTasks.incrementAndGet();
                        Thread.currentThread().interrupt();
                        throw e;
                    }
                });
            }

            scope.join();
            scope.throwIfFailed();
        } catch (ExecutionException e) {
            failureCaught = true;
            errorMessage = rootMessage(e);
        }

        return new StructuredFailureDemoResult(
            taskCount,
            startedTasks.get(),
            completedTasks.get(),
            interruptedTasks.get(),
            failureCaught,
            errorMessage
        );
    }

    private static void doIoLikeTask(int taskId, String mode, AtomicInteger sampleCounter) {
        try {
            // Имитируем неблокирующую I/O-операцию ожиданием.
            Thread.sleep(ThreadLocalRandom.current().nextInt(2, 7));
            Thread.yield();

            // Показываем имена потоков на примере части задач.
            if (sampleCounter.getAndIncrement() < SAMPLE_THREAD_LOGS) {
                System.out.printf("[%s][%s] task=%d%n", LocalTime.now().withNano(0), threadDisplayName(), taskId);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted task mode=" + mode + " id=" + taskId);
        }
    }

    private static String threadDisplayName() {
        Thread t = Thread.currentThread();
        String name = t.getName();
        if (name == null || name.isBlank()) {
            return (t.isVirtual() ? "virtual-" : "platform-") + t.threadId();
        }
        return name;
    }

    private static void printMetrics(RunMetrics virtualMetrics, RunMetrics platformMetrics) {
        System.out.println("Результаты:");
        printOne(virtualMetrics);
        printOne(platformMetrics);

        if (virtualMetrics.elapsedMs > 0 && platformMetrics.elapsedMs > 0) {
            if (virtualMetrics.elapsedMs < platformMetrics.elapsedMs) {
                System.out.printf("- virtual быстрее примерно в %.2f раза%n", (double) platformMetrics.elapsedMs / virtualMetrics.elapsedMs);
            } else {
                System.out.printf("- platform быстрее примерно в %.2f раза%n", (double) virtualMetrics.elapsedMs / platformMetrics.elapsedMs);
            }
        }
    }

    private static void printOne(RunMetrics metrics) {
        System.out.println("  [" + metrics.mode + "]");
        System.out.println("  tasks=" + metrics.taskCount
            + ", completed=" + metrics.completed
            + ", failed=" + metrics.failed
            + ", time=" + metrics.elapsedMs + " ms"
            + ", memoryDelta=" + (metrics.memoryDeltaBytes / 1024) + " KB");
    }

    private static void printFailureDemo(StructuredFailureDemoResult r) {
        System.out.println("--- StructuredTaskScope: обработка исключений и отмена ---");
        System.out.println("tasks=" + r.taskCount
            + ", started=" + r.started
            + ", completed=" + r.completed
            + ", interrupted=" + r.interrupted);
        System.out.println("failureCaught=" + r.failureCaught + ", error=" + r.errorMessage);
    }

    private static String rootMessage(Throwable throwable) {
        Throwable t = throwable;
        while (t.getCause() != null) {
            t = t.getCause();
        }
        return t.getMessage() == null ? t.getClass().getSimpleName() : t.getMessage();
    }

    private static long usedMemoryBytes() {
        Runtime rt = Runtime.getRuntime();
        return rt.totalMemory() - rt.freeMemory();
    }

    private static void forceGcQuietly() {
        System.gc();
        try {
            Thread.sleep(40);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private record RunMetrics(String mode, int taskCount, int completed, int failed, long elapsedMs, long memoryDeltaBytes) {
    }

    private record StructuredFailureDemoResult(
        int taskCount,
        int started,
        int completed,
        int interrupted,
        boolean failureCaught,
        String errorMessage
    ) {
    }
}
