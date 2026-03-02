package ru.utmn.ermakov.multithread2;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

public class Multithread2Application {
    private static final Object lock = new Object();

    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Демонстрация состояний потоков ===\n");
        CountDownLatch thread2EnteredMonitor = new CountDownLatch(1);

        // Поток 1 демонстрирует TIMED_WAITING через sleep().
        Thread thread1 = new Thread(() -> {
            try {
                runCpuWork(350);
                Thread.sleep(1200);
                runCpuWork(250);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "Thread-1");

        // Поток 2 демонстрирует WAITING через wait().
        Thread thread2 = new Thread(() -> {
            synchronized (lock) {
                try {
                    thread2EnteredMonitor.countDown();
                    lock.wait();
                    runCpuWork(300);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }, "Thread-2");

        // Поток 3 демонстрирует BLOCKED, пока другой поток держит тот же монитор lock.
        Thread thread3 = new Thread(() -> {
            synchronized (lock) {
                runCpuWork(300);
            }
        }, "Thread-3");

        Thread[] workers = {thread1, thread2, thread3};
        Map<String, Thread.State> lastStates = new LinkedHashMap<>();
        AtomicBoolean observerEnabled = new AtomicBoolean(true);

        // Наблюдатель печатает состояние только при изменении.
        Thread observer = new Thread(() -> observeStateChanges(workers, lastStates, observerEnabled), "State-Observer");
        observer.start();

        // NEW фиксируется до старта.
        printChangedState(thread1, lastStates);
        printChangedState(thread2, lastStates);
        printChangedState(thread3, lastStates);

        thread1.start();
        thread2.start();
        thread2EnteredMonitor.await();
        waitForState(thread2, Thread.State.WAITING, 2500);
        System.out.printf("%s -> %s (подтверждено в main)%n", thread2.getName(), Thread.State.WAITING);

        // Держим lock в main, чтобы Thread-3 вошел в BLOCKED.
        synchronized (lock) {
            thread3.start();
            waitForState(thread3, Thread.State.BLOCKED, 2500);
            System.out.printf("%s -> %s (подтверждено в main)%n", thread3.getName(), Thread.State.BLOCKED);
        }

        // Освобождаем Thread-2 из WAITING.
        synchronized (lock) {
            lock.notify();
        }

        // Ждем завершение всех рабочих потоков.
        thread1.join();
        thread2.join();
        thread3.join();

        // Финально фиксируем TERMINATED.
        printChangedState(thread1, lastStates);
        printChangedState(thread2, lastStates);
        printChangedState(thread3, lastStates);

        observerEnabled.set(false);
        observer.join();
        System.out.println("\n=== Демонстрация завершена ===");
    }

    private static void observeStateChanges(Thread[] threads, Map<String, Thread.State> lastStates, AtomicBoolean enabled) {
        while (enabled.get()) {
            for (Thread thread : threads) {
                printChangedState(thread, lastStates);
            }
            sleepQuietly(60);
        }
    }

    private static synchronized void printChangedState(Thread thread, Map<String, Thread.State> lastStates) {
        Thread.State current = thread.getState();
        Thread.State previous = lastStates.get(thread.getName());
        if (previous != current) {
            System.out.printf("%s -> %s%n", thread.getName(), current);
            lastStates.put(thread.getName(), current);
        }
    }

    private static void waitForState(Thread thread, Thread.State expectedState, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (thread.getState() == expectedState) {
                return;
            }
            Thread.sleep(15);
        }
        throw new IllegalStateException(
            "Поток " + thread.getName() + " не перешел в состояние " + expectedState + " за " + timeoutMs + " мс");
    }

    private static void runCpuWork(long durationMs) {
        long end = System.nanoTime() + durationMs * 1_000_000L;
        while (System.nanoTime() < end) {
            Math.sqrt(12345.678);
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
