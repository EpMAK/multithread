package ru.utmn.ermakov.multithread2;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class Multithread2Application {
    private static final int COUNTER_THREADS = 8;
    private static final int INCREMENTS_PER_THREAD = 300_000;
    private static final int CACHE_THREADS = 10;
    private static final int CACHE_CALLS_PER_THREAD = 40_000;

    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Лабораторная: volatile + AtomicInteger + AtomicReference ===\n");

        VolatileStopResult volatileResult = runVolatileStopDemo();
        CounterResult counterResult = runCounterDemo();
        CacheResult cacheResult = runCacheDemo();

        printVolatileResult(volatileResult);
        printCounterResult(counterResult);
        printCacheResult(cacheResult);
    }

    private static VolatileStopResult runVolatileStopDemo() throws InterruptedException {
        VolatileWorker worker = new VolatileWorker();
        Thread thread = new Thread(worker, "volatile-worker");

        long start = System.nanoTime();
        thread.start();

        Thread.sleep(700);
        worker.requestStop();
        thread.join();

        long elapsedNs = System.nanoTime() - start;
        return new VolatileStopResult(elapsedNs, worker.getIterations(), !thread.isAlive());
    }

    private static CounterResult runCounterDemo() throws InterruptedException {
        AtomicCounter atomicCounter = new AtomicCounter();
        UnsafeCounter unsafeCounter = new UnsafeCounter();

        long atomicNs = runCounterLoad(atomicCounter::increment);
        long unsafeNs = runCounterLoad(unsafeCounter::increment);

        int expected = COUNTER_THREADS * INCREMENTS_PER_THREAD;
        return new CounterResult(
            expected,
            atomicCounter.get(),
            unsafeCounter.get(),
            atomicNs,
            unsafeNs
        );
    }

    private static long runCounterLoad(Runnable incrementAction) throws InterruptedException {
        List<Thread> threads = new ArrayList<>();
        long start = System.nanoTime();

        for (int i = 0; i < COUNTER_THREADS; i++) {
            Thread thread = new Thread(() -> {
                for (int j = 0; j < INCREMENTS_PER_THREAD; j++) {
                    incrementAction.run();
                }
            }, "counter-thread-" + (i + 1));
            threads.add(thread);
            thread.start();
        }

        for (Thread thread : threads) {
            thread.join();
        }
        return System.nanoTime() - start;
    }

    private static CacheResult runCacheDemo() throws InterruptedException {
        AtomicSingletonCache atomicCache = new AtomicSingletonCache();
        UnsafeSingletonCache unsafeCache = new UnsafeSingletonCache();

        CountDownLatch startGate = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();
        AtomicLong atomicHashAccumulator = new AtomicLong(0);
        AtomicLong unsafeHashAccumulator = new AtomicLong(0);

        long start = System.nanoTime();
        for (int i = 0; i < CACHE_THREADS; i++) {
            Thread thread = new Thread(() -> {
                try {
                    startGate.await();
                    ThreadLocalRandom random = ThreadLocalRandom.current();
                    for (int j = 0; j < CACHE_CALLS_PER_THREAD; j++) {
                        String atomicValue = atomicCache.getOrCreate(() -> "CACHE-" + random.nextInt(1_000_000));
                        String unsafeValue = unsafeCache.getOrCreate(() -> "CACHE-" + random.nextInt(1_000_000));
                        atomicHashAccumulator.addAndGet(atomicValue.hashCode());
                        unsafeHashAccumulator.addAndGet(unsafeValue.hashCode());
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "cache-thread-" + (i + 1));
            threads.add(thread);
            thread.start();
        }

        startGate.countDown();
        for (Thread thread : threads) {
            thread.join();
        }
        long elapsedNs = System.nanoTime() - start;

        return new CacheResult(
            atomicCache.getCurrentValue(),
            unsafeCache.getCurrentValue(),
            atomicCache.getCreateAttempts(),
            unsafeCache.getCreateAttempts(),
            elapsedNs,
            atomicHashAccumulator.get(),
            unsafeHashAccumulator.get()
        );
    }

    private static void printVolatileResult(VolatileStopResult result) {
        System.out.println("=== 1) Остановка потока через volatile ===");
        System.out.printf("Время работы потока до остановки: %.3f мс%n", result.elapsedNs / 1_000_000.0);
        System.out.println("Итераций выполнено: " + result.iterations);
        System.out.println("Поток завершился корректно: " + result.stopped);
        System.out.println();
    }

    private static void printCounterResult(CounterResult result) {
        System.out.println("=== 2) Потокобезопасный счетчик через AtomicInteger ===");
        System.out.println("Ожидаемое значение: " + result.expected);
        System.out.println("AtomicInteger значение: " + result.atomicValue);
        System.out.println("Unsafe int значение: " + result.unsafeValue);
        System.out.println("Atomic корректен: " + (result.atomicValue == result.expected));
        System.out.println("Unsafe корректен: " + (result.unsafeValue == result.expected));
        System.out.printf("Время AtomicInteger: %.3f мс%n", result.atomicElapsedNs / 1_000_000.0);
        System.out.printf("Время Unsafe int: %.3f мс%n", result.unsafeElapsedNs / 1_000_000.0);
        System.out.println();
    }

    private static void printCacheResult(CacheResult result) {
        System.out.println("=== 3) Singleton-кэш через AtomicReference ===");
        System.out.println("Atomic cache значение: " + result.atomicValue);
        System.out.println("Unsafe cache значение: " + result.unsafeValue);
        System.out.println("Atomic попыток инициализации: " + result.atomicCreateAttempts);
        System.out.println("Unsafe попыток инициализации: " + result.unsafeCreateAttempts);
        System.out.println("Atomic hash accumulator: " + result.atomicHashAccumulator);
        System.out.println("Unsafe hash accumulator: " + result.unsafeHashAccumulator);
        System.out.printf("Время нагрузки кэша: %.3f мс%n", result.elapsedNs / 1_000_000.0);
        System.out.println("Atomic хранит singleton корректно: " + (result.atomicCreateAttempts == 1));
        System.out.println("Unsafe может переинициализироваться: " + (result.unsafeCreateAttempts > 1));
        System.out.println();
    }

    private static final class VolatileWorker implements Runnable {
        private volatile boolean shouldStop = false;
        private long iterations = 0;

        @Override
        public void run() {
            while (!shouldStop) {
                iterations++;
            }
        }

        void requestStop() {
            shouldStop = true;
        }

        long getIterations() {
            return iterations;
        }
    }

    private static final class AtomicCounter {
        private final AtomicInteger value = new AtomicInteger(0);

        void increment() {
            value.incrementAndGet();
        }

        int get() {
            return value.get();
        }
    }

    // Специально небезопасная реализация для демонстрации race condition.
    private static final class UnsafeCounter {
        private int value = 0;

        void increment() {
            value++;
        }

        int get() {
            return value;
        }
    }

    private static final class AtomicSingletonCache {
        private final AtomicReference<String> ref = new AtomicReference<>(null);
        private final AtomicInteger createAttempts = new AtomicInteger(0);

        String getOrCreate(ValueSupplier supplier) {
            String current = ref.get();
            if (current != null) {
                return current;
            }

            String newValue = supplier.get();
            if (ref.compareAndSet(null, newValue)) {
                createAttempts.incrementAndGet();
                return newValue;
            }
            return ref.get();
        }

        String getCurrentValue() {
            return ref.get();
        }

        int getCreateAttempts() {
            return createAttempts.get();
        }
    }

    // Небезопасный кэш без синхронизации для контрпримера.
    private static final class UnsafeSingletonCache {
        private String value;
        private int createAttempts = 0;

        String getOrCreate(ValueSupplier supplier) {
            if (value == null) {
                value = supplier.get();
                createAttempts++;
            }
            return value;
        }

        String getCurrentValue() {
            return value;
        }

        int getCreateAttempts() {
            return createAttempts;
        }
    }

    @FunctionalInterface
    private interface ValueSupplier {
        String get();
    }

    private record VolatileStopResult(long elapsedNs, long iterations, boolean stopped) {
    }

    private record CounterResult(int expected, int atomicValue, int unsafeValue, long atomicElapsedNs, long unsafeElapsedNs) {
    }

    private record CacheResult(
        String atomicValue,
        String unsafeValue,
        int atomicCreateAttempts,
        int unsafeCreateAttempts,
        long elapsedNs,
        long atomicHashAccumulator,
        long unsafeHashAccumulator
    ) {
    }
}
