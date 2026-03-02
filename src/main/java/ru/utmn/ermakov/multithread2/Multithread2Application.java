package ru.utmn.ermakov.multithread2;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class Multithread2Application {
    private static final int BUFFER_CAPACITY = 128;
    private static final int PRODUCER_THREADS = 4;
    private static final int CONSUMER_THREADS = 4;
    private static final int ITEMS_PER_PRODUCER = 200_000;
    private static final int POISON_PILL = Integer.MIN_VALUE;

    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Лабораторная 5: потокобезопасный BoundedBuffer ===\n");

        BenchmarkResult lockResult = runScenario(new LockBoundedBuffer<>(BUFFER_CAPACITY), "ReentrantLock + Condition");
        BenchmarkResult synchronizedResult = runScenario(
            new SynchronizedBoundedBuffer<>(BUFFER_CAPACITY),
            "synchronized + wait/notifyAll"
        );

        printResults(lockResult, synchronizedResult);
    }

    private static BenchmarkResult runScenario(BoundedBuffer<Integer> buffer, String label) throws InterruptedException {
        int totalProduced = PRODUCER_THREADS * ITEMS_PER_PRODUCER;
        AtomicLong producedSum = new AtomicLong(0);
        AtomicLong consumedSum = new AtomicLong(0);
        AtomicLong consumedCount = new AtomicLong(0);

        List<Thread> producers = new ArrayList<>();
        List<Thread> consumers = new ArrayList<>();

        long start = System.nanoTime();

        for (int i = 0; i < PRODUCER_THREADS; i++) {
            Thread producer = new Thread(() -> {
                ThreadLocalRandom random = ThreadLocalRandom.current();
                try {
                    for (int n = 0; n < ITEMS_PER_PRODUCER; n++) {
                        int value = random.nextInt(1, 101);
                        buffer.put(value);
                        producedSum.addAndGet(value);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "producer-" + (i + 1));
            producers.add(producer);
            producer.start();
        }

        for (int i = 0; i < CONSUMER_THREADS; i++) {
            Thread consumer = new Thread(() -> {
                try {
                    while (true) {
                        Integer item = buffer.take();
                        if (item == null || item == POISON_PILL) {
                            return;
                        }
                        consumedSum.addAndGet(item);
                        consumedCount.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "consumer-" + (i + 1));
            consumers.add(consumer);
            consumer.start();
        }

        for (Thread producer : producers) {
            producer.join();
        }

        for (int i = 0; i < CONSUMER_THREADS; i++) {
            buffer.put(POISON_PILL);
        }

        for (Thread consumer : consumers) {
            consumer.join();
        }

        buffer.close();
        long elapsed = System.nanoTime() - start;

        return new BenchmarkResult(
            label,
            elapsed,
            totalProduced,
            producedSum.get(),
            consumedCount.get(),
            consumedSum.get()
        );
    }

    private static void printResults(BenchmarkResult lockResult, BenchmarkResult synchronizedResult) {
        printOne(lockResult);
        printOne(synchronizedResult);

        double lockMs = lockResult.elapsedNs / 1_000_000.0;
        double syncMs = synchronizedResult.elapsedNs / 1_000_000.0;

        System.out.println("=== Сравнение производительности ===");
        System.out.printf("ReentrantLock + Condition: %.3f мс%n", lockMs);
        System.out.printf("synchronized + wait/notifyAll: %.3f мс%n", syncMs);
        if (lockMs < syncMs) {
            System.out.printf("ReentrantLock быстрее примерно в %.2f раза.%n", syncMs / lockMs);
        } else {
            System.out.printf("synchronized быстрее примерно в %.2f раза.%n", lockMs / syncMs);
        }
    }

    private static void printOne(BenchmarkResult result) {
        System.out.println("[" + result.label + "]");
        System.out.printf("Время: %.3f мс%n", result.elapsedNs / 1_000_000.0);
        System.out.println("Запланировано элементов: " + result.totalProduced);
        System.out.println("Потреблено элементов: " + result.consumedCount);
        System.out.println("Сумма произведённых значений: " + result.producedSum);
        System.out.println("Сумма потреблённых значений: " + result.consumedSum);
        System.out.println("Корректность количества: " + (result.totalProduced == result.consumedCount));
        System.out.println("Корректность суммы: " + (result.producedSum == result.consumedSum));
        System.out.println();
    }

    private interface BoundedBuffer<T> {
        void put(T item) throws InterruptedException;

        T take() throws InterruptedException;

        void close();
    }

    // Потокобезопасный буфер на основе ReentrantLock и двух Condition.
    private static final class LockBoundedBuffer<T> implements BoundedBuffer<T> {
        private final Object[] elements;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition notFull = lock.newCondition();
        private final Condition notEmpty = lock.newCondition();
        private int head = 0;
        private int tail = 0;
        private int count = 0;
        private boolean closed = false;

        private LockBoundedBuffer(int capacity) {
            this.elements = new Object[capacity];
        }

        @Override
        public void put(T item) throws InterruptedException {
            lock.lock();
            try {
                while (count == elements.length && !closed) {
                    notFull.await();
                }
                if (closed) {
                    throw new IllegalStateException("Буфер закрыт");
                }
                elements[tail] = item;
                tail = (tail + 1) % elements.length;
                count++;
                notEmpty.signal();
            } finally {
                lock.unlock();
            }
        }

        @Override
        @SuppressWarnings("unchecked")
        public T take() throws InterruptedException {
            lock.lock();
            try {
                while (count == 0 && !closed) {
                    notEmpty.await();
                }
                if (count == 0) {
                    return null;
                }
                T item = (T) elements[head];
                elements[head] = null;
                head = (head + 1) % elements.length;
                count--;
                notFull.signal();
                return item;
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void close() {
            lock.lock();
            try {
                closed = true;
                notEmpty.signalAll();
                notFull.signalAll();
            } finally {
                lock.unlock();
            }
        }
    }

    // Базовый буфер для сравнения производительности через synchronized/wait/notifyAll.
    private static final class SynchronizedBoundedBuffer<T> implements BoundedBuffer<T> {
        private final Object[] elements;
        private int head = 0;
        private int tail = 0;
        private int count = 0;
        private boolean closed = false;

        private SynchronizedBoundedBuffer(int capacity) {
            this.elements = new Object[capacity];
        }

        @Override
        public synchronized void put(T item) throws InterruptedException {
            while (count == elements.length && !closed) {
                wait();
            }
            if (closed) {
                throw new IllegalStateException("Буфер закрыт");
            }
            elements[tail] = item;
            tail = (tail + 1) % elements.length;
            count++;
            notifyAll();
        }

        @Override
        @SuppressWarnings("unchecked")
        public synchronized T take() throws InterruptedException {
            while (count == 0 && !closed) {
                wait();
            }
            if (count == 0) {
                return null;
            }
            T item = (T) elements[head];
            elements[head] = null;
            head = (head + 1) % elements.length;
            count--;
            notifyAll();
            return item;
        }

        @Override
        public synchronized void close() {
            closed = true;
            notifyAll();
        }
    }

    private record BenchmarkResult(
        String label,
        long elapsedNs,
        long totalProduced,
        long producedSum,
        long consumedCount,
        long consumedSum
    ) {
    }
}
