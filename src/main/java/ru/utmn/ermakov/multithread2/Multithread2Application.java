package ru.utmn.ermakov.multithread2;

import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Multithread2Application {
    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Лабораторная: Future, invokeAll, ScheduledExecutorService ===\n");

        runFutureCancellationDemo();
        runInvokeAllDemo();
        runScheduledDemo();
        runPeriodicDataAggregatorDemo();
    }

    private static void runFutureCancellationDemo() throws InterruptedException {
        System.out.println("=== 1) Future и отмена долгой задачи ===");
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<String> future = pool.submit(() -> {
                long started = System.nanoTime();
                try {
                    // Долгая задача: до 8 секунд с периодическими точками прерывания.
                    for (int i = 0; i < 16; i++) {
                        Thread.sleep(500);
                    }
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                    return "Задача завершилась за " + elapsedMs + " ms";
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedException("Долгая задача прервана по cancel(true)");
                }
            });

            Thread.sleep(2500);
            boolean cancelled = future.cancel(true);

            System.out.println("cancel(true) вернул: " + cancelled);
            System.out.println("future.isCancelled(): " + future.isCancelled());
            System.out.println("future.isDone(): " + future.isDone());

            try {
                System.out.println("future.get(): " + future.get());
            } catch (CancellationException e) {
                System.out.println("future.get() -> CancellationException (ожидаемо)");
            } catch (ExecutionException e) {
                System.out.println("future.get() -> ExecutionException: " + e.getMessage());
            }
        } finally {
            shutdownExecutor(pool, "futurePool");
        }
        System.out.println();
    }

    private static void runInvokeAllDemo() throws InterruptedException {
        System.out.println("=== 2) invokeAll() для 5 задач со случайной длительностью ===");
        ExecutorService pool = Executors.newFixedThreadPool(5);
        try {
            List<java.util.concurrent.Callable<Integer>> tasks = new ArrayList<>();
            for (int i = 1; i <= 5; i++) {
                int taskId = i;
                tasks.add(() -> {
                    int delaySec = ThreadLocalRandom.current().nextInt(1, 4);
                    Thread.sleep(delaySec * 1000L);
                    return taskId * 10 + delaySec;
                });
            }

            long started = System.nanoTime();
            List<Future<Integer>> futures = pool.invokeAll(tasks);
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);

            int sum = 0;
            for (int i = 0; i < futures.size(); i++) {
                try {
                    int value = futures.get(i).get();
                    sum += value;
                    System.out.println("task-" + (i + 1) + " result=" + value);
                } catch (ExecutionException e) {
                    System.out.println("task-" + (i + 1) + " failed: " + e.getCause());
                }
            }

            System.out.println("Общее время invokeAll: " + elapsedMs + " ms");
            System.out.println("Сумма результатов: " + sum);
        } finally {
            shutdownExecutor(pool, "invokeAllPool");
        }
        System.out.println();
    }

    private static void runScheduledDemo() throws InterruptedException {
        System.out.println("=== 3) ScheduledExecutorService: периодическая фоновая задача ===");
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
        try {
            AtomicInteger tick = new AtomicInteger(0);
            ScheduledFuture<?> monitorFuture = scheduler.scheduleAtFixedRate(() -> {
                int current = tick.incrementAndGet();
                System.out.println("[monitor] tick=" + current + " time=" + LocalTime.now());
            }, 0, 1, TimeUnit.SECONDS);

            Thread.sleep(4200);
            boolean cancelled = monitorFuture.cancel(false);
            System.out.println("Периодическая задача остановлена: " + cancelled);
        } finally {
            shutdownExecutor(scheduler, "scheduler");
        }
        System.out.println();
    }

    private static void runPeriodicDataAggregatorDemo() throws InterruptedException {
        System.out.println("=== 4) PeriodicDataAggregator ===");

        List<String> ids = List.of("USD", "EUR", "RUB", "KZT", "CNY", "JPY");
        PeriodicDataAggregator aggregator = new PeriodicDataAggregator(ids, 2);

        aggregator.start();
        Thread.sleep(7000);
        aggregator.stop();

        System.out.println("Циклов агрегации выполнено: " + aggregator.getCycles());
        System.out.println();
    }

    private static void shutdownExecutor(ExecutorService executor, String name) {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        System.out.println(name + " shutdown complete");
    }

    private static final class PeriodicDataAggregator {
        private final List<String> entityIds;
        private final int periodSeconds;
        private final ScheduledExecutorService scheduler;
        private final ExecutorService workers;
        private final AtomicInteger cycles = new AtomicInteger(0);
        private volatile ScheduledFuture<?> scheduledTask;

        private PeriodicDataAggregator(List<String> entityIds, int periodSeconds) {
            this.entityIds = entityIds;
            this.periodSeconds = periodSeconds;
            this.scheduler = Executors.newScheduledThreadPool(1);
            this.workers = Executors.newFixedThreadPool(4);
        }

        public void start() {
            scheduledTask = scheduler.scheduleAtFixedRate(this::aggregateOnce, 0, periodSeconds, TimeUnit.SECONDS);
        }

        public void stop() {
            if (scheduledTask != null) {
                scheduledTask.cancel(false);
            }
            shutdownExecutor(scheduler, "aggregatorScheduler");
            shutdownExecutor(workers, "aggregatorWorkers");
        }

        public int getCycles() {
            return cycles.get();
        }

        private void aggregateOnce() {
            int cycle = cycles.incrementAndGet();
            System.out.println("[aggregator] cycle=" + cycle + " started");

            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (String id : entityIds) {
                CompletableFuture<Void> future = CompletableFuture
                    .supplyAsync(() -> fetchEntityData(id), workers)
                    .handle((data, throwable) -> {
                        if (throwable != null) {
                            System.out.println("[aggregator] " + id + " -> ERROR: " + throwable.getCause().getMessage());
                        } else {
                            System.out.println("[aggregator] " + id + " -> value=" + data.value + ", latency=" + data.latencyMs + " ms");
                        }
                        return null;
                    });
                futures.add(future);
            }

            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
            System.out.println("[aggregator] cycle=" + cycle + " finished");
        }

        private EntityData fetchEntityData(String id) {
            try {
                int latency = ThreadLocalRandom.current().nextInt(150, 900);
                Thread.sleep(latency);

                // Имитация нестабильного внешнего источника.
                if (ThreadLocalRandom.current().nextInt(100) < 25) {
                    throw new IllegalStateException("Внешний источник недоступен");
                }

                double value = ThreadLocalRandom.current().nextDouble(10.0, 200.0);
                return new EntityData(id, value, latency);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Операция прервана");
            }
        }
    }

    private record EntityData(String id, double value, int latencyMs) {
    }
}
