package ru.utmn.ermakov.multithread2;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RecursiveTask;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

public class Multithread2Application {
    private static final int ELEMENTS_COUNT = 120_000;
    private static final int BATCH_SIZE = 2_000;

    public static void main(String[] args) {
        System.out.println("=== Лабораторная: ForkJoin подсчёт агрегированных элементов ===");

        List<AggregatedElement> elements = generateAggregatedElements(ELEMENTS_COUNT);
        System.out.println("Всего элементов в источнике: " + elements.size());
        System.out.println("Размер батча: " + BATCH_SIZE);

        long sequentialStart = System.nanoTime();
        long sequentialCount = elements.stream().filter(AggregatedElement::isAggregated).count();
        long sequentialMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sequentialStart);

        ForkJoinPool pool = new ForkJoinPool(Runtime.getRuntime().availableProcessors());
        long forkJoinStart = System.nanoTime();
        long forkJoinCount = pool.invoke(new CountAggregatedTask(elements, 0, elements.size(), BATCH_SIZE));
        long forkJoinMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - forkJoinStart);
        pool.shutdown();

        System.out.println("\nРезультат подсчёта:");
        System.out.println("- sequential count: " + sequentialCount + " (" + sequentialMs + " ms)");
        System.out.println("- forkJoin count:  " + forkJoinCount + " (" + forkJoinMs + " ms)");
        System.out.println("- совпадение результатов: " + (sequentialCount == forkJoinCount));

        if (forkJoinMs > 0 && sequentialMs > 0) {
            if (forkJoinMs < sequentialMs) {
                System.out.printf("- ForkJoin быстрее в %.2f раза%n", (double) sequentialMs / forkJoinMs);
            } else {
                System.out.printf("- Sequential быстрее в %.2f раза%n", (double) forkJoinMs / sequentialMs);
            }
        }
    }

    private static List<AggregatedElement> generateAggregatedElements(int count) {
        List<AggregatedElement> elements = new ArrayList<>(count);
        ThreadLocalRandom random = ThreadLocalRandom.current();

        for (int i = 0; i < count; i++) {
            String id = "ITEM-" + (100_000 + i);
            String status;
            int chance = random.nextInt(100);
            if (chance < 72) {
                status = "AGGREGATED";
            } else if (chance < 92) {
                status = "PARTIAL";
            } else {
                status = "FAILED";
            }
            elements.add(new AggregatedElement(id, status));
        }
        return elements;
    }

    // Рекурсивная задача ForkJoin: при большом диапазоне делим на две подзадачи.
    private static final class CountAggregatedTask extends RecursiveTask<Long> {
        private final List<AggregatedElement> elements;
        private final int start;
        private final int end;
        private final int batchSize;

        private CountAggregatedTask(List<AggregatedElement> elements, int start, int end, int batchSize) {
            this.elements = elements;
            this.start = start;
            this.end = end;
            this.batchSize = batchSize;
        }

        @Override
        protected Long compute() {
            int size = end - start;

            // Каждая пачка (batch) считается отдельной задачей.
            if (size <= batchSize) {
                long localCount = 0;
                for (int i = start; i < end; i++) {
                    if (elements.get(i).isAggregated()) {
                        localCount++;
                    }
                }
                return localCount;
            }

            int mid = start + size / 2;
            CountAggregatedTask leftTask = new CountAggregatedTask(elements, start, mid, batchSize);
            CountAggregatedTask rightTask = new CountAggregatedTask(elements, mid, end, batchSize);

            leftTask.fork();
            long rightResult = rightTask.compute();
            long leftResult = leftTask.join();
            return leftResult + rightResult;
        }
    }

    private record AggregatedElement(String id, String status) {
        private boolean isAggregated() {
            return "AGGREGATED".equals(status);
        }
    }
}
