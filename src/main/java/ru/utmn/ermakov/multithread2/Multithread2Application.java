package ru.utmn.ermakov.multithread2;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class Multithread2Application {
    private static final int SIZE = 1_000_000;
    private static final int WARMUP_ITERATIONS = 3;
    private static final int MEASURE_ITERATIONS = 8;
    private static final long SEED = 20260302L;

    public static void main(String[] args) {
        System.out.println("=== Лабораторная: stream() vs parallelStream() ===");
        System.out.println("Размер списка: " + SIZE);
        System.out.println("Доступно процессоров: " + Runtime.getRuntime().availableProcessors());
        System.out.println();

        List<Integer> numbers = generateRandomNumbers(SIZE, SEED);
        System.out.println("Список создан. Первые 10 чисел: " + numbers.subList(0, 10));
        System.out.println();

        ToLongFunction<List<Integer>> sequentialOp = list -> list.stream()
            .filter(value -> value % 2 == 0)
            .mapToLong(value -> (long) value * 2)
            .sum();

        ToLongFunction<List<Integer>> parallelOp = list -> list.parallelStream()
            .filter(value -> value % 2 == 0)
            .mapToLong(value -> (long) value * 2)
            .sum();

        // Прогрев JIT перед измерениями.
        for (int i = 0; i < WARMUP_ITERATIONS; i++) {
            sequentialOp.applyAsLong(numbers);
            parallelOp.applyAsLong(numbers);
        }

        BenchmarkResult sequential = measure("stream()", numbers, sequentialOp, MEASURE_ITERATIONS);
        BenchmarkResult parallel = measure("parallelStream()", numbers, parallelOp, MEASURE_ITERATIONS);

        if (sequential.sum != parallel.sum) {
            throw new IllegalStateException("Суммы не совпали: stream=" + sequential.sum + ", parallel=" + parallel.sum);
        }

        printResult(sequential);
        printResult(parallel);
        printComparison(sequential, parallel);
    }

    private static List<Integer> generateRandomNumbers(int size, long seed) {
        Random random = new Random(seed);
        return IntStream.range(0, size)
            .map(index -> random.nextInt(1_000_000))
            .boxed()
            .collect(Collectors.toList());
    }

    private static BenchmarkResult measure(
        String label,
        List<Integer> numbers,
        ToLongFunction<List<Integer>> operation,
        int iterations
    ) {
        List<Long> durationsNs = new ArrayList<>(iterations);
        long result = 0L;

        for (int i = 1; i <= iterations; i++) {
            long start = System.nanoTime();
            result = operation.applyAsLong(numbers);
            long end = System.nanoTime();
            long elapsed = end - start;
            durationsNs.add(elapsed);
            System.out.printf("%s | итерация %d: %.3f мс%n", label, i, nanosToMillis(elapsed));
        }
        System.out.println();

        return new BenchmarkResult(label, result, durationsNs);
    }

    private static void printResult(BenchmarkResult result) {
        long minNs = result.durationsNs.stream().min(Comparator.naturalOrder()).orElseThrow();
        long maxNs = result.durationsNs.stream().max(Comparator.naturalOrder()).orElseThrow();
        double avgNs = result.durationsNs.stream().mapToLong(Long::longValue).average().orElseThrow();

        System.out.println("[" + result.label + "]");
        System.out.println("Сумма после фильтрации и преобразования: " + result.sum);
        System.out.printf("Минимум: %.3f мс%n", nanosToMillis(minNs));
        System.out.printf("Среднее: %.3f мс%n", nanosToMillis(avgNs));
        System.out.printf("Максимум: %.3f мс%n", nanosToMillis(maxNs));
        System.out.println();
    }

    private static void printComparison(BenchmarkResult sequential, BenchmarkResult parallel) {
        double sequentialAvgNs = sequential.durationsNs.stream().mapToLong(Long::longValue).average().orElseThrow();
        double parallelAvgNs = parallel.durationsNs.stream().mapToLong(Long::longValue).average().orElseThrow();
        double ratio = sequentialAvgNs / parallelAvgNs;

        System.out.println("=== Сравнение ===");
        System.out.printf("Среднее stream(): %.3f мс%n", nanosToMillis(sequentialAvgNs));
        System.out.printf("Среднее parallelStream(): %.3f мс%n", nanosToMillis(parallelAvgNs));
        if (ratio > 1.0) {
            System.out.printf("parallelStream() быстрее примерно в %.2f раза.%n", ratio);
        } else {
            System.out.printf("stream() быстрее примерно в %.2f раза.%n", 1.0 / ratio);
        }
    }

    private static double nanosToMillis(long nanos) {
        return nanos / 1_000_000.0;
    }

    private static double nanosToMillis(double nanos) {
        return nanos / 1_000_000.0;
    }

    private record BenchmarkResult(String label, long sum, List<Long> durationsNs) {
    }
}
