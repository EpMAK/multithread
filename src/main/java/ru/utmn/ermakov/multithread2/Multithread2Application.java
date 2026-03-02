package ru.utmn.ermakov.multithread2;

import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Multithread2Application {
    public static void main(String[] args) {
        List<String> ids = List.of("ITEM-101", "ITEM-102", "ITEM-103", "ITEM-ERR", "ITEM-104", "ITEM-105");

        DataAggregationService service = new DataAggregationService(6);
        try {
            System.out.println("=== Лабораторная: CompletableFuture + custom executor ===");
            System.out.println("ID для обработки: " + ids);
            System.out.println();

            long asyncStart = System.nanoTime();
            List<FinalResult> asyncResults = service.fetchAllDataAsync(ids);
            long asyncMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - asyncStart);

            long syncStart = System.nanoTime();
            List<FinalResult> syncResults = service.fetchAllDataSync(ids);
            long syncMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - syncStart);

            System.out.println("--- Асинхронные результаты ---");
            asyncResults.forEach(System.out::println);
            System.out.println();

            System.out.println("--- Синхронные результаты ---");
            syncResults.forEach(System.out::println);
            System.out.println();

            System.out.println("Сравнение времени:");
            System.out.println("- async: " + asyncMs + " ms");
            System.out.println("- sync:  " + syncMs + " ms");
            if (asyncMs > 0 && syncMs > 0) {
                if (asyncMs < syncMs) {
                    System.out.printf("- async быстрее в %.2f раза%n", (double) syncMs / asyncMs);
                } else {
                    System.out.printf("- sync быстрее в %.2f раза%n", (double) asyncMs / syncMs);
                }
            }
        } finally {
            service.shutdown();
        }
    }

    static final class DataAggregationService {
        private final ExecutorService executor;

        DataAggregationService(int poolSize) {
            this.executor = Executors.newFixedThreadPool(poolSize, new NamedDaemonThreadFactory("agg-worker-"));
        }

        // Требуемый метод: получает список итоговых объектов, собранных параллельно.
        public List<FinalResult> fetchAllDataAsync(List<String> ids) {
            List<CompletableFuture<FinalResult>> futures = new ArrayList<>();

            for (String id : ids) {
                CompletableFuture<ItemInfo> itemFuture = CompletableFuture
                    .supplyAsync(() -> fetchItemInfo(id), executor)
                    .handle((value, error) -> {
                        if (error != null) {
                            log(id, "Item source failed: " + rootMessage(error));
                            return ItemInfo.fallback(id);
                        }
                        return value;
                    });

                CompletableFuture<RateInfo> rateFuture = CompletableFuture
                    .supplyAsync(() -> fetchRateInfo(id), executor)
                    .exceptionally(error -> {
                        log(id, "Rate source failed: " + rootMessage(error));
                        return RateInfo.fallback(id);
                    });

                CompletableFuture<FinalResult> combined = itemFuture
                    .thenCombine(rateFuture, (item, rate) -> new CombinedRaw(id, item, rate))
                    .thenApplyAsync(this::heavyTransform, executor)
                    .thenApply(result -> {
                        // thenApply для дополнительного форматирования.
                        String label = result.combinedLabel() + " | checked=" + LocalTime.now().withNano(0);
                        return result.withCombinedLabel(label);
                    })
                    .handle((result, error) -> {
                        if (error != null) {
                            log(id, "Combine/transform failed: " + rootMessage(error));
                            return FinalResult.error(id, rootMessage(error));
                        }
                        return result;
                    });

                combined.thenAccept(result -> log(id, "Final ready -> status=" + result.status()));
                futures.add(combined);
            }

            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
            return futures.stream().map(CompletableFuture::join).toList();
        }

        // Синхронный вариант для сравнения производительности.
        public List<FinalResult> fetchAllDataSync(List<String> ids) {
            List<FinalResult> results = new ArrayList<>();
            for (String id : ids) {
                try {
                    ItemInfo item = safeItemFetch(id);
                    RateInfo rate = safeRateFetch(id);
                    CombinedRaw raw = new CombinedRaw(id, item, rate);
                    FinalResult transformed = heavyTransform(raw);
                    String label = transformed.combinedLabel() + " | checked=" + LocalTime.now().withNano(0);
                    results.add(transformed.withCombinedLabel(label));
                    log(id, "Sync final ready -> status=" + transformed.status());
                } catch (Exception e) {
                    log(id, "Sync failed: " + e.getMessage());
                    results.add(FinalResult.error(id, e.getMessage()));
                }
            }
            return results;
        }

        public void shutdown() {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException e) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
            }
            System.out.println("executor shutdown complete");
        }

        private ItemInfo safeItemFetch(String id) {
            try {
                return fetchItemInfo(id);
            } catch (RuntimeException e) {
                log(id, "Item source failed (sync): " + e.getMessage());
                return ItemInfo.fallback(id);
            }
        }

        private RateInfo safeRateFetch(String id) {
            try {
                return fetchRateInfo(id);
            } catch (RuntimeException e) {
                log(id, "Rate source failed (sync): " + e.getMessage());
                return RateInfo.fallback(id);
            }
        }

        private ItemInfo fetchItemInfo(String id) {
            randomDelay(250, 650);
            if ("ITEM-ERR".equals(id)) {
                throw new IllegalStateException("Item API 500 for " + id);
            }
            String title = "Product-" + id.substring(id.length() - 3);
            double price = ThreadLocalRandom.current().nextDouble(20.0, 200.0);
            return new ItemInfo(id, title, price, true);
        }

        private RateInfo fetchRateInfo(String id) {
            randomDelay(200, 600);
            // Имитируем редкую ошибку второго источника.
            if (ThreadLocalRandom.current().nextInt(100) < 10) {
                throw new IllegalStateException("Rate service timeout for " + id);
            }
            double usdRate = ThreadLocalRandom.current().nextDouble(430.0, 520.0);
            return new RateInfo(id, usdRate, true);
        }

        // Тяжелое преобразование: thenApplyAsync(..., executor).
        private FinalResult heavyTransform(CombinedRaw raw) {
            randomDelay(120, 320);
            double converted = raw.item.priceUsd() * raw.rate.usdToKzt();
            String label = raw.item.title() + " @ " + String.format("%.2f KZT", converted);
            String status = raw.item.ok() && raw.rate.ok() ? "OK" : "PARTIAL";
            return new FinalResult(raw.id, label, converted, status, "-");
        }

        private static void randomDelay(int minMs, int maxMs) {
            try {
                Thread.sleep(ThreadLocalRandom.current().nextInt(minMs, maxMs));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CompletionException(new IllegalStateException("Interrupted"));
            }
        }

        private static String rootMessage(Throwable throwable) {
            Throwable t = throwable;
            while (t.getCause() != null) {
                t = t.getCause();
            }
            return t.getMessage() == null ? t.getClass().getSimpleName() : t.getMessage();
        }

        private static void log(String id, String message) {
            System.out.printf("[%s][%s][%s] %s%n", LocalTime.now().withNano(0), Thread.currentThread().getName(), id, message);
        }
    }

    private static final class NamedDaemonThreadFactory implements ThreadFactory {
        private final AtomicInteger index = new AtomicInteger(1);
        private final String prefix;

        private NamedDaemonThreadFactory(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public Thread newThread(Runnable runnable) {
            Thread thread = new Thread(runnable, prefix + index.getAndIncrement());
            thread.setDaemon(true);
            return thread;
        }
    }

    private record ItemInfo(String id, String title, double priceUsd, boolean ok) {
        private static ItemInfo fallback(String id) {
            return new ItemInfo(id, "fallback-item-" + id, 0.0, false);
        }
    }

    private record RateInfo(String id, double usdToKzt, boolean ok) {
        private static RateInfo fallback(String id) {
            return new RateInfo(id, 500.0, false);
        }
    }

    private record CombinedRaw(String id, ItemInfo item, RateInfo rate) {
    }

    public record FinalResult(String id, String combinedLabel, double finalValueKzt, String status, String error) {
        private static FinalResult error(String id, String error) {
            return new FinalResult(id, "ERROR", 0.0, "ERROR", error);
        }

        private FinalResult withCombinedLabel(String label) {
            return new FinalResult(id, label, finalValueKzt, status, error);
        }
    }
}
