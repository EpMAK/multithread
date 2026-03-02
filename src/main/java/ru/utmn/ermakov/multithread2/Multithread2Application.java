package ru.utmn.ermakov.multithread2;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Multithread2Application {
    private static final List<String> DEFAULT_URLS = List.of(
        "https://jsonplaceholder.typicode.com/posts/1",
        "https://jsonplaceholder.typicode.com/posts/2",
        "https://jsonplaceholder.typicode.com/posts/3",
        "https://jsonplaceholder.typicode.com/posts/4",
        "https://jsonplaceholder.typicode.com/posts/5",
        "https://jsonplaceholder.typicode.com/posts/6",
        "https://jsonplaceholder.typicode.com/posts/7",
        "https://jsonplaceholder.typicode.com/posts/8",
        "https://jsonplaceholder.typicode.com/posts/9",
        "https://jsonplaceholder.typicode.com/posts/10",
        "https://jsonplaceholder.typicode.com/comments/1",
        "https://jsonplaceholder.typicode.com/comments/2",
        "https://jsonplaceholder.typicode.com/comments/3",
        "https://jsonplaceholder.typicode.com/comments/4",
        "https://jsonplaceholder.typicode.com/comments/5",
        "https://jsonplaceholder.typicode.com/todos/1",
        "https://jsonplaceholder.typicode.com/todos/2",
        "https://jsonplaceholder.typicode.com/users/1",
        "https://jsonplaceholder.typicode.com/albums/1",
        "https://jsonplaceholder.typicode.com/photos/1"
    );

    public static void main(String[] args) {
        List<String> urls = args.length > 0 ? List.of(args) : DEFAULT_URLS;
        ThreadPoolExecutor executor = createExecutor();
        HttpClient client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .executor(executor)
            .version(HttpClient.Version.HTTP_1_1)
            .build();

        try {
            System.out.println("=== Асинхронные HTTP-запросы через ThreadPoolExecutor ===");
            System.out.println("URL в обработке: " + urls.size());
            printExecutorConfig(executor);
            System.out.println();

            List<CompletableFuture<RequestResult>> futures = new ArrayList<>();
            for (String url : urls) {
                futures.add(sendAsync(client, url));
            }

            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
            List<RequestResult> results = futures.stream().map(CompletableFuture::join).toList();

            printResults(results);
            printSummary(results);
        } finally {
            shutdownExecutor(executor);
        }
    }

    private static ThreadPoolExecutor createExecutor() {
        int corePoolSize = 4;
        int maxPoolSize = 8;
        long keepAliveSeconds = 30;
        int queueCapacity = 100;

        ThreadFactory factory = new ThreadFactory() {
            private final AtomicInteger counter = new AtomicInteger(1);

            @Override
            public Thread newThread(Runnable runnable) {
                Thread thread = new Thread(runnable, "http-worker-" + counter.getAndIncrement());
                thread.setDaemon(false);
                return thread;
            }
        };

        return new ThreadPoolExecutor(
            corePoolSize,
            maxPoolSize,
            keepAliveSeconds,
            TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(queueCapacity),
            factory,
            new ThreadPoolExecutor.CallerRunsPolicy()
        );
    }

    private static CompletableFuture<RequestResult> sendAsync(HttpClient client, String url) {
        HttpRequest request;
        try {
            request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .GET()
                .timeout(Duration.ofSeconds(10))
                .build();
        } catch (Exception e) {
            return CompletableFuture.completedFuture(new RequestResult(url, -1, 0L, "Invalid URL: " + e.getMessage()));
        }

        long startedAt = System.nanoTime();

        return client.sendAsync(request, HttpResponse.BodyHandlers.discarding())
            .orTimeout(12, TimeUnit.SECONDS)
            .handle((response, throwable) -> {
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
                if (throwable != null) {
                    return new RequestResult(url, -1, elapsedMs, throwable.getClass().getSimpleName());
                }
                return new RequestResult(url, response.statusCode(), elapsedMs, "-");
            });
    }

    private static void printExecutorConfig(ThreadPoolExecutor executor) {
        System.out.println("Конфигурация пула:");
        System.out.println("- corePoolSize: " + executor.getCorePoolSize());
        System.out.println("- maximumPoolSize: " + executor.getMaximumPoolSize());
        System.out.println("- keepAliveTime(sec): " + executor.getKeepAliveTime(TimeUnit.SECONDS));
        System.out.println("- queueCapacity: 100");
        System.out.println("- rejectionPolicy: CallerRunsPolicy");
    }

    private static void printResults(List<RequestResult> results) {
        System.out.println("Результаты по URL:");
        for (RequestResult result : results) {
            System.out.printf("- %-60s | status=%3d | time=%4d ms | error=%s%n",
                trimUrl(result.url),
                result.statusCode,
                result.elapsedMs,
                result.error
            );
        }
        System.out.println();
    }

    private static void printSummary(List<RequestResult> results) {
        long success = results.stream().filter(r -> r.statusCode > 0).count();
        long failed = results.size() - success;

        double avgMs = results.stream().mapToLong(r -> r.elapsedMs).average().orElse(0.0);
        RequestResult fastest = results.stream().min(Comparator.comparingLong(r -> r.elapsedMs)).orElseThrow();
        RequestResult slowest = results.stream().max(Comparator.comparingLong(r -> r.elapsedMs)).orElseThrow();

        System.out.println("Сводка:");
        System.out.println("- всего запросов: " + results.size());
        System.out.println("- успешных: " + success);
        System.out.println("- с ошибкой: " + failed);
        System.out.printf("- среднее время: %.2f ms%n", avgMs);
        System.out.printf("- самый быстрый: %s (%d ms)%n", trimUrl(fastest.url), fastest.elapsedMs);
        System.out.printf("- самый медленный: %s (%d ms)%n", trimUrl(slowest.url), slowest.elapsedMs);
    }

    private static String trimUrl(String url) {
        return url.length() <= 58 ? url : url.substring(0, 55) + "...";
    }

    private static void shutdownExecutor(ThreadPoolExecutor executor) {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private record RequestResult(String url, int statusCode, long elapsedMs, String error) {
    }
}
