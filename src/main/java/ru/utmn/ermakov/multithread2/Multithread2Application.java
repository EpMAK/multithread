package ru.utmn.ermakov.multithread2;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.LocalTime;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class Multithread2Application {
    private static final int PRODUCERS = 3;
    private static final int CONSUMERS = 4;
    private static final int TASKS_PER_PRODUCER = 8;
    private static final int QUEUE_CAPACITY = 20;

    private static final UrlTask POISON = new UrlTask(-1, "POISON");
    private static final Pattern TITLE_PATTERN = Pattern.compile("<title>(.*?)</title>", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    private static final List<String> URL_POOL = List.of(
        "https://example.com",
        "https://httpbin.org/html",
        "https://www.iana.org/domains/reserved",
        "https://www.wikipedia.org",
        "https://www.openai.com"
    );

    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Producer/Consumer сервер задач на BlockingQueue ===");

        BlockingQueue<UrlTask> queue = new LinkedBlockingQueue<>(QUEUE_CAPACITY);
        Queue<TaskResult> results = new java.util.concurrent.ConcurrentLinkedQueue<>();

        AtomicInteger taskId = new AtomicInteger(1);
        CountDownLatch producersDone = new CountDownLatch(PRODUCERS);

        HttpClient client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .followRedirects(HttpClient.Redirect.NORMAL)
            .build();

        for (int i = 0; i < CONSUMERS; i++) {
            Thread consumer = new Thread(() -> consumeLoop(queue, results, client), "consumer-" + (i + 1));
            consumer.start();
        }

        for (int i = 0; i < PRODUCERS; i++) {
            Thread producer = new Thread(() -> {
                try {
                    for (int n = 0; n < TASKS_PER_PRODUCER; n++) {
                        int id = taskId.getAndIncrement();
                        String url = URL_POOL.get(ThreadLocalRandom.current().nextInt(URL_POOL.size()));
                        UrlTask task = new UrlTask(id, url);
                        queue.put(task);
                        log("produced task=" + id + " url=" + url);
                        Thread.sleep(ThreadLocalRandom.current().nextInt(30, 90));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    producersDone.countDown();
                }
            }, "producer-" + (i + 1));
            producer.start();
        }

        producersDone.await();

        for (int i = 0; i < CONSUMERS; i++) {
            queue.put(POISON);
        }

        // Даём потребителям завершить обработку.
        Thread.sleep(3000);

        printSummary(results);
    }

    private static void consumeLoop(BlockingQueue<UrlTask> queue, Queue<TaskResult> results, HttpClient client) {
        try {
            while (true) {
                UrlTask task = queue.take();
                if (task == POISON) {
                    log("stop signal received");
                    return;
                }

                long start = System.nanoTime();
                TaskResult result = process(task, client, start);
                results.add(result);
                log("processed task=" + task.id + " status=" + result.statusCode + " title=" + result.title);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static TaskResult process(UrlTask task, HttpClient client, long startNs) {
        try {
            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(task.url))
                .GET()
                .timeout(Duration.ofSeconds(8))
                .build();

            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            long elapsed = (System.nanoTime() - startNs) / 1_000_000;
            String title = extractTitle(response.body());
            return new TaskResult(task.id, task.url, response.statusCode(), elapsed, title, "-");
        } catch (Exception e) {
            long elapsed = (System.nanoTime() - startNs) / 1_000_000;
            return new TaskResult(task.id, task.url, -1, elapsed, "n/a", e.getClass().getSimpleName());
        }
    }

    private static String extractTitle(String html) {
        if (html == null) {
            return "no-title";
        }
        Matcher m = TITLE_PATTERN.matcher(html);
        if (!m.find()) {
            return "no-title";
        }
        return m.group(1).replaceAll("\\s+", " ").trim();
    }

    private static void printSummary(Queue<TaskResult> results) {
        long total = results.size();
        long success = results.stream().filter(r -> r.statusCode > 0).count();
        long failed = total - success;
        double avgMs = results.stream().mapToLong(r -> r.elapsedMs).average().orElse(0);

        System.out.println("\nСводка:");
        System.out.println("- всего обработано задач: " + total);
        System.out.println("- успешных: " + success);
        System.out.println("- с ошибкой: " + failed);
        System.out.printf("- среднее время обработки: %.2f ms%n", avgMs);

        results.stream().limit(5).forEach(r -> System.out.println(
            "  task=" + r.taskId +
            " status=" + r.statusCode +
            " time=" + r.elapsedMs + "ms" +
            " title=" + r.title +
            " err=" + r.error
        ));
    }

    private static void log(String message) {
        System.out.printf("[%s][%s] %s%n", LocalTime.now().withNano(0), Thread.currentThread().getName(), message);
    }

    private record UrlTask(int id, String url) {
    }

    private record TaskResult(int taskId, String url, int statusCode, long elapsedMs, String title, String error) {
    }
}
