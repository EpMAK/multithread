package ru.utmn.ermakov.multithread2;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class Multithread2Application {
    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Лабораторная: многопоточная система событий и кэширования ===");

        EventProcessingSystem system = new EventProcessingSystem(4, 5_000);
        try {
            system.start();

            // Имитируем входной поток событий пользователей.
            List<String> users = List.of("u-101", "u-102", "u-103", "u-104", "u-105", "u-106");
            for (int i = 0; i < 120; i++) {
                String userId = users.get(ThreadLocalRandom.current().nextInt(users.size()));
                String type = switch (ThreadLocalRandom.current().nextInt(4)) {
                    case 0 -> "LOGIN";
                    case 1 -> "CLICK";
                    case 2 -> "VIEW";
                    default -> "PURCHASE";
                };
                system.publish(new UserEvent("ev-" + i, userId, type, Instant.now().toEpochMilli()));
                Thread.sleep(ThreadLocalRandom.current().nextInt(8, 20));
            }

            // Даём времени обработчикам завершить очередь.
            Thread.sleep(1800);
            system.printSummary();
        } finally {
            system.stop();
        }
    }

    static final class EventProcessingSystem {
        private static final UserEvent POISON = new UserEvent("POISON", "-", "STOP", -1);

        private final BlockingQueue<UserEvent> queue = new LinkedBlockingQueue<>();
        private final Map<String, UserState> cache = new ConcurrentHashMap<>();
        private final CopyOnWriteArrayList<EventListener> listeners = new CopyOnWriteArrayList<>();

        private final ExecutorService consumers;
        private final ScheduledExecutorService maintenance;
        private final int consumersCount;
        private final long ttlMillis;

        private final AtomicInteger processedCount = new AtomicInteger(0);
        private final AtomicBoolean started = new AtomicBoolean(false);

        EventProcessingSystem(int consumersCount, long ttlMillis) {
            this.consumersCount = consumersCount;
            this.ttlMillis = ttlMillis;
            this.consumers = Executors.newFixedThreadPool(consumersCount, new NamedThreadFactory("event-consumer-"));
            this.maintenance = Executors.newSingleThreadScheduledExecutor(new NamedThreadFactory("event-maintenance-"));

            // Подписчики на события: лог + счётчик типов.
            EventTypeCounter counter = new EventTypeCounter();
            this.listeners.add(new LoggingListener());
            this.listeners.add(counter);
            this.listeners.add((event, state) -> {
                if ("PURCHASE".equals(event.type())) {
                    state.purchaseCount.incrementAndGet();
                }
            });
        }

        void start() {
            if (!started.compareAndSet(false, true)) {
                return;
            }

            for (int i = 0; i < consumersCount; i++) {
                consumers.submit(this::consumeLoop);
            }

            // Периодическая очистка кэша по TTL.
            maintenance.scheduleAtFixedRate(this::cleanupExpired, 1, 1, TimeUnit.SECONDS);
        }

        void publish(UserEvent event) {
            if (!started.get()) {
                throw new IllegalStateException("System not started");
            }
            queue.offer(event);
        }

        void stop() {
            if (!started.compareAndSet(true, false)) {
                return;
            }

            for (int i = 0; i < consumersCount; i++) {
                queue.offer(POISON);
            }

            shutdown(consumers, "consumers");
            shutdown(maintenance, "maintenance");
        }

        void printSummary() {
            System.out.println("\nСводка:");
            System.out.println("- обработано событий: " + processedCount.get());
            System.out.println("- элементов в кэше: " + cache.size());

            int totalPurchases = cache.values().stream().mapToInt(s -> s.purchaseCount.get()).sum();
            int totalEventsInCache = cache.values().stream().mapToInt(s -> s.totalEvents.get()).sum();
            System.out.println("- суммарно PURCHASE в кэше: " + totalPurchases);
            System.out.println("- суммарно событий в кэше: " + totalEventsInCache);

            cache.entrySet().stream().limit(5).forEach(entry -> {
                UserState s = entry.getValue();
                System.out.println("  user=" + entry.getKey()
                    + " events=" + s.totalEvents.get()
                    + " purchases=" + s.purchaseCount.get()
                    + " lastType=" + s.lastEventType);
            });
        }

        private void consumeLoop() {
            try {
                while (true) {
                    UserEvent event = queue.take();
                    if (event == POISON) {
                        return;
                    }

                    UserState state = cache.computeIfAbsent(event.userId(), id -> new UserState());
                    state.totalEvents.incrementAndGet();
                    state.lastEventType = event.type();
                    state.lastUpdatedAt = System.currentTimeMillis();

                    for (EventListener listener : listeners) {
                        listener.onEvent(event, state);
                    }

                    processedCount.incrementAndGet();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private void cleanupExpired() {
            long now = System.currentTimeMillis();
            int before = cache.size();
            cache.entrySet().removeIf(entry -> (now - entry.getValue().lastUpdatedAt) > ttlMillis);
            int after = cache.size();
            if (before != after) {
                System.out.println("[maintenance] cleaned=" + (before - after) + ", cacheSize=" + after);
            }
        }

        private static void shutdown(ExecutorService executor, String name) {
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
    }

    @FunctionalInterface
    interface EventListener {
        void onEvent(UserEvent event, UserState state);
    }

    static final class LoggingListener implements EventListener {
        @Override
        public void onEvent(UserEvent event, UserState state) {
            if (ThreadLocalRandom.current().nextInt(100) < 8) {
                System.out.printf("[log][%s] user=%s type=%s total=%d%n",
                    Thread.currentThread().getName(),
                    event.userId(),
                    event.type(),
                    state.totalEvents.get());
            }
        }
    }

    static final class EventTypeCounter implements EventListener {
        private final Map<String, AtomicInteger> counts = new ConcurrentHashMap<>();

        @Override
        public void onEvent(UserEvent event, UserState state) {
            counts.computeIfAbsent(event.type(), t -> new AtomicInteger(0)).incrementAndGet();
        }
    }

    static final class UserState {
        private final AtomicInteger totalEvents = new AtomicInteger(0);
        private final AtomicInteger purchaseCount = new AtomicInteger(0);
        private volatile String lastEventType = "-";
        private volatile long lastUpdatedAt = System.currentTimeMillis();
    }

    record UserEvent(String eventId, String userId, String type, long createdAtMs) {
    }

    static final class NamedThreadFactory implements ThreadFactory {
        private final String prefix;
        private final AtomicInteger seq = new AtomicInteger(1);

        NamedThreadFactory(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public Thread newThread(Runnable r) {
            Thread thread = new Thread(r, prefix + seq.getAndIncrement());
            thread.setDaemon(false);
            return thread;
        }
    }
}
