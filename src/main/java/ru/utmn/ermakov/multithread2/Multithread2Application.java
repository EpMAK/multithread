package ru.utmn.ermakov.multithread2;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

public class Multithread2Application {
    private static final int PRODUCER_THREADS = 4;
    private static final int CONSUMER_THREADS = 3;
    private static final int ITEMS_PER_PRODUCER = 80_000;
    private static final int UNIQUE_KEY_BOUND = 180_000;

    private static final int ACCOUNTS_COUNT = 20;
    private static final int INITIAL_BALANCE = 100_000;
    private static final int TRANSFER_THREADS = 8;
    private static final int TRANSFERS_PER_THREAD = 120_000;

    public static void main(String[] args) {
        try {
            System.out.println("=== Лабораторная: DataCollector и банковские переводы ===\n");
            DataCollectorResult collectorResult = runDataCollectorScenario();
            printCollectorResult(collectorResult);

            TransferRun unsafeRun = runTransferBenchmark(false);
            TransferRun safeRun = runTransferBenchmark(true);
            printTransferResults(unsafeRun, safeRun);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Главный поток прерван", e);
        }
    }

    private static DataCollectorResult runDataCollectorScenario() throws InterruptedException {
        DataCollector collector = new DataCollector();
        List<Thread> consumers = new ArrayList<>();
        List<Thread> producers = new ArrayList<>();

        for (int i = 0; i < CONSUMER_THREADS; i++) {
            Thread consumer = new Thread(() -> {
                try {
                    while (true) {
                        Item item = collector.waitForNextItem();
                        if (item == null) {
                            return;
                        }
                        // Имитация чтения/обработки данных.
                        consume(item);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "consumer-" + (i + 1));
            consumers.add(consumer);
            consumer.start();
        }

        for (int i = 0; i < PRODUCER_THREADS; i++) {
            int producerIndex = i;
            Thread producer = new Thread(() -> {
                Random random = new Random(20260302L + producerIndex);
                for (int n = 0; n < ITEMS_PER_PRODUCER; n++) {
                    String key = "key-" + random.nextInt(UNIQUE_KEY_BOUND);
                    Item item = new Item(key, random.nextInt(10_000));
                    collector.collectItem(item);
                }
            }, "producer-" + (i + 1));
            producers.add(producer);
            producer.start();
        }

        for (Thread producer : producers) {
            producer.join();
        }
        collector.markProducersFinished();

        for (Thread consumer : consumers) {
            consumer.join();
        }

        int totalProduced = PRODUCER_THREADS * ITEMS_PER_PRODUCER;
        return new DataCollectorResult(
            totalProduced,
            collector.getProcessedCount(),
            collector.getStoredItemsCount(),
            collector.getUniqueKeysCount()
        );
    }

    private static void consume(Item item) {
        int ignored = item.payload() * 2;
        if (ignored < 0) {
            throw new IllegalStateException("Недостижимая ветка");
        }
    }

    private static TransferRun runTransferBenchmark(boolean synchronizedMode) throws InterruptedException {
        List<BankAccount> accounts = new ArrayList<>();
        for (int i = 0; i < ACCOUNTS_COUNT; i++) {
            accounts.add(new BankAccount(i, INITIAL_BALANCE));
        }

        List<Thread> workers = new ArrayList<>();
        long start = System.nanoTime();
        for (int i = 0; i < TRANSFER_THREADS; i++) {
            Thread worker = new Thread(() -> runTransfers(accounts, synchronizedMode), (synchronizedMode ? "safe" : "unsafe") + "-worker-" + (i + 1));
            workers.add(worker);
            worker.start();
        }

        for (Thread worker : workers) {
            worker.join();
        }
        long elapsed = System.nanoTime() - start;

        long total = 0L;
        long minBalance = Long.MAX_VALUE;
        for (BankAccount account : accounts) {
            long balance = synchronizedMode ? account.getBalanceSafely() : account.balance;
            total += balance;
            minBalance = Math.min(minBalance, balance);
        }

        long expectedTotal = (long) ACCOUNTS_COUNT * INITIAL_BALANCE;
        return new TransferRun(
            synchronizedMode ? "synchronized transfer (safe)" : "unsynchronized transfer (unsafe)",
            elapsed,
            expectedTotal,
            total,
            minBalance
        );
    }

    private static void runTransfers(List<BankAccount> accounts, boolean synchronizedMode) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        for (int i = 0; i < TRANSFERS_PER_THREAD; i++) {
            int fromIdx = random.nextInt(accounts.size());
            int toIdx = random.nextInt(accounts.size());
            if (fromIdx == toIdx) {
                continue;
            }
            int amount = random.nextInt(1, 100);
            BankAccount from = accounts.get(fromIdx);
            BankAccount to = accounts.get(toIdx);
            if (synchronizedMode) {
                transferWithOrder(from, to, amount);
            } else {
                transferWithoutSync(from, to, amount);
            }
        }
    }

    // Некорректный пример: гонки данных и возможная потеря обновлений.
    private static void transferWithoutSync(BankAccount from, BankAccount to, int amount) {
        if (from.balance >= amount) {
            from.balance -= amount;
            to.balance += amount;
        }
    }

    // Корректный пример: единый порядок захвата блокировок предотвращает deadlock.
    private static void transferWithOrder(BankAccount from, BankAccount to, int amount) {
        BankAccount first = from.id < to.id ? from : to;
        BankAccount second = from.id < to.id ? to : from;
        synchronized (first) {
            synchronized (second) {
                if (from.balance >= amount) {
                    from.balance -= amount;
                    to.balance += amount;
                }
            }
        }
    }

    private static void printCollectorResult(DataCollectorResult result) {
        System.out.println("=== DataCollector ===");
        System.out.println("Всего попыток добавить элементов: " + result.totalProduced);
        System.out.println("Успешно обработано уникальных: " + result.processedCount);
        System.out.println("Сохранено в списке: " + result.storedItemsCount);
        System.out.println("Уникальных ключей в наборе: " + result.uniqueKeysCount);
        System.out.println("Проверка processedCount == storedItemsCount: " + (result.processedCount == result.storedItemsCount));
        System.out.println();
    }

    private static void printTransferResults(TransferRun unsafeRun, TransferRun safeRun) {
        System.out.println("=== Нагрузочный тест переводов ===");
        printRun(unsafeRun);
        printRun(safeRun);

        double unsafeMs = unsafeRun.elapsedNs / 1_000_000.0;
        double safeMs = safeRun.elapsedNs / 1_000_000.0;
        double ratio = safeMs / unsafeMs;
        System.out.printf("Замедление безопасной версии относительно unsafe: %.2fx%n", ratio);
    }

    private static void printRun(TransferRun run) {
        System.out.println("[" + run.label + "]");
        System.out.printf("Время: %.3f мс%n", run.elapsedNs / 1_000_000.0);
        System.out.println("Ожидаемая сумма по всем счетам: " + run.expectedTotal);
        System.out.println("Фактическая сумма по всем счетам: " + run.actualTotal);
        System.out.println("Минимальный баланс после теста: " + run.minBalance);
        System.out.println("Корректность суммы: " + (run.expectedTotal == run.actualTotal));
        System.out.println();
    }

    private record Item(String key, int payload) {
    }

    // Потокобезопасный сборщик: synchronized + wait/notifyAll.
    private static final class DataCollector {
        private final List<Item> items = new ArrayList<>();
        private final Set<String> processedKeys = new HashSet<>();
        private int readCursor = 0;
        private int processedCount = 0;
        private boolean producersFinished = false;

        public synchronized void collectItem(Item item) {
            if (isAlreadyProcessed(item.key)) {
                return;
            }
            items.add(item);
            processedKeys.add(item.key);
            incrementProcessed();
            // Для поступления одного нового элемента достаточно разбудить один ожидающий поток.
            notify();
        }

        public synchronized void incrementProcessed() {
            processedCount++;
        }

        public synchronized boolean isAlreadyProcessed(String key) {
            return processedKeys.contains(key);
        }

        public synchronized Item waitForNextItem() throws InterruptedException {
            while (readCursor >= items.size() && !producersFinished) {
                wait();
            }
            if (readCursor < items.size()) {
                Item next = items.get(readCursor);
                readCursor++;
                return next;
            }
            return null;
        }

        public synchronized void markProducersFinished() {
            producersFinished = true;
            // При завершении продюсеров будим всех, чтобы никто не остался в wait().
            notifyAll();
        }

        public synchronized int getProcessedCount() {
            return processedCount;
        }

        public synchronized int getStoredItemsCount() {
            return items.size();
        }

        public synchronized int getUniqueKeysCount() {
            return processedKeys.size();
        }
    }

    private static final class BankAccount {
        private final int id;
        private long balance;

        private BankAccount(int id, long balance) {
            this.id = id;
            this.balance = balance;
        }

        private synchronized long getBalanceSafely() {
            return balance;
        }
    }

    private record DataCollectorResult(int totalProduced, int processedCount, int storedItemsCount, int uniqueKeysCount) {
    }

    private record TransferRun(String label, long elapsedNs, long expectedTotal, long actualTotal, long minBalance) {
    }
}
