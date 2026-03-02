package ru.utmn.ermakov.multithread2;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class Multithread2Application {
    public static void main(String[] args) throws InterruptedException {
        String mode = args.length > 0 ? args[0] : "demo";
        if ("deadlock-hang".equals(mode)) {
            runDeadlockHangMode();
            return;
        }

        System.out.println("=== Лабораторная: Deadlock, Livelock, Starvation ===\n");

        DeadlockResult deadlock = runDeadlockDemoWithDetection();
        boolean deadlockPrevented = runDeadlockPreventionDemo();

        LivelockResult livelock = runLivelockDemo();
        boolean livelockPrevented = runLivelockPreventionDemo();

        StarvationResult starvation = runStarvationDemo();

        printDeadlock(deadlock, deadlockPrevented);
        printLivelock(livelock, livelockPrevented);
        printStarvation(starvation);
    }

    // Режим для внешней диагностики jstack: процесс зависает на deadlock.
    private static void runDeadlockHangMode() throws InterruptedException {
        Object resourceA = new Object();
        Object resourceB = new Object();

        Thread t1 = new Thread(() -> {
            synchronized (resourceA) {
                sleepQuietly(200);
                synchronized (resourceB) {
                    System.out.println("t1 acquired both resources");
                }
            }
        }, "deadlock-thread-1");

        Thread t2 = new Thread(() -> {
            synchronized (resourceB) {
                sleepQuietly(200);
                synchronized (resourceA) {
                    System.out.println("t2 acquired both resources");
                }
            }
        }, "deadlock-thread-2");

        long pid = ProcessHandle.current().pid();
        System.out.println("DEADLOCK_PID=" + pid);
        t1.start();
        t2.start();

        t1.join();
        t2.join();
    }

    private static DeadlockResult runDeadlockDemoWithDetection() throws InterruptedException {
        Object resourceA = new Object();
        Object resourceB = new Object();

        Thread t1 = new Thread(() -> {
            synchronized (resourceA) {
                sleepQuietly(120);
                synchronized (resourceB) {
                    // unreachable
                }
            }
        }, "deadlock-demo-1");

        Thread t2 = new Thread(() -> {
            synchronized (resourceB) {
                sleepQuietly(120);
                synchronized (resourceA) {
                    // unreachable
                }
            }
        }, "deadlock-demo-2");

        // Потоки-демоны позволяют завершить программу даже при deadlock.
        t1.setDaemon(true);
        t2.setDaemon(true);
        t1.start();
        t2.start();

        Thread.sleep(400);
        ThreadMXBean mxBean = ManagementFactory.getThreadMXBean();
        long[] deadlockedIds = mxBean.findDeadlockedThreads();

        List<String> blockedThreads = new ArrayList<>();
        if (deadlockedIds != null) {
            ThreadInfo[] infos = mxBean.getThreadInfo(deadlockedIds);
            for (ThreadInfo info : infos) {
                blockedThreads.add(info.getThreadName() + " | state=" + info.getThreadState());
            }
        }
        return new DeadlockResult(deadlockedIds != null, blockedThreads);
    }

    // Предотвращение deadlock: единый порядок захвата ресурсов.
    private static boolean runDeadlockPreventionDemo() throws InterruptedException {
        OrderedResource a = new OrderedResource(1);
        OrderedResource b = new OrderedResource(2);
        AtomicInteger completed = new AtomicInteger(0);

        Thread t1 = new Thread(() -> lockInOrder(a, b, completed), "ordered-lock-1");
        Thread t2 = new Thread(() -> lockInOrder(b, a, completed), "ordered-lock-2");

        t1.start();
        t2.start();
        t1.join();
        t2.join();

        return completed.get() == 2;
    }

    private static void lockInOrder(OrderedResource r1, OrderedResource r2, AtomicInteger completed) {
        OrderedResource first = r1.id < r2.id ? r1 : r2;
        OrderedResource second = r1.id < r2.id ? r2 : r1;
        synchronized (first.monitor) {
            sleepQuietly(20);
            synchronized (second.monitor) {
                completed.incrementAndGet();
            }
        }
    }

    private static LivelockResult runLivelockDemo() throws InterruptedException {
        AtomicBoolean wantsA = new AtomicBoolean(false);
        AtomicBoolean wantsB = new AtomicBoolean(false);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger progress = new AtomicInteger(0);
        AtomicInteger retries = new AtomicInteger(0);

        Thread t1 = new Thread(() -> livelockWorker(wantsA, wantsB, start, retries), "livelock-1");
        Thread t2 = new Thread(() -> livelockWorker(wantsB, wantsA, start, retries), "livelock-2");
        t1.start();
        t2.start();
        start.countDown();
        t1.join();
        t2.join();

        // В этой модели оба потока постоянно "уступают" и не продвигают работу.
        return new LivelockResult(progress.get(), retries.get());
    }

    // Непродуктивная вежливость: поток видит, что другой тоже хочет ресурс, и отступает.
    private static void livelockWorker(AtomicBoolean mine, AtomicBoolean other, CountDownLatch start, AtomicInteger retries) {
        try {
            start.await();
            for (int i = 0; i < 10_000; i++) {
                mine.set(true);
                if (other.get()) {
                    retries.incrementAndGet();
                    mine.set(false);
                    Thread.yield();
                }
                mine.set(false);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // Предотвращение livelock: рандомный backoff + ограничение попыток.
    private static boolean runLivelockPreventionDemo() throws InterruptedException {
        ReentrantLock lockA = new ReentrantLock();
        ReentrantLock lockB = new ReentrantLock();
        AtomicBoolean done = new AtomicBoolean(false);

        Thread t1 = new Thread(() -> livelockResolvedWorker(lockA, lockB, done), "livelock-fixed-1");
        Thread t2 = new Thread(() -> livelockResolvedWorker(lockB, lockA, done), "livelock-fixed-2");
        t1.start();
        t2.start();
        t1.join();
        t2.join();

        return done.get();
    }

    private static void livelockResolvedWorker(ReentrantLock first, ReentrantLock second, AtomicBoolean done) {
        while (!done.get()) {
            boolean firstLocked = false;
            boolean secondLocked = false;
            try {
                firstLocked = first.tryLock(1, TimeUnit.MILLISECONDS);
                if (!firstLocked) {
                    backoff();
                    continue;
                }

                secondLocked = second.tryLock(1, TimeUnit.MILLISECONDS);
                if (!secondLocked) {
                    backoff();
                    continue;
                }

                done.compareAndSet(false, true);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                if (secondLocked) {
                    second.unlock();
                }
                if (firstLocked) {
                    first.unlock();
                }
            }
        }
    }

    private static void backoff() {
        sleepQuietly(ThreadLocalRandom.current().nextInt(1, 4));
    }

    private static StarvationResult runStarvationDemo() throws InterruptedException {
        long starvingVictim = runStarvationPriorityScenario();
        long balancedVictim = runStarvationBalancedScenario();
        return new StarvationResult(starvingVictim, balancedVictim);
    }

    // Некорректная политика: высокий приоритет постоянно вытесняет низкий.
    private static long runStarvationPriorityScenario() throws InterruptedException {
        PriorityResource resource = new PriorityResource(false);
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicInteger victimAcquires = new AtomicInteger(0);
        List<Thread> threads = new ArrayList<>();

        for (int i = 0; i < 3; i++) {
            Thread high = new Thread(() -> {
                while (running.get()) {
                    try (ResourceTicket ignored = resource.acquireHigh()) {
                        busyWork(200);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }, "starving-high-" + (i + 1));
            threads.add(high);
            high.start();
        }

        Thread victim = new Thread(() -> {
            long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(900);
            while (System.nanoTime() < end) {
                try (ResourceTicket ignored = resource.acquireLow()) {
                    if (ignored == null) {
                        continue;
                    }
                    victimAcquires.incrementAndGet();
                    busyWork(40);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }, "starving-victim");

        victim.start();
        victim.join();
        running.set(false);
        for (Thread thread : threads) {
            thread.join();
        }

        return victimAcquires.get();
    }

    // Предотвращение starvation: балансируем доступ и периодически даем ход low-потоку.
    private static long runStarvationBalancedScenario() throws InterruptedException {
        PriorityResource resource = new PriorityResource(true);
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicInteger victimAcquires = new AtomicInteger(0);
        List<Thread> threads = new ArrayList<>();

        for (int i = 0; i < 3; i++) {
            Thread high = new Thread(() -> {
                while (running.get()) {
                    try (ResourceTicket ignored = resource.acquireHigh()) {
                        busyWork(200);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }, "balanced-high-" + (i + 1));
            threads.add(high);
            high.start();
        }

        Thread victim = new Thread(() -> {
            long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(900);
            while (System.nanoTime() < end) {
                try (ResourceTicket ignored = resource.acquireLow()) {
                    if (ignored == null) {
                        continue;
                    }
                    victimAcquires.incrementAndGet();
                    busyWork(40);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }, "balanced-victim");

        victim.start();
        victim.join();
        running.set(false);
        for (Thread thread : threads) {
            thread.join();
        }

        return victimAcquires.get();
    }

    private static void busyWork(int cycles) {
        for (int i = 0; i < cycles; i++) {
            Math.sqrt(i * 31.0);
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void printDeadlock(DeadlockResult deadlock, boolean deadlockPrevented) {
        System.out.println("=== 1) Deadlock ===");
        System.out.println("Deadlock обнаружен: " + deadlock.detected);
        if (!deadlock.blockedThreads.isEmpty()) {
            System.out.println("Потоки в deadlock:");
            for (String line : deadlock.blockedThreads) {
                System.out.println("- " + line);
            }
        }
        System.out.println("Предотвращение deadlock (упорядоченные блокировки): " + deadlockPrevented);
        System.out.println();
    }

    private static void printLivelock(LivelockResult livelock, boolean livelockPrevented) {
        System.out.println("=== 2) Livelock ===");
        System.out.println("Прогресс без предотвращения (успешных критических секций): " + livelock.progress);
        System.out.println("Число повторных попыток: " + livelock.retries);
        System.out.println("Предотвращение livelock (backoff + timeout): " + livelockPrevented);
        System.out.println();
    }

    private static void printStarvation(StarvationResult starvation) {
        System.out.println("=== 3) Starvation ===");
        System.out.println("Захватов ресурса жертвой (с приоритетом high, starvation): " + starvation.starvingVictimAcquires);
        System.out.println("Захватов ресурса жертвой (с балансировкой доступа): " + starvation.balancedVictimAcquires);
        System.out.println("Балансировка устраняет starvation: " + (starvation.balancedVictimAcquires > starvation.starvingVictimAcquires));
        System.out.println();
    }

    private static final class PriorityResource {
        private final Object monitor = new Object();
        private final boolean balanced;
        private boolean inUse = false;
        private int waitingHigh = 0;
        private int waitingLow = 0;
        private boolean lowTurn = false;

        private PriorityResource(boolean balanced) {
            this.balanced = balanced;
        }

        private ResourceTicket acquireHigh() throws InterruptedException {
            synchronized (monitor) {
                waitingHigh++;
                try {
                    while (inUse || (balanced && lowTurn && waitingLow > 0)) {
                        monitor.wait();
                    }
                    inUse = true;
                    return () -> release(true);
                } finally {
                    waitingHigh--;
                }
            }
        }

        private ResourceTicket acquireLow() throws InterruptedException {
            synchronized (monitor) {
                waitingLow++;
                try {
                    while (inUse || (!balanced && waitingHigh > 0) || (balanced && !lowTurn && waitingHigh > 0)) {
                        monitor.wait(1);
                        if (!balanced && waitingHigh > 0) {
                            return null;
                        }
                    }
                    inUse = true;
                    return () -> release(false);
                } finally {
                    waitingLow--;
                }
            }
        }

        private void release(boolean fromHigh) {
            synchronized (monitor) {
                inUse = false;
                if (balanced) {
                    lowTurn = fromHigh;
                } else {
                    lowTurn = false;
                }
                monitor.notifyAll();
            }
        }
    }

    @FunctionalInterface
    private interface ResourceTicket extends AutoCloseable {
        @Override
        void close();
    }

    private static final class OrderedResource {
        private final int id;
        private final Object monitor = new Object();

        private OrderedResource(int id) {
            this.id = id;
        }
    }

    private record DeadlockResult(boolean detected, List<String> blockedThreads) {
    }

    private record LivelockResult(int progress, int retries) {
    }

    private record StarvationResult(long starvingVictimAcquires, long balancedVictimAcquires) {
    }
}
