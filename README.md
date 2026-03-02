# Демонстрация состояний потоков в Java

## Что сделано

Программа в `Multithread2Application` демонстрирует состояния:
- `NEW`
- `RUNNABLE`
- `WAITING`
- `BLOCKED`
- `TIMED_WAITING`
- `TERMINATED`

Используются 3 потока:
- `Thread-1`: `NEW -> RUNNABLE -> TIMED_WAITING -> RUNNABLE -> TERMINATED`
- `Thread-2`: `NEW -> WAITING -> BLOCKED -> RUNNABLE -> TERMINATED`
- `Thread-3`: `NEW -> BLOCKED -> RUNNABLE -> TERMINATED`

В код добавлен поток-наблюдатель, который выводит смену состояний в консоль при каждом изменении.
Также в `main` добавлены явные подтверждения ключевых состояний `WAITING` и `BLOCKED`.

## Короткий отчет по этапам

1. Созданы 3 рабочих потока с разной логикой (`sleep`, `wait/notify`, конкуренция за `synchronized`-монитор).
2. Добавлен наблюдатель состояний, который печатает переходы только при изменении `Thread.State`.
3. Добавлена управляемая синхронизация (`CountDownLatch`, `waitForState`), чтобы гарантированно увидеть нужные состояния.
4. После завершения потоков выводятся конечные состояния `TERMINATED`.

## Пример вывода в консоли

```text
=== Демонстрация состояний потоков ===

Thread-1 -> NEW
Thread-2 -> NEW
Thread-3 -> NEW
Thread-2 -> WAITING (подтверждено в main)
Thread-3 -> BLOCKED (подтверждено в main)
Thread-1 -> RUNNABLE
Thread-2 -> BLOCKED
Thread-3 -> RUNNABLE
Thread-1 -> TIMED_WAITING
Thread-2 -> RUNNABLE
Thread-3 -> TERMINATED
Thread-2 -> TERMINATED
Thread-1 -> RUNNABLE
Thread-1 -> TERMINATED

=== Демонстрация завершена ===
```

## Запуск

```bash
./gradlew run
```

## Чек-лист самопроверки

- [x] Написана программа, демонстрирующая различные состояния потока.
- [x] Программа содержит не менее трёх потоков.
- [x] Каждый из трёх потоков проходит через разные состояния.
- [x] Изменение состояний потоков отображается в консоли.
