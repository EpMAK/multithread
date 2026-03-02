# Лабораторная работа: асинхронные HTTP-запросы через `ThreadPoolExecutor`

## 1. Этапы выполнения задания

1. Подготовлен список из 20 URL (по умолчанию `jsonplaceholder.typicode.com`).
2. Реализован собственный `ThreadPoolExecutor`, настроенный вручную:
   - `corePoolSize = 4`
   - `maximumPoolSize = 8`
   - `keepAliveTime = 30s`
   - `queue = LinkedBlockingQueue(100)`
   - `RejectedExecutionHandler = CallerRunsPolicy`
   - кастомный `ThreadFactory` с именами `http-worker-*`.
3. Создан `HttpClient`, который использует именно этот executor.
4. Для каждого URL отправлен асинхронный запрос (`sendAsync`) с таймаутом.
5. Собраны результаты по каждому запросу:
   - статус-код
   - время ответа (ms)
   - текст ошибки (если была)
6. Выведена итоговая сводка: количество успешных/ошибочных, среднее время, самый быстрый и самый медленный запрос.

## 2. Промежуточные результаты (фактический запуск)

Команда: `./gradlew run`

```text
=== Асинхронные HTTP-запросы через ThreadPoolExecutor ===
URL в обработке: 20
Конфигурация пула:
- corePoolSize: 4
- maximumPoolSize: 8
- keepAliveTime(sec): 30
- queueCapacity: 100
- rejectionPolicy: CallerRunsPolicy

Сводка:
- всего запросов: 20
- успешных: 20
- с ошибкой: 0
- среднее время: 538.15 ms
- самый быстрый: https://jsonplaceholder.typicode.com/comments/5 (356 ms)
- самый медленный: https://jsonplaceholder.typicode.com/posts/6 (797 ms)
```

Примечание: время ответа зависит от сети и внешнего API, поэтому при повторном запуске значения будут отличаться.

## 3. Краткое объяснение реализации

- Асинхронность реализована через `HttpClient.sendAsync(...)` и `CompletableFuture`.
- Управление потоками выполнено через вручную настроенный `ThreadPoolExecutor`.
- Обработка ошибок сделана через `.handle(...)`, поэтому даже при ошибках отдельных URL программа корректно завершает сбор сводки.
- Завершение пула выполнено корректно (`shutdown + awaitTermination + shutdownNow` при необходимости).

## Запуск

```bash
./gradlew run
```

Можно передать свой список URL аргументами:

```bash
./gradlew run --args='https://example.com https://httpbin.org/get'
```

## Чек-лист самопроверки

- [x] Реализовано приложение, принимающее список URL-адресов.
- [x] Отправляются асинхронные HTTP-запросы ко всем URL с использованием собственного `ThreadPoolExecutor`.
- [x] `ThreadPoolExecutor` настроен вручную.
- [x] Собираются результаты (статус-коды и время ответа) и выводится сводка.
- [x] В отчёте приведено краткое описание каждого этапа задания.
