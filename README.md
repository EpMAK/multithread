# Лабораторная работа: Deadlock, Livelock, Starvation

## 1. Этапы выполнения задания

1. Реализован deadlock из двух потоков и двух ресурсов:
   - поток 1: `resourceA -> resourceB`;
   - поток 2: `resourceB -> resourceA`.
2. Добавлен режим `deadlock-hang`, в котором процесс действительно зависает для внешней диагностики.
3. Снят дамп потоков командой `jstack <pid>` и проанализирован блок `Found one Java-level deadlock`.
4. Смоделирован livelock: два потока активно уступают друг другу, но не делают полезной работы.
5. Смоделирован starvation: при приоритетной политике низкоприоритетный поток почти не получает ресурс.
6. Реализованы предотвращения:
   - deadlock: упорядоченная аллокация ресурсов;
   - livelock: timeout + random backoff;
   - starvation: балансировка доступа к ресурсу.

## 2. Промежуточные результаты (`./gradlew run`)

```text
=== 1) Deadlock ===
Deadlock обнаружен: true
Потоки в deadlock:
- deadlock-demo-1 | state=BLOCKED
- deadlock-demo-2 | state=BLOCKED
Предотвращение deadlock (упорядоченные блокировки): true

=== 2) Livelock ===
Прогресс без предотвращения (успешных критических секций): 0
Число повторных попыток: 5
Предотвращение livelock (backoff + timeout): true

=== 3) Starvation ===
Захватов ресурса жертвой (с приоритетом high, starvation): 485
Захватов ресурса жертвой (с балансировкой доступа): 15375
Балансировка устраняет starvation: true
```

## 3. Диагностика deadlock через `jstack`

### Как воспроизводилось

1. Запуск зависающего режима:
```bash
./gradlew run --args='deadlock-hang'
```
2. Программа вывела PID:
```text
DEADLOCK_PID=47078
```
3. Снятие дампа:
```bash
jstack 47078 > /tmp/deadlock_jstack.txt
```

### Фрагменты из дампа

```text
"deadlock-thread-1" ... waiting for monitor entry
- waiting to lock <0x0000000310625550> (a java.lang.Object)
- locked <0x0000000310625540> (a java.lang.Object)

"deadlock-thread-2" ... waiting for monitor entry
- waiting to lock <0x0000000310625540> (a java.lang.Object)
- locked <0x0000000310625550> (a java.lang.Object)

Found one Java-level deadlock:
"deadlock-thread-1": waiting ... held by "deadlock-thread-2"
"deadlock-thread-2": waiting ... held by "deadlock-thread-1"
```

### Объяснение

- `deadlock-thread-1` держит первый монитор и ждёт второй.
- `deadlock-thread-2` держит второй монитор и ждёт первый.
- Получается цикл ожидания, из которого потоки не могут выйти самостоятельно.

## 4. Примеры корректных и некорректных ситуаций

Некорректные:
- Deadlock при противоположном порядке захвата ресурсов.
- Livelock при бесконечной «вежливой» уступке ресурса.
- Starvation при политике абсолютного приоритета для high-потоков.

Корректные:
- Deadlock предотвращён единым порядком захвата (`id`-порядок).
- Livelock устранён через `tryLock(timeout)` и случайный backoff.
- Starvation уменьшен балансировкой доступа (низкоприоритетный поток получает ресурс регулярно).

## 5. Выводы

- Для deadlock критично соблюдать единый порядок захвата ресурсов.
- Для livelock важно разрывать симметрию поведения потоков (backoff, timeout, ограничение попыток).
- Для starvation нужны справедливые/сбалансированные политики доступа к ресурсу.
- `jstack` даёт прямое подтверждение deadlock и позволяет точно увидеть, кто кого блокирует.

## Запуск

```bash
./gradlew run
```

## Чек-лист самопроверки

- [x] Реализован deadlock с двумя потоками, захватывающими два ресурса в противоположном порядке.
- [x] Использован `jstack` для диагностики deadlock, дамп проанализирован.
- [x] Смоделированы livelock и starvation.
- [x] Реализованы стратегии предотвращения deadlock, livelock и starvation.
- [x] Составлен отчет с описанием каждого этапа выполнения задания.
- [x] Ссылка на отчет подготовлена для прикрепления в личном кабинете.
