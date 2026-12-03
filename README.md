## инструкции
```sh
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
```
накат
```sh
make migrate
```
запуск
```sh
в .env дописать (значения при желании можно менять)
HTTP_READ_TIMEOUT=5s
HTTP_READ_HEADER_TIMEOUT=2s
HTTP_WRITE_TIMEOUT=10s
HTTP_IDLE_TIMEOUT=60s
POSITION_CHECK_INTERVAL=30s
POSITION_STALE_AFTER=60s
POSITION_WORKERS=4
POSITION_QUEUE_SIZE=100
PUSH_HTTP_URL=http://localhost:8090
PUSH_REQUEST_TIMEOUT=1s
make run
```

`PUSH_TRANSPORT` выбирает клиента для Push Service: `http` (по умолчанию) или `grpc`.
Для `grpc` укажите `PUSH_GRPC_ADDR` вместо `PUSH_HTTP_URL`.

## Kafka

Метрики:

- `messaging.publish.duration` — длительность отправки в топик, атрибут
  `messaging.destination.name`;
- `tripgo.events.published` — опубликованные события, атрибуты `event_type` и
  `result` (`ok` или `error`);
- `tripgo.commands.consumed` — результат обработки команды: `ok`, `duplicate`
  или `dlq`;
- `tripgo.consumer.lag` — lag consumer-а

Рост lag означает, что consumer не успевает за топиком; `dlq` показывает
сообщения, которые не удалось обработать, а `error` у событий — потерю события
до внедрения transactional outbox.

Пример команды (ключ `driver_id` <- порядок событий по водителю важен)

```json
{
  "command_id": "3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73",
  "user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
  "start_point": { "latitude": 59.9398, "longitude": 30.3146 },
  "end_point": { "latitude": 59.9290, "longitude": 30.3626 },
  "price": 1450,
  "issued_at": "2026-08-24T12:00:00Z"
}
```


убить
```sh
make kill
```

тесты
```sh
make test
```

Интеграционные тесты репозитория запускаются отдельно:
```sh
make test-integration
```

Докер
```sh
docker build -t trip-service:latest .
docker run -d --env-file .env -p 8080:8080 trip-service
```

## вопросы

### Как работает менеджер транзакций?
Менеджер стартует транзакцию, pgx.Tx отправляется в контекст, репы будут просить executor через ExecutorFromContext - когда мы в транзакции это транзакция, иначе пул

уровень изоляции - Read Commited -> BeginTx(txCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
### Что будет при двух одновременных finish?
Там UPDATE ... WHERE id = $1 AND status = 'active' и поэтому всё круто

### Зачем /ready отдельно от /health и почему /health не ходит в базу
Health - алё а в этой поде что-то живое есть, что нам может ответить

Ready - ты точно не отдашь фигню, если данные будут валидные / ты готов обрабатывать запрос. Без пинга БД не можем гарантировать, что всё будет ок и на всё не прилетит 500

## Переменные
HTTP_ADDR=:8080 ибо нефиг

LOG_LEVEL=info debug отключаем, мы в проде

SHUTDOWN_TIMEOUT=10s логично

DATABASE_URL=postgres://tripgo:tripgo@localhost:21032/tripgo?sslmode=disable ну урла

DATABASE_MAX_CONNS=10 подбирается эмпирически

DATABASE_MIN_CONNS=2 туда же

DATABASE_MAX_CONN_LIFETIME=30m и это тоже

DATABASE_CONNECT_TIMEOUT=5s ...

DATABASE_QUERY_TIMEOUT=3s ...


## Что сделано в лабе 

Все что было в основном условии + Idempotency key (к нему докинул еще TTL по приколу)


## Опрос устаревших поездок

При запуске сервиса тикер периодически выбирает из PostgreSQL активные поездки,
у которых время последней координаты (или `started_at`, если координат ещё не
было) старше `POSITION_STALE_AFTER`. Найденные поездки попадают в
ограниченную очередь; фиксированное число воркеров отправляет в Push Service
команду `REQUEST_POSITION`. Повторная постановка одной поездки дедуплицируется,
а поступившая координата отменяет ожидающую задачу.


схема:
![img.png](img.png)


### что произойдёт при исчерпании очереди?

Дропнем задачу которая хочет в очередь, запишем в метрику tripgo.stale_checks{result="dropped" (логичное действие, чтобы мониторить насколько часто такое случается и потенциально настраивать алерты)

Следующий тик снова попытается подобрать


### Shutdown

Сначала HTTP, затем сканер, затем воркеры

воркеры обрабатывают очередь в пределах `SHUTDOWN_TIMEOUT`.

воркеров нельзя раньше сканера, очередь будет заполняться но не будет чиститься воркерами, HTTP и любую внешнюю доступность всегда дропаем первой
