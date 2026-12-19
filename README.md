## инструкции
```sh
tripgoctl cluster start
tripgoctl environment start
# для kafka-exporter
kubectl apply -f deploy/kafka-exporter.yaml
kubectl rollout restart deployment/prometheus -n tripgo-lab-04
kubectl rollout status deployment/prometheus -n tripgo-lab-04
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
BROKER_REQUEST_TIMEOUT=2s

```
и запуск
```sh
make run
```

`PUSH_TRANSPORT` выбирает клиента для Push Service: `http` (по умолчанию) или `grpc`.
Для gRPC установите `PUSH_TRANSPORT=grpc` и укажите `PUSH_GRPC_ADDR` вместо `PUSH_HTTP_URL`.

в задании просили описать почему такое выбрал - идейно лучше иметь 2 варианта, чем один но в жизни ситуацию когда имеем 2 api у одного сервиса представить трудно.
Единственное, что могу придумать - если есть производительный grpc и http для "дебага", если условно на той стороне всё никак не может десериализоваться и хочется понять кто дурак
Но иметь 2 api может идейно создать и проблемы если api одно из двух поменяется, а оно не нужно и придется редачить gateway, которым возможно даже не пользуемся

### Лимитер на Push Service

Сервис использует token bucket: при старте запасе есть PUSH_RATE_LIMIT_BURST
токенов, далее токены пополняются со скоростью PUSH_RATE_LIMIT_RPS. Решения лимитера экспортим в метрику
tripgo.ratelimit.decisions с атрибутом result.

При исчерпании лимита worker ждёт расчётное время до следующего токена и затем
повторно проверяет bucket под mutex. Токен не резервируется за конкретным
вызовом, поэтому при конкуренции ожидание может повториться. Ожидание ограничено
общим дедлайном задачи. Выбрал этот вариант, потому что worker pool выполняет
только запросы позиций, и ждать лимит для текущего запроса здесь приемлемо.

### Retry исходящих вызовов

Push и Kafka используют общий internal/retry. PUSH_RETRY_MAX_ATTEMPTS
считает все попытки вместе с первой, например при значении 3 выполняются максимум 3
вызова и не более 2 ожиданий. После каждой временной ошибки задержка растёт
как initial × multiplier^retryIndex, затем
получает равномерный jitter в диапазоне +-PUSH_BACKOFF_JITTER. Итоговая задержка
ограничивается сверху PUSH_BACKOFF_MAX
Для каждой попытки выделяется часть оставшегося дедлайна задачи с учётом числа
ещё не выполненных попыток, потому что timeout одной попытки не должен скушать весь бюджет.

Для HTTP Push повторяются таймауты, ответы 5xx и 429. Остальные 4xx
не повторяются. Для gRPC повторяются UNAVAILABLE, RESOURCE_EXHAUSTED и
таймауты попытки. Для Kafka используются ошибки, отмеченные либой как
retriable, и сетевые таймауты. Контекст проверяется до попытки и во время
ожидания backoff, поэтому отмена или дедлайн не запускают новые попытки

При HTTP 429 с корректным Retry-After используется указанная задержка вместо backoff. 
Для Push все попытки и
ожидания делят общий PUSH_REQUEST_TIMEOUT, заданный worker pool. Kafka получает
общий дедлайн, рассчитанный по числу попыток, BROKER_REQUEST_TIMEOUT на попытку
и худшей сумме backoff. Более ранний дедлайн вызывающего контекста будет выбран приоритетнее

Повторная публикация Kafka может привести к дубликату, если брокер принял запись,
но подтверждение потерялось. Тогда повторится то же сообщение с тем же event ID и ключом. Полная exactly-once гарантия этим механизмом не
обеспечивается

## gRPC API

Сервис реализует контракт `tripgo.trip.v1.TripService` из
`contracts/proto/trip/v1/trip_service.proto`:

| Метод | Назначение |
|---|---|
| `CreateTrip` | Создать поездку по координатам, пользователю, водителю и цене |
| `GetTrip` | Получить текущую поездку и статус |
| `FinishTrip` | Завершить активную поездку |
| `AddPosition` | Сохранить координату поездки |
| `ListPositions` | Получить координаты с фильтрами `from`, `to` и `limit` |
| `WatchTripPositions` | Server-stream подписка на координаты поездки по мере их сохранения |

HTTP и gRPC вызывают одни и те же usecase’ы: доменные типы не заменяются и не
протекают в proto-контракт, а преобразование выполняется в отдельном gRPC
adapter.

### Маппинг ошибок gRPC

Маппинг в одном месте реализован в `internal/grpc/domainerror/domainerror.go`:

| Доменная ошибка или ситуация | gRPC `code` |
|---|---|
| Невалидные поля запроса, координаты, UUID или timestamp | `INVALID_ARGUMENT` |
| У водителя уже есть активная поездка | `ALREADY_EXISTS` |
| Повторно использован `Idempotency-Key` с другим телом | `ALREADY_EXISTS` |
| Поездка не найдена | `NOT_FOUND` |
| Операция не разрешена для завершённой поездки | `FAILED_PRECONDITION` |
| Неожиданная внутренняя ошибка usecase/repository | `INTERNAL` |

Для `WatchTripPositions` подписка создаётся до повторной проверки состояния
поездки, чтобы не пропустить координату в окне регистрации. Для уже завершённой
поездки stream завершается с `FAILED_PRECONDITION`. Stream закрывается при
завершении поездки, отмене контекста клиента или остановке сервиса.

У подписчика есть собственный буфер координат размером 16 элементов. При
переполнении медленный подписчик отключается, не блокируя остальных. В
graceful shutdown сначала закрываются stream-подписки, затем вызывается
`GracefulStop` gRPC-сервера.

## Kafka

### Топики и формат сообщений

Топики задаются переменными окружения:

| Назначение | Переменная | Значение по умолчанию |
|---|---|---|
| События завершённых поездок | `TRIP_EVENTS_TOPIC` | `trip.events.v1` |
| Команды создания поездки | `TRIP_COMMANDS_TOPIC` | `trip.commands.v1` |
| Необработанные команды | `TRIP_COMMANDS_DLQ_TOPIC` | `trip.commands.v1.dlq` |

`TripCompletedEvent` публикуется в `TRIP_EVENTS_TOPIC` с ключом `trip_id`
события и телом JSON:

- `event_id` — UUID события;
- `event_type` — сейчас всегда `trip.completed`;
- `trip_id`, `user_id`, `driver_id`, `price`;
- `started_at`, `finished_at`, `occurred_at`.

Обязательные заголовки события:

- `event_type: trip.completed`;
- `event_id: <UUID>`;
- `content-type: application/json`;
- `traceparent` и при наличии `tracestate` для W3C TraceContext.

Команда создания в `TRIP_COMMANDS_TOPIC` содержит `command_id`, `user_id`,
`driver_id`, точки старта и финиша, `price` и `issued_at`. Ключом Kafka-сообщения
должен быть `driver_id`: так сообщения одного водителя попадают в одну партицию,
что сохраняет их порядок. Для трассировки producer consumer передают
`traceparent` через заголовки Kafka.

При отправке команды в DLQ формируется Kafka record со следующими полями:

| Поле record | Значение |
|---|---|
| `topic` | значение `TRIP_COMMANDS_DLQ_TOPIC` (по умолчанию `trip.commands.v1.dlq`) |
| `key` | исходный ключ без изменений; для команд это `driver_id` |
| `value` | исходное тело сообщения без изменений |
| `headers` | исходные заголовки плюс DLQ-метаданные ниже |

DLQ-метаданные кодируются как UTF-8 значения заголовков:

| Заголовок | Значение |
|---|---|
| `dlq.reason` | `processing_failed` |
| `dlq.error` | текст ошибки обработки исходного сообщения |
| `dlq.original_topic` | исходный топик |
| `dlq.original_partition` | номер исходной партиции в десятичной записи |
| `dlq.original_offset` | исходный offset в десятичной записи |
| `dlq.occurred_at` | время отправки в DLQ: RFC3339Nano, UTC |

Исходные заголовки сохраняются; при публикации producer также инжектирует
актуальный W3C TraceContext в `traceparent` и, если есть, `tracestate`. Исходный
offset коммитится только после успешной публикации record в DLQ. Если публикация
не удалась, consumer останавливается с ошибкой и offset не коммитится.

### Обработка команд consumer'ом

Consumer читает сообщения вручную с отключённым `CommitInterval`, поэтому offset
не коммитится автоматически. После успешной обработки или успешной отправки в
DLQ вызывается `CommitMessages` для исходного сообщения.

```mermaid
flowchart TD
    F[FetchMessage<br/>Kafka] --> P[Извлечь TraceContext<br/>из Kafka-заголовков]
    P --> C[Создать consumer span<br/>и начать обработку]
    C --> D{Декодирование и<br/>валидация payload}

    D -->|Ошибка| DLQ{Publish в DLQ}
    DLQ -->|Успешно| CM1[Записать метрику dlq]
    CM1 --> COMMIT[Commit original offset]
    DLQ -->|Ошибка| FAIL[Не коммитить offset<br/>остановить consumer и вернуть ошибку]

    D -->|Успешно| TX{Транзакция:<br/>проверить command_id<br/>и создать поездку}
    TX -->|Ошибка создания или<br/>ошибки БД| DLQ
    TX -->|Поездка создана| OK[Метрика ok]
    OK --> COMMIT
    TX -->|Повторный command_id| DUP[Метрика duplicate]
    DUP --> COMMIT

    COMMIT --> NEXT[Продолжить следующую запись<br/>той же партиции]
    FAIL --> RETRY[Повторный fetch/перезапуск<br/>по механизму Kafka]
```

Проверка `command_id` и создание поездки выполняются в одной транзакции.
Повторная доставка с тем же `command_id` не создаёт вторую поездку. Сообщения
разных партиций обрабатываются независимо: пауза одной партиции не блокирует
другие.

Метрики:

- `messaging.publish.duration` — длительность отправки в топик, атрибут
  `messaging.destination.name`;
- `tripgo.events.published` — опубликованные события, атрибуты `event_type` и
  `result` (`ok` или `error`);
- `tripgo.commands.consumed` — результат обработки команды: `ok`, `duplicate`
  или `dlq`.

Рост lag означает, что consumer не успевает за топиком; `dlq` показывает
сообщения, которые не удалось обработать. `error` у событий означает, что
producer получил ошибку публикации: событие может не попасть в Kafka, а при
потере подтверждения после записи результат публикации неопределён.

Настроил отдельно Kafka Exporter в кубере, чтобы лаг снимался в независимости от лайфтайма самого приложения

Это после tr
```sh
kubectl apply -f deploy/kafka-exporter.yaml
kubectl rollout restart deployment/prometheus -n tripgo-lab-04
kubectl rollout status deployment/prometheus -n tripgo-lab-04
```

В Prometheus тперь метрика kafka_consumergroup_lag по топикам, консюмер-группам и партициям красиво разложена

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

### Где может потеряться событие

Сейчас завершение поездки выполняет сначала транзакцию PostgreSQL, а публикацию
`trip.completed` уже после неё. Поэтому поездка может завершиться без события в
Kafka:

- если сервис остановился после коммита поездки, но до успешной публикации;
- если broker недоступен или публикация не удалась до записи сообщения.

После успешной записи поездки в БД ответ клиенту не зависит от результата
публикации: ошибка публикации записывается в метрику
`tripgo.events.published{event_type="trip.completed",result="error"}` и логируется,
но повторная отправка этого события не запускается. (не делал намеренно так как в условии outbox кажется следующая лаба)

Если broker подтвердил запись, но сервис не получил подтверждение, результат
публикации неопределён: событие могло попасть в топик. В этом случае метрика
будет отмечена как `error`, повторной отправки не будет.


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
При использовании хостовых PostgreSQL, брокера или Push Service надо в `.env`
адрес `host.docker.internal` вместо `localhost`
```sh
docker build -t trip-service:latest .
docker run -d --env-file .env -p 8080:8080 -p 9091:9091 \
  --add-host=host.docker.internal:host-gateway trip-service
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
