# ВышМаркет (КПО ДЗ-4)

## Запуск

```
docker compose up --build -d
```

После запуска:

- **API Gateway** — `http://localhost:8080`
- **Swagger UI** — `http://localhost:8083`
- **RabbitMQ Management** — `http://localhost:15672` (guest/guest)

Остановка и полная очистка данных:

```
docker compose down -v
```

## Как это устроено

Сделал три независимых сервиса с двумя отдельными БД и RabbitMQ. У каждого сервиса своя база — общей БД нет. Это значит, что они не зависят друг от друга на уровне данных, а общаются только через RabbitMQ.

```
Client -> api-gateway (:8080)
            |-> orders-service (:8082)   -> orders-db
            |-> payments-service (:8081) -> payments-db

orders-service <--(RabbitMQ: order.payment.requested / order.payment.result)--> payments-service
```

## Сценарий создания заказа (6 шагов)

1. Клиент создаёт заказ: `POST /orders`. В одной SQL-транзакции пишется заказ (status=NEW) и запись в outbox-таблицу (routing_key='order.payment.requested').

2. Outbox-воркер в orders-service (тикает каждые 300 мс) хватает пачку PENDING записей (`FOR UPDATE SKIP LOCKED`), публикует каждую в RabbitMQ, помечает SENT.

3. Payments-service получает сообщение из очереди `order.payment.requested`, делает `INSERT INTO inbox ... ON CONFLICT (order_id) DO NOTHING` — это дедуплицирует повторные сообщения. Только после успешного INSERT делает `msg.Ack(false)`.

4. Inbox-воркер в payments-service (тоже 300 мс) берёт одну PENDING запись из inbox, пытается списать сумму со счёта через CAS-цикл (до 10 попыток). Если успех или неуспех — пишет результат в outbox (routing_key='order.payment.result') и помечает inbox как PROCESSED.

5. Outbox-воркер в payments-service отправляет результат в очередь `order.payment.result`.

6. Orders-service получает результат, обновляет статус заказа (`FINISHED` при успехе, `CANCELLED` при неуспехе) — только если текущий статус `NEW` (идемпотентность). Ack после обработки.

## Паттерны отказоустойчивости

### Transactional Outbox (Orders + Payments)

Когда сервис хочет отправить сообщение, он сначала пишет его в таблицу outbox в той же транзакции, что и бизнес-данные. Фоновый воркер читает PENDING записи (с `FOR UPDATE SKIP LOCKED` — чтобы воркеры не мешали друг другу), публикует в RabbitMQ и помечает SENT. Если публикация упала — транзакция откатывается, запись остаётся PENDING и повторится на следующем тике.

### Transactional Inbox (Payments)

Получая сообщение из очереди, сервис сразу пишет его в inbox-таблицу. Если такое же `order_id` уже есть — `ON CONFLICT (order_id) DO NOTHING` пропускает дубль. После успешной вставки — `msg.Ack(false)`. Дальше фоновый воркер обрабатывает PENDING записи из inbox. Если воркер упал — запись остаётся PENDING и будет обработана снова.

В Orders сервисе inbox не нужен, потому что результат оплаты обрабатывается идемпотентно через `UPDATE ... WHERE status = 'NEW'` — повторное сообщение просто ничего не поменяет.

### Compare-and-Swap (CAS) по version

Баланс счёта нельзя обновлять просто `UPDATE accounts SET balance = balance - amount`, потому что при параллельных операциях возможна потеря обновлений. Вместо этого используется CAS:

1. Читаем `balance, version`.
2. Проверяем условия (достаточно денег, нет переполнения).
3. Обновляем: `UPDATE ... SET balance = balance - amount, version = version + 1 WHERE user_id = $1 AND version = $2 [AND balance >= amount]`.
4. Если `RowsAffected() == 1` — успех. Если 0 — значит version изменилась (кто-то параллельно изменил баланс), повторяем с шага 1 (до 10 раз).

То же самое для пополнения счёта, только с проверкой переполнения `int64`.

## Примеры curl

Создаём счёт:
```bash
curl -X POST http://localhost:8080/payments/accounts \
  -H 'Content-Type: application/json' \
  -d '{"user_id": "u1"}'
```

Пополняем:
```bash
curl -X POST http://localhost:8080/payments/accounts/topup \
  -H 'Content-Type: application/json' \
  -d '{"user_id": "u1", "amount": 500}'
```

Проверяем баланс:
```bash
curl http://localhost:8080/payments/accounts/u1/balance
```

Создаём заказ:
```bash
curl -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"user_id": "u1", "amount": 300, "description": "КПО-мерч"}'
```

Смотрим заказы:
```bash
curl http://localhost:8080/orders
curl http://localhost:8080/orders?user_id=u1
```

Проверка здоровья:
```bash
curl http://localhost:8080/health
```

## Тесты

```bash
cd api-gateway && go test -race ./...
cd orders-service && go test -race ./...
cd payments-service && go test -race ./...
```

Все тесты проходят с флагом `-race` (без гонок данных).
