# Event-driven orders

Three small services that take an order, reserve stock and email the customer. They never call each other. They only send events through RabbitMQ.

The shop is simple on purpose. The interesting part is what happens when things go wrong: crashes, duplicate messages, a dead mail server, and fifty people buying the last five bags.

```mermaid
flowchart LR
  C([Customer]) -->|POST /orders| O[Order service]
  O -->|order.created| R{{RabbitMQ}}
  R --> I[Inventory service]
  I -->|inventory.reserved / rejected| R
  R --> O
  O -->|order.confirmed / cancelled| R
  R --> N[Notification service]
  N --> M([Email])
  O --- OD[(order_db)]
  I --- ID[(inventory_db)]
  N --- ND[(notification_db)]
```

## Run it

You need Docker.

```bash
docker compose up -d --build --wait
```

Place an order:

```bash
curl -X POST http://localhost:3001/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: my-first-order" \
  -d '{"customerEmail":"asha@example.com","items":[{"sku":"PEN-01","quantity":2}]}'
```

The answer says `PENDING`. A moment later, `http://localhost:3001/orders/<id>` says `CONFIRMED`.

| Open | To see |
| --- | --- |
| http://localhost:3002/stock | Stock levels |
| http://localhost:8025 | Emails (nothing is really sent) |
| http://localhost:16686 | The trace of each order across all services |
| http://localhost:15672 | RabbitMQ queues (user `app`, password `dev-only`) |

Stop with `docker compose down`. Add `-v` to delete the data too.

## What it handles

| Problem | Solution | Code |
| --- | --- | --- |
| The service dies after saving the order but before sending the event | Transactional outbox | [`shared/messaging.js`](shared/messaging.js) |
| The same event arrives twice | Inbox table, checked in the same transaction as the work | [`shared/messaging.js`](shared/messaging.js) |
| The customer clicks "Buy" twice | `Idempotency-Key` header | [`services/order/index.js`](services/order/index.js) |
| A temporary failure | Three retries with a delay | [`shared/broker.js`](shared/broker.js) |
| A message that can never work | Dead letter queue, with a replay script | [`shared/broker.js`](shared/broker.js), [`scripts/replay-dlq.js`](scripts/replay-dlq.js) |
| A message that crashes the whole process | RabbitMQ delivery limit | [`shared/topology.js`](shared/topology.js) |
| Two orders want the last item | Row locks in a fixed order | [`services/inventory/index.js`](services/inventory/index.js) |
| "Where did my order get stuck?" | One trace ID carried through every message | [`shared/tracing.js`](shared/tracing.js) |

[docs/CONCEPTS.md](docs/CONCEPTS.md) explains each idea in plain words.

## Break it yourself

**Stop inventory, order anyway.** The order is accepted and waits.

```bash
docker compose stop inventory
# place an order: it stays PENDING
docker compose start inventory
# it becomes CONFIRMED
```

**Break the mail server.** The order is still confirmed. The email is retried, then parked.

```bash
docker compose stop mailpit
# place an order, wait 20 seconds, look at notification.dead in RabbitMQ
docker compose start mailpit
docker compose exec order node scripts/replay-dlq.js notification
```

## Tests

```bash
npm ci
npm test            # quick checks, nothing else needed
npm run test:e2e    # needs RabbitMQ and PostgreSQL on their usual ports
```

The end-to-end tests start the real services as separate processes, then kill them mid-order, send duplicates and turn off the mail server. Set `TEST_RABBITMQ_URL` and `TEST_POSTGRES_URL` if yours are somewhere else.

## Limits, on purpose

- **An email can be sent twice** if the service dies in the instant between sending it and saving that fact. Email cannot be undone, so the choice is "maybe twice" or "maybe never".
- **Services restart when RabbitMQ goes away**, so the order API is down until it returns. No saved order is lost. A bigger system would keep accepting orders.
- **The outbox checks for new events every 200 ms.** Simple, but not instant.
- **One RabbitMQ and one PostgreSQL server.** Each service has its own database and user, but not its own machine.
- **No login or payment**, and old inbox and outbox rows are never cleaned up. Do not run this as a real shop.
