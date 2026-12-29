# The ideas behind this project

Read this next to the code. Each part ends with a question you should be able to answer in your own words.

## 1. Service boundaries

Each service owns one job and its own database. The inventory service cannot read the orders table, even by accident, because its database user has no access. If it needs something, it must arrive in an event.

This lets one service change, fail or be rewritten without touching the others. The cost is that no single query can see everything.

*Ask yourself: why does `order.confirmed` contain the customer's email?*

## 2. Eventual consistency

`POST /orders` answers `202 Accepted` and `PENDING`, not "done". For a short time the order exists but the stock has not moved. The system becomes correct a moment later, not instantly.

In return, orders are still accepted while inventory is down.

*Ask yourself: what should the customer see on screen while the order is `PENDING`?*

## 3. The outbox

The order service must save an order **and** send an event. These are two systems, so one can work while the other fails:

- Save, then crash before sending: the order is stuck forever.
- Send, then fail to save: stock is reserved for an order that does not exist.

So the event is saved in the `outbox` table in the same transaction as the order. A loop then reads the table and sends the events. If it crashes, it carries on after the restart.

*Ask yourself: what happens if the loop sends an event but crashes before marking it as sent?*

## 4. Idempotency and the inbox

The answer to that last question is: the event is sent twice. RabbitMQ can also deliver a message again if a service dies before acknowledging it. This is called **at-least-once delivery**.

So every service must cope with copies. It writes the event's ID to its `inbox` table in the same transaction as the work. A copy finds the ID already there and does nothing.

"Exactly-once delivery" is not what this gives you. It gives you at-least-once delivery with an exactly-once **effect** on the database.

*Ask yourself: why must the inbox row and the stock change be in the same transaction?*

## 5. Retries and the dead letter queue

There are three kinds of failure:

| Kind | Example | What happens |
| --- | --- | --- |
| Temporary | Mail server is down | Wait in `*.retry`, try again, up to three retries |
| Permanent | Message is not valid JSON | Straight to `*.dead`, because trying again cannot help |
| Crash | The process dies on this message every time | RabbitMQ counts the returns and moves it to `*.dead` |

A dead letter queue keeps one bad message from blocking the good ones, and keeps it safe until a person looks at it.

*Ask yourself: why is the message copied to the retry queue before the original is acknowledged, and not after?*

## 6. Locks and overselling

Two orders can ask for the last bag at the same time. `SELECT ... FOR UPDATE` makes the second one wait until the first has finished.

The rows are locked in order of SKU. Without that, one order could hold pens and wait for books, while another holds books and waits for pens. Neither would ever finish. That is a deadlock.

*Ask yourself: what does `CHECK (available >= 0)` add if the code already checks the stock?*

## 7. Sagas

There is no single transaction across the three databases. Instead, each step reacts to the one before, and the order ends as `CONFIRMED` or `CANCELLED`. This is a small **saga**. Because services react to events and nobody is in charge, it is the "choreography" style.

If you added payment, a failed payment would have to give the stock back. That step is called a **compensating action**.

*Ask yourself: at what number of steps would you want one service to coordinate the rest?*

## 8. Distributed tracing

Each request gets a trace ID. It travels in a `traceparent` header on every message, and is stored in the outbox so it survives a restart. Jaeger puts the pieces together and shows one timeline across all services.

*Ask yourself: how would you find a slow order with logs only?*

## Why these tools?

- **RabbitMQ, not Kafka:** this is a set of jobs to do once each. RabbitMQ has retries and dead letters close at hand. Kafka fits better when many readers need to replay a long history of events.
- **Docker Compose, not Kubernetes:** three services on one machine do not need a cluster.
- **Quorum queues:** they store messages safely and count redeliveries, which the crash protection needs.

## Good next steps

1. Add a payment service, and give stock back when payment fails.
2. Cancel orders that stay `PENDING` for more than ten minutes.
3. Delete inbox and outbox rows older than 30 days.
4. Make the retry delay grow after each attempt.
