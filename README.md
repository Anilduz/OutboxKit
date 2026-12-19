# OutboxKit

[![CI](https://github.com/Anilduz/OutboxKit/actions/workflows/ci.yml/badge.svg)](https://github.com/Anilduz/OutboxKit/actions/workflows/ci.yml)
![.NET 10](https://img.shields.io/badge/.NET-10-512BD4?logo=dotnet)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-FF6600?logo=rabbitmq&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-green)

A small, readable implementation of the **transactional outbox** and **idempotent inbox** patterns for
.NET, using EF Core on PostgreSQL and RabbitMQ.

> Save an order and publish `OrderPlaced`. What if the database commit succeeds and the broker call fails?
> Or the broker call succeeds and the commit is rolled back? OutboxKit makes both impossible.

## The problem

```csharp
db.Orders.Add(order);
await db.SaveChangesAsync();
await bus.PublishAsync(new OrderPlaced(order.Id));   // 💥 process crashes here → event lost forever
```

## The fix

```csharp
db.Orders.Add(order);
db.AddOutboxMessage(new OrderPlaced(order.Id, order.Sku, order.Quantity), type: "orders.placed");
await db.SaveChangesAsync();   // one transaction: both rows or neither
```

A background dispatcher publishes the stored message to RabbitMQ with publisher confirms, and only then marks it
processed. On the consuming side, the inbox makes at-least-once delivery behave like exactly-once processing.

```mermaid
sequenceDiagram
    participant API as Orders API
    participant DB as PostgreSQL
    participant D as OutboxDispatcher
    participant MQ as RabbitMQ
    participant C as InboxConsumer
    API->>DB: BEGIN; INSERT order; INSERT outbox_message; COMMIT
    loop every PollInterval
        D->>DB: SELECT … FOR UPDATE SKIP LOCKED
        D->>MQ: publish (mandatory, confirms)
        MQ-->>D: ack
        D->>DB: UPDATE processed_at; COMMIT
    end
    MQ->>C: deliver OrderPlaced
    C->>DB: BEGIN; INSERT inbox ON CONFLICT DO NOTHING
    alt first delivery
        C->>DB: handler changes; COMMIT
    else redelivery
        C->>DB: COMMIT (no-op)
    end
    C->>MQ: ack
```

## Features

- **Atomic enqueue**: the outbox row joins your `SaveChanges` transaction; no distributed transaction needed.
- **Horizontal scaling**: dispatchers claim rows with `FOR UPDATE SKIP LOCKED`; run as many instances as you like.
  A test runs four concurrent dispatchers over 500 messages and asserts zero duplicates.
- **Confirmed publishing**: RabbitMQ publisher confirms plus `mandatory: true`. A message is only marked sent once the
  broker has routed it.
- **Retries with backoff**: exponential, capped, with `attempts`, `last_error` and `next_attempt_at` stored on the row.
  After `MaxAttempts` the message is parked for inspection.
- **Idempotent consumers**: `(message_id, consumer)` inbox key, written in the same transaction as the handler's changes.
- **End-to-end tracing**: the W3C `traceparent` of the request that enqueued the message is stored with it, so the
  HTTP request → publish → consume spans form a single trace in Jaeger, Aspire or any OpenTelemetry backend.
- **Metrics**: `outboxkit.messages.dispatched`, `outboxkit.messages.failed`, `outboxkit.messages.lag` (enqueue → publish),
  `outboxkit.inbox.duplicates`.
- **Small**: about 700 lines across two packages. Easy to read and change.

## Getting started

```csharp
// DbContext
protected override void OnModelCreating(ModelBuilder modelBuilder) => modelBuilder.AddOutboxKit();

// Program.cs
builder.Services
    .AddOutboxKit<ShopDb>(o => o.BatchSize = 100)
    .AddOutboxKitRabbitMq(o => o.ConnectionUri = new Uri(builder.Configuration.GetConnectionString("rabbitmq")!))
    .AddOutboxKitConsumer<ShopDb, OrderPlaced, ReserveStock>(queue: "inventory.order-placed", bindingKey: "orders.placed");

// Tracing and metrics
builder.Services.AddOpenTelemetry()
    .WithTracing(t => t.AddSource(OutboxTelemetry.Name))
    .WithMetrics(m => m.AddMeter(OutboxTelemetry.Name));
```

A handler is a plain class. Its `DbContext` is the one inside the inbox transaction:

```csharp
public sealed class ReserveStock(ShopDb db) : IMessageHandler<OrderPlaced>
{
    public Task HandleAsync(OrderPlaced message, MessageContext context, CancellationToken ct)
    {
        db.Reservations.Add(new Reservation { OrderId = message.OrderId, Sku = message.Sku, Quantity = message.Quantity });
        return Task.CompletedTask;   // SaveChanges + COMMIT + ack are done for you
    }
}
```

## Run the sample

```bash
docker compose up -d                       # PostgreSQL + RabbitMQ (management UI on :15672)
dotnet run --project samples/Orders --urls http://localhost:5000
```

Then use [`samples/Orders/Orders.http`](samples/Orders/Orders.http): place an order, and watch the reservation appear
and the outbox row get its `processedAt`. Stop RabbitMQ, place more orders, start it again: nothing is lost.

## Tests

```bash
dotnet test   # requires Docker
```

All integration tests use **real PostgreSQL 17 and RabbitMQ 4** through [Testcontainers](https://dotnet.testcontainers.org/):

| Test | What it proves |
|---|---|
| `Message_is_committed_atomically_with_the_business_change` | Rollback leaves no outbox row; commit leaves both |
| `Dispatcher_publishes_marks_processed_and_carries_trace_context` | `traceparent` survives the outbox |
| `Failed_publish_is_retried_with_backoff` | Failures are recorded and retried |
| `Concurrent_dispatchers_never_publish_the_same_message_twice` | `SKIP LOCKED` claiming under contention |
| `Order_flows_from_outbox_through_rabbitmq_to_an_idempotent_consumer` | Full path, including a forced duplicate delivery |

## Design notes

- **Why not a CDC tool (Debezium)?** CDC is great at scale but adds Kafka Connect and operational weight.
  Polling with `SKIP LOCKED` and a partial index on pending rows is simple and fast enough for most services.
- **Ordering**: messages are claimed in `created_at` order, but with several dispatchers and retries, global order is
  not guaranteed. Consumers should not depend on it (the inbox helps).
- **Retention**: processed rows are kept for auditing. Delete them with a scheduled job, for example
  `DELETE FROM outboxkit.outbox_messages WHERE processed_at < now() - interval '7 days'`.

## Project layout

```
src/OutboxKit            # entities, EF model, dispatcher, inbox, telemetry
src/OutboxKit.RabbitMQ   # confirmed publisher, inbox-backed consumer
samples/Orders           # minimal API: orders → inventory
tests/OutboxKit.Tests    # Testcontainers integration tests
```

## License

[MIT](LICENSE)
