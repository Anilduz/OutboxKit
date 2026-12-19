# OutboxKit

[![CI](https://github.com/Anilduz/OutboxKit/actions/workflows/ci.yml/badge.svg)](https://github.com/Anilduz/OutboxKit/actions/workflows/ci.yml)
![.NET 10](https://img.shields.io/badge/.NET-10-512BD4?logo=dotnet)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-FF6600?logo=rabbitmq&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-green)

A small, readable implementation of the **transactional outbox** and **idempotent inbox** patterns for
.NET, using EF Core on PostgreSQL and RabbitMQ.

🇹🇷 [Türkçe açıklama](#türkçe)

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

## Türkçe

**OutboxKit**, .NET için **transactional outbox** ve **idempotent inbox** desenlerinin küçük ve okunabilir bir uygulamasıdır. EF Core + PostgreSQL ve RabbitMQ üzerinde çalışır.

Klasik sorun şu: Siparişi veritabanına kaydedip `OrderPlaced` event'ini yayınlıyorsunuz. Commit başarılı olur ama broker çağrısı patlarsa event kaybolur. Tersi olursa, yani mesaj gider ama commit geri alınırsa, olmayan bir sipariş için event yayınlamış olursunuz. OutboxKit bu iki durumu da imkânsız hale getirir: mesaj, iş verisiyle **aynı transaction** içinde outbox tablosuna yazılır, arka plandaki dispatcher da onu RabbitMQ'ya yayınlar. Tüketici tarafında inbox tablosu, "en az bir kez" teslimatı "tam olarak bir kez" işleme gibi davrandırır.

### Öne çıkanlar

- **Atomik kayıt**: Outbox satırı sizin `SaveChanges` transaction'ınıza katılır; dağıtık transaction gerekmez.
- **Yatay ölçekleme**: Dispatcher'lar satırları `FOR UPDATE SKIP LOCKED` ile alır, istediğiniz kadar instance çalıştırabilirsiniz. Dört paralel dispatcher'ın 500 mesajı tek bir tekrar olmadan yayınladığı test edilmiştir.
- **Onaylı yayın**: RabbitMQ publisher confirms + `mandatory: true`. Mesaj ancak broker yönlendirdikten sonra gönderildi sayılır.
- **Backoff ile retry**: Deneme sayısı ve son hata satırda tutulur; `MaxAttempts` aşılınca mesaj incelenmek üzere bekletilir.
- **Idempotent consumer**: `(message_id, consumer)` anahtarı handler'ın değişiklikleriyle aynı transaction'da yazılır.
- **Uçtan uca tracing**: Mesajı oluşturan isteğin W3C `traceparent` bilgisi mesajla saklanır; HTTP isteği → publish → consume tek bir trace olarak görünür.
- Dispatch, hata, gecikme ve tekrar teslimat için OpenTelemetry metrikleri.
- İki pakette toplam ~700 satır; okuması ve değiştirmesi kolay.

### Örneği çalıştırma

```bash
docker compose up -d                       # PostgreSQL + RabbitMQ (yönetim arayüzü :15672)
dotnet run --project samples/Orders --urls http://localhost:5000
```

Ardından `samples/Orders/Orders.http` dosyasıyla sipariş oluşturun. RabbitMQ'yu durdurup birkaç sipariş daha verin, sonra tekrar başlatın: hiçbir mesaj kaybolmaz.

### Testler

```bash
dotnet test   # Docker gerekir
```

Entegrasyon testleri Testcontainers ile **gerçek PostgreSQL 17 ve RabbitMQ 4** üzerinde koşar: atomik commit/rollback, trace bağlamının taşınması, retry, eşzamanlı dispatcher'lar ve zorla yapılan tekrar teslimat dahil tüm akış doğrulanır.

### Tasarım notları

- **Neden Debezium gibi bir CDC aracı değil?** CDC büyük ölçekte çok iyi ama Kafka Connect ve ciddi operasyon yükü getiriyor. Bekleyen satırlar için kısmi index ve `SKIP LOCKED` ile polling çoğu servis için yeterince basit ve hızlı.
- **Sıralama**: Mesajlar `created_at` sırasıyla alınır ama birden fazla dispatcher ve retry olduğunda global sıra garanti edilmez. Consumer'lar sıraya güvenmemeli.
- **Saklama süresi**: İşlenen satırlar denetim için tutulur; zamanlanmış bir job ile silebilirsiniz.

## License

[MIT](LICENSE)
