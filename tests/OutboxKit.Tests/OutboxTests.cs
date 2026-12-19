using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace OutboxKit.Tests;

[Collection(nameof(BrokerCollection))]
public sealed class OutboxTests(BrokerFixture fixture)
{
    [Fact]
    public async Task Message_is_committed_atomically_with_the_business_change()
    {
        await using var services = await fixture.CreateServicesAsync(s => s.AddSingleton<IOutboxPublisher, RecordingPublisher>());
        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();

        // Rolled back: neither row survives.
        await using (var tx = await db.Database.BeginTransactionAsync())
        {
            var order = new Order { Customer = "rollback", Total = 10 };
            db.Orders.Add(order);
            db.AddOutboxMessage(new OrderPlaced(order.Id, order.Customer, order.Total), "orders.placed");
            await db.SaveChangesAsync();
            await tx.RollbackAsync();
        }

        db.ChangeTracker.Clear();
        Assert.Equal(0, await db.Orders.CountAsync());
        Assert.Equal(0, await db.Set<OutboxMessage>().CountAsync());

        // Committed: both rows exist.
        var kept = new Order { Customer = "commit", Total = 20 };
        db.Orders.Add(kept);
        db.AddOutboxMessage(new OrderPlaced(kept.Id, kept.Customer, kept.Total), "orders.placed");
        await db.SaveChangesAsync();

        Assert.Equal(1, await db.Orders.CountAsync());
        var message = await db.Set<OutboxMessage>().SingleAsync();
        Assert.Contains(kept.Id.ToString(), message.Payload);
        Assert.Null(message.ProcessedAt);
    }

    [Fact]
    public async Task Dispatcher_publishes_marks_processed_and_carries_trace_context()
    {
        var publisher = new RecordingPublisher();
        await using var services = await fixture.CreateServicesAsync(s => s.AddSingleton<IOutboxPublisher>(publisher));

        using var listener = new ActivityListener
        {
            ShouldListenTo = _ => true,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
        };
        ActivitySource.AddActivityListener(listener);
        using var request = new ActivitySource("test").StartActivity("POST /orders");

        await using (var scope = services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
            db.AddOutboxMessage(new OrderPlaced(Guid.NewGuid(), "trace", 1), "orders.placed");
            await db.SaveChangesAsync();
        }

        var dispatched = await services.GetRequiredService<OutboxDispatcher<ShopDbContext>>().DispatchOnceAsync(default);

        Assert.Equal(1, dispatched);
        var envelope = Assert.Single(publisher.Published);
        Assert.Equal("orders.placed", envelope.Destination);
        Assert.StartsWith($"00-{request!.TraceId}-", envelope.Headers["traceparent"]);

        await using var check = services.CreateAsyncScope();
        var stored = await check.ServiceProvider.GetRequiredService<ShopDbContext>().Set<OutboxMessage>().SingleAsync();
        Assert.NotNull(stored.ProcessedAt);
    }

    [Fact]
    public async Task Failed_publish_is_retried_with_backoff()
    {
        var publisher = new RecordingPublisher();
        publisher.FailNext(1);
        await using var services = await fixture.CreateServicesAsync(s => s.AddSingleton<IOutboxPublisher>(publisher));
        await using (var scope = services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
            db.AddOutboxMessage(new OrderPlaced(Guid.NewGuid(), "retry", 1), "orders.placed");
            await db.SaveChangesAsync();
        }

        var dispatcher = services.GetRequiredService<OutboxDispatcher<ShopDbContext>>();
        await dispatcher.DispatchOnceAsync(default);

        await using (var scope = services.CreateAsyncScope())
        {
            var failed = await scope.ServiceProvider.GetRequiredService<ShopDbContext>().Set<OutboxMessage>().SingleAsync();
            Assert.Equal(1, failed.Attempts);
            Assert.Equal("broker unavailable", failed.LastError);
            Assert.NotNull(failed.NextAttemptAt);
            Assert.Null(failed.ProcessedAt);
        }

        await Task.Delay(50); // past the 10 ms backoff
        await dispatcher.DispatchOnceAsync(default);

        Assert.Single(publisher.Published);
    }

    [Fact]
    public async Task Concurrent_dispatchers_never_publish_the_same_message_twice()
    {
        var publisher = new RecordingPublisher();
        await using var services = await fixture.CreateServicesAsync(s => s.AddSingleton<IOutboxPublisher>(publisher));
        await using (var scope = services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
            for (var i = 0; i < 500; i++)
            {
                db.AddOutboxMessage(new OrderPlaced(Guid.NewGuid(), $"c{i}", i), "orders.placed");
            }

            await db.SaveChangesAsync();
        }

        // Four "instances" share one database, like four pods behind a load balancer.
        var dispatcher = services.GetRequiredService<OutboxDispatcher<ShopDbContext>>();
        async Task Drain()
        {
            while (await dispatcher.DispatchOnceAsync(default) > 0)
            {
            }
        }

        await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Task.Run(Drain)));

        Assert.Equal(500, publisher.Published.Count);
        Assert.Equal(500, publisher.Published.Select(p => p.Id).Distinct().Count());
    }

    [Fact]
    public void Backoff_doubles_and_is_capped()
    {
        var o = new OutboxKitOptions { RetryBaseDelay = TimeSpan.FromSeconds(1), MaxRetryDelay = TimeSpan.FromSeconds(5) };

        Assert.Equal(TimeSpan.FromSeconds(1), OutboxDispatcher<ShopDbContext>.Backoff(1, o));
        Assert.Equal(TimeSpan.FromSeconds(2), OutboxDispatcher<ShopDbContext>.Backoff(2, o));
        Assert.Equal(TimeSpan.FromSeconds(4), OutboxDispatcher<ShopDbContext>.Backoff(3, o));
        Assert.Equal(TimeSpan.FromSeconds(5), OutboxDispatcher<ShopDbContext>.Backoff(10, o));
    }
}
