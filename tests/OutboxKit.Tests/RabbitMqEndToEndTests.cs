using System.Text;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OutboxKit.RabbitMQ;
using RabbitMQ.Client;

namespace OutboxKit.Tests;

public sealed class CreateShipment(ShopDbContext db, HandlerProbe probe) : IMessageHandler<OrderPlaced>
{
    public Task HandleAsync(OrderPlaced message, MessageContext context, CancellationToken cancellationToken)
    {
        db.Shipments.Add(new Shipment { OrderId = message.OrderId });
        probe.Handled(message.OrderId);
        return Task.CompletedTask;
    }
}

public sealed class HandlerProbe
{
    private int _calls;
    private readonly TaskCompletionSource _first = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public int Calls => _calls;
    public Task FirstCall => _first.Task;

    public void Handled(Guid orderId)
    {
        Interlocked.Increment(ref _calls);
        _first.TrySetResult();
    }
}

[Collection(nameof(BrokerCollection))]
public sealed class RabbitMqEndToEndTests(BrokerFixture fixture)
{
    [Fact]
    public async Task Order_flows_from_outbox_through_rabbitmq_to_an_idempotent_consumer()
    {
        var exchange = "e" + Guid.NewGuid().ToString("N");
        var queue = "q" + Guid.NewGuid().ToString("N");
        var probe = new HandlerProbe();

        await using var services = await fixture.CreateServicesAsync(s =>
        {
            fixture.AddRabbit(s, exchange);
            s.AddSingleton(probe);
            s.AddOutboxKitConsumer<ShopDbContext, OrderPlaced, CreateShipment>(queue, "orders.*");
        });

        var hosted = services.GetServices<IHostedService>().ToList();
        foreach (var service in hosted)
        {
            await service.StartAsync(default);
        }

        try
        {
            // Wait until the consumer has declared and bound its queue.
            var connection = services.GetRequiredService<RabbitMqConnection>();
            await WaitForQueueAsync(connection, queue);

            Guid orderId;
            await using (var scope = services.CreateAsyncScope())
            {
                var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
                var order = new Order { Customer = "e2e", Total = 42 };
                orderId = order.Id;
                db.Orders.Add(order);
                var outbox = db.AddOutboxMessage(new OrderPlaced(order.Id, order.Customer, order.Total), "orders.placed");
                await db.SaveChangesAsync();

                // Simulate an at-least-once redelivery: publish the same message id a second time, directly.
                await PublishDuplicateAsync(connection, exchange, outbox.Id, outbox.Payload);
            }

            await probe.FirstCall.WaitAsync(TimeSpan.FromSeconds(20));
            await Task.Delay(500); // let the duplicate arrive

            await using var check = services.CreateAsyncScope();
            var checkDb = check.ServiceProvider.GetRequiredService<ShopDbContext>();
            Assert.Equal(1, probe.Calls);
            Assert.Equal(1, await checkDb.Shipments.CountAsync(s => s.OrderId == orderId));
            Assert.Equal(1, await checkDb.Set<InboxMessage>().CountAsync());
            Assert.True(await checkDb.Set<OutboxMessage>().AllAsync(m => m.ProcessedAt != null));
        }
        finally
        {
            foreach (var service in hosted)
            {
                await service.StopAsync(default);
            }
        }
    }

    private static async Task WaitForQueueAsync(RabbitMqConnection connection, string queue)
    {
        var conn = await connection.GetAsync(default);
        for (var i = 0; i < 100; i++)
        {
            await using var channel = await conn.CreateChannelAsync();
            try
            {
                await channel.QueueDeclarePassiveAsync(queue);
                return;
            }
            catch (global::RabbitMQ.Client.Exceptions.OperationInterruptedException)
            {
                await Task.Delay(100);
            }
        }

        throw new TimeoutException($"Queue {queue} was never declared.");
    }

    private static async Task PublishDuplicateAsync(RabbitMqConnection connection, string exchange, Guid id, string payload)
    {
        var conn = await connection.GetAsync(default);
        await using var channel = await conn.CreateChannelAsync();
        await channel.BasicPublishAsync(exchange, "orders.placed", mandatory: false,
            new BasicProperties { MessageId = id.ToString(), Type = "orders.placed" }, Encoding.UTF8.GetBytes(payload));
    }
}
