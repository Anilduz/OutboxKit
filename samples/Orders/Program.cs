using Microsoft.EntityFrameworkCore;
using OutboxKit;
using OutboxKit.RabbitMQ;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddDbContext<ShopDb>(o => o.UseNpgsql(builder.Configuration.GetConnectionString("shop")));

builder.Services
    .AddOutboxKit<ShopDb>()
    .AddOutboxKitRabbitMq(o => o.ConnectionUri = new Uri(builder.Configuration.GetConnectionString("rabbitmq")!))
    .AddOutboxKitConsumer<ShopDb, OrderPlaced, ReserveStock>(queue: "inventory.order-placed", bindingKey: "orders.placed");

var app = builder.Build();

await using (var scope = app.Services.CreateAsyncScope())
{
    await scope.ServiceProvider.GetRequiredService<ShopDb>().Database.EnsureCreatedAsync();
}

// The order and its event are saved in ONE transaction. If the broker is down, the order still
// succeeds and the event is published when it comes back.
app.MapPost("/orders", async (PlaceOrder request, ShopDb db) =>
{
    var order = new Order { Customer = request.Customer, Sku = request.Sku, Quantity = request.Quantity };
    db.Orders.Add(order);
    db.AddOutboxMessage(new OrderPlaced(order.Id, order.Sku, order.Quantity), type: "orders.placed");
    await db.SaveChangesAsync();
    return Results.Created($"/orders/{order.Id}", order);
});

app.MapGet("/reservations", (ShopDb db) => db.Reservations.OrderByDescending(r => r.Id).Take(20).ToListAsync());
app.MapGet("/outbox", (ShopDb db) => db.Set<OutboxMessage>().OrderByDescending(m => m.CreatedAt).Take(20).ToListAsync());

app.Run();

public sealed record PlaceOrder(string Customer, string Sku, int Quantity);
public sealed record OrderPlaced(Guid OrderId, string Sku, int Quantity);

public sealed class Order
{
    public Guid Id { get; init; } = Guid.CreateVersion7();
    public required string Customer { get; init; }
    public required string Sku { get; init; }
    public int Quantity { get; init; }
}

public sealed class Reservation
{
    public Guid Id { get; init; } = Guid.CreateVersion7();
    public Guid OrderId { get; init; }
    public required string Sku { get; init; }
    public int Quantity { get; init; }
}

public sealed class ShopDb(DbContextOptions<ShopDb> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<Reservation> Reservations => Set<Reservation>();

    protected override void OnModelCreating(ModelBuilder modelBuilder) => modelBuilder.AddOutboxKit();
}

/// <summary>Runs in the same transaction as the inbox row: a redelivered event never reserves stock twice.</summary>
public sealed class ReserveStock(ShopDb db, ILogger<ReserveStock> logger) : IMessageHandler<OrderPlaced>
{
    public Task HandleAsync(OrderPlaced message, MessageContext context, CancellationToken cancellationToken)
    {
        db.Reservations.Add(new Reservation { OrderId = message.OrderId, Sku = message.Sku, Quantity = message.Quantity });
        logger.LogInformation("Reserved {Quantity} x {Sku} for order {OrderId}", message.Quantity, message.Sku, message.OrderId);
        return Task.CompletedTask;
    }
}
