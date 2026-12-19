using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using OutboxKit.RabbitMQ;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;

namespace OutboxKit.Tests;

public sealed class Order
{
    public Guid Id { get; init; } = Guid.CreateVersion7();
    public required string Customer { get; init; }
    public decimal Total { get; init; }
}

public sealed class Shipment
{
    public Guid Id { get; init; } = Guid.CreateVersion7();
    public Guid OrderId { get; init; }
}

public sealed record OrderPlaced(Guid OrderId, string Customer, decimal Total);

public sealed class ShopDbContext(DbContextOptions<ShopDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<Shipment> Shipments => Set<Shipment>();

    protected override void OnModelCreating(ModelBuilder modelBuilder) => modelBuilder.AddOutboxKit();
}

/// <summary>Real PostgreSQL and RabbitMQ in containers, shared by all tests in the collection.</summary>
public sealed class BrokerFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
    private readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4-alpine").Build();

    public string PostgresConnectionString => _postgres.GetConnectionString();
    public Uri RabbitUri => new(_rabbit.GetConnectionString());

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _rabbit.StartAsync());
    }

    public async Task DisposeAsync()
    {
        await _postgres.DisposeAsync();
        await _rabbit.DisposeAsync();
    }

    /// <summary>Each test gets its own database so tests can run in any order.</summary>
    public async Task<ServiceProvider> CreateServicesAsync(Action<IServiceCollection>? configure = null)
    {
        var database = "t" + Guid.NewGuid().ToString("N");
        var connectionString = new Npgsql.NpgsqlConnectionStringBuilder(PostgresConnectionString) { Database = database }.ToString();

        var services = new ServiceCollection()
            .AddLogging()
            .AddDbContext<ShopDbContext>(o => o.UseNpgsql(connectionString));
        services.AddOutboxKit<ShopDbContext>(o =>
        {
            o.PollInterval = TimeSpan.FromMilliseconds(50);
            o.RetryBaseDelay = TimeSpan.FromMilliseconds(10);
        });
        configure?.Invoke(services);

        var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<ShopDbContext>().Database.EnsureCreatedAsync();
        return provider;
    }

    public void AddRabbit(IServiceCollection services, string exchange) =>
        services.AddOutboxKitRabbitMq(o =>
        {
            o.ConnectionUri = RabbitUri;
            o.Exchange = exchange;
        });
}

[CollectionDefinition(nameof(BrokerCollection))]
public sealed class BrokerCollection : ICollectionFixture<BrokerFixture>;

/// <summary>In-memory transport for dispatcher tests that don't need a broker.</summary>
public sealed class RecordingPublisher : IOutboxPublisher
{
    private int _failuresLeft;

    public List<OutboxEnvelope> Published { get; } = [];

    public void FailNext(int count) => _failuresLeft = count;

    public Task PublishAsync(OutboxEnvelope envelope, CancellationToken cancellationToken)
    {
        lock (Published)
        {
            if (_failuresLeft > 0)
            {
                _failuresLeft--;
                throw new InvalidOperationException("broker unavailable");
            }

            Published.Add(envelope);
        }

        return Task.CompletedTask;
    }
}
