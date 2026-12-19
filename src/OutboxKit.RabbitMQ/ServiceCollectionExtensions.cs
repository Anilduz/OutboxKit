using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;

namespace OutboxKit.RabbitMQ;

public static class ServiceCollectionExtensions
{
    /// <summary>Uses RabbitMQ as the outbox transport.</summary>
    public static IServiceCollection AddOutboxKitRabbitMq(this IServiceCollection services, Action<RabbitMqOptions> configure)
    {
        services.Configure(configure);
        services.TryAddSingleton<RabbitMqConnection>();
        services.TryAddSingleton<IOutboxPublisher, RabbitMqOutboxPublisher>();
        return services;
    }

    /// <summary>
    /// Consumes <paramref name="queue"/> (bound to <paramref name="bindingKey"/>) with <typeparamref name="THandler"/>,
    /// de-duplicating deliveries through the inbox table of <typeparamref name="TDbContext"/>.
    /// </summary>
    public static IServiceCollection AddOutboxKitConsumer<TDbContext, TMessage, THandler>(
        this IServiceCollection services, string queue, string bindingKey, string? consumerName = null)
        where TDbContext : DbContext
        where THandler : class, IMessageHandler<TMessage>
    {
        services.TryAddScoped<THandler>();
        var registration = new ConsumerRegistration(queue, bindingKey, consumerName ?? typeof(THandler).Name);
        services.AddSingleton(sp => new InboxConsumer<TDbContext, TMessage, THandler>(
            sp.GetRequiredService<RabbitMqConnection>(),
            sp.GetRequiredService<IServiceScopeFactory>(),
            registration,
            sp.GetRequiredService<ILogger<InboxConsumer<TDbContext, TMessage, THandler>>>()));
        services.AddHostedService(sp => sp.GetRequiredService<InboxConsumer<TDbContext, TMessage, THandler>>());
        return services;
    }
}
