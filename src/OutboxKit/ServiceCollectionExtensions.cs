using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace OutboxKit;

public static class ServiceCollectionExtensions
{
    /// <summary>Registers the background dispatcher for <typeparamref name="TDbContext"/>. Add a transport such as <c>AddOutboxKitRabbitMq</c>.</summary>
    public static IServiceCollection AddOutboxKit<TDbContext>(this IServiceCollection services, Action<OutboxKitOptions>? configure = null)
        where TDbContext : DbContext
    {
        services.AddOptions<OutboxKitOptions>();
        if (configure is not null)
        {
            services.Configure(configure);
        }

        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton<OutboxDispatcher<TDbContext>>();
        services.AddHostedService(sp => sp.GetRequiredService<OutboxDispatcher<TDbContext>>());
        return services;
    }
}
