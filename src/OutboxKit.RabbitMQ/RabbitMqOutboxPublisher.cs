using System.Text;
using RabbitMQ.Client;

namespace OutboxKit.RabbitMQ;

/// <summary>
/// Publishes with publisher confirms and <c>mandatory: true</c>: <see cref="PublishAsync"/> only completes once
/// the broker has routed and persisted the message, and throws otherwise, so the outbox row stays pending.
/// </summary>
public sealed class RabbitMqOutboxPublisher(RabbitMqConnection connection) : IOutboxPublisher, IAsyncDisposable
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private IChannel? _channel;

    public async Task PublishAsync(OutboxEnvelope envelope, CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken);
        try
        {
            var channel = await GetChannelAsync(cancellationToken);
            var properties = new BasicProperties
            {
                MessageId = envelope.Id.ToString(),
                Type = envelope.Type,
                ContentType = "application/json",
                DeliveryMode = DeliveryModes.Persistent,
                Timestamp = new AmqpTimestamp(envelope.CreatedAt.ToUnixTimeSeconds()),
                Headers = envelope.Headers.ToDictionary(h => h.Key, h => (object?)h.Value),
            };

            await channel.BasicPublishAsync(
                connection.Options.Exchange,
                envelope.Destination,
                mandatory: true,
                basicProperties: properties,
                body: Encoding.UTF8.GetBytes(envelope.Payload),
                cancellationToken: cancellationToken);
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task<IChannel> GetChannelAsync(CancellationToken cancellationToken)
    {
        if (_channel is { IsOpen: true })
        {
            return _channel;
        }

        var conn = await connection.GetAsync(cancellationToken);
        _channel = await conn.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true),
            cancellationToken);
        return _channel;
    }

    public async ValueTask DisposeAsync()
    {
        if (_channel is not null)
        {
            await _channel.DisposeAsync();
        }

        _gate.Dispose();
    }
}
