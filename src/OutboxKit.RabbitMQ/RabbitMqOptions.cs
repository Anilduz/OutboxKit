namespace OutboxKit.RabbitMQ;

public sealed class RabbitMqOptions
{
    /// <summary>AMQP URI, e.g. <c>amqp://guest:guest@localhost:5672</c>. Keep credentials in configuration or a secret store.</summary>
    public Uri? ConnectionUri { get; set; }

    /// <summary>Durable topic exchange that outbox messages are published to.</summary>
    public string Exchange { get; set; } = "outboxkit";

    /// <summary>Unacknowledged deliveries per consumer.</summary>
    public ushort Prefetch { get; set; } = 16;
}
