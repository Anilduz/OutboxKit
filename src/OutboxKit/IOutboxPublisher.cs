namespace OutboxKit;

/// <summary>Transport used by the dispatcher. Must only return once the broker has accepted the message.</summary>
public interface IOutboxPublisher
{
    Task PublishAsync(OutboxEnvelope envelope, CancellationToken cancellationToken);
}
