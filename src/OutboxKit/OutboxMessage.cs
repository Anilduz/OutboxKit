namespace OutboxKit;

/// <summary>A message written in the same transaction as the business change and published later.</summary>
public sealed class OutboxMessage
{
    public Guid Id { get; init; } = Guid.CreateVersion7();

    /// <summary>Logical message type, e.g. <c>orders.order-placed</c>. Used as the default routing key.</summary>
    public required string Type { get; init; }

    /// <summary>Optional explicit destination (routing key / topic). Falls back to <see cref="Type"/>.</summary>
    public string? Destination { get; init; }

    /// <summary>JSON payload.</summary>
    public required string Payload { get; init; }

    /// <summary>Transport headers, including the W3C <c>traceparent</c> captured when the message was enqueued.</summary>
    public Dictionary<string, string> Headers { get; init; } = [];

    public DateTimeOffset CreatedAt { get; init; }
    public DateTimeOffset? ProcessedAt { get; set; }
    public int Attempts { get; set; }
    public DateTimeOffset? NextAttemptAt { get; set; }
    public string? LastError { get; set; }
}

/// <summary>Records that a consumer already handled a message, making redelivery harmless.</summary>
public sealed class InboxMessage
{
    public required Guid MessageId { get; init; }
    public required string Consumer { get; init; }
    public DateTimeOffset ProcessedAt { get; init; }
}

/// <summary>What a transport receives from the dispatcher.</summary>
public sealed record OutboxEnvelope(
    Guid Id,
    string Type,
    string Destination,
    string Payload,
    IReadOnlyDictionary<string, string> Headers,
    DateTimeOffset CreatedAt);
