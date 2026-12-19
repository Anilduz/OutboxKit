namespace OutboxKit;

public sealed class OutboxKitOptions
{
    /// <summary>Messages claimed per round trip.</summary>
    public int BatchSize { get; set; } = 100;

    /// <summary>Idle delay between polls when the outbox is empty.</summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>First retry delay; doubles per attempt up to <see cref="MaxRetryDelay"/>.</summary>
    public TimeSpan RetryBaseDelay { get; set; } = TimeSpan.FromSeconds(2);

    public TimeSpan MaxRetryDelay { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>After this many failed attempts a message is parked (left unprocessed, no further retries).</summary>
    public int MaxAttempts { get; set; } = 10;
}
