using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace OutboxKit;

/// <summary>
/// Publishes pending outbox messages. Safe to run on many instances at once: rows are claimed with
/// <c>FOR UPDATE SKIP LOCKED</c>, so each message is handed to exactly one dispatcher at a time.
/// </summary>
public sealed partial class OutboxDispatcher<TDbContext>(
    IServiceScopeFactory scopes,
    IOutboxPublisher publisher,
    IOptions<OutboxKitOptions> options,
    TimeProvider time,
    ILogger<OutboxDispatcher<TDbContext>> logger) : BackgroundService
    where TDbContext : DbContext
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            int processed;
            try
            {
                processed = await DispatchOnceAsync(stoppingToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                LogDispatchFailed(ex);
                processed = 0;
            }

            // Drain quickly while there is a backlog, otherwise wait.
            if (processed < options.Value.BatchSize)
            {
                await Task.Delay(options.Value.PollInterval, time, stoppingToken);
            }
        }
    }

    /// <summary>Claims and publishes one batch. Returns the number of messages handled (published or failed).</summary>
    public async Task<int> DispatchOnceAsync(CancellationToken cancellationToken)
    {
        var o = options.Value;
        await using var scope = scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();

        await using var tx = await db.Database.BeginTransactionAsync(cancellationToken);
        var now = time.GetUtcNow();

        // The table name comes from the EF model, never from input; values are parameterized.
#pragma warning disable EF1002
        var batch = await db.Set<OutboxMessage>()
            .FromSqlRaw(
                $$"""
                SELECT * FROM {{db.OutboxTable()}}
                WHERE processed_at IS NULL
                  AND attempts < {0}
                  AND (next_attempt_at IS NULL OR next_attempt_at <= {1})
                ORDER BY created_at
                LIMIT {2}
                FOR UPDATE SKIP LOCKED
                """,
                o.MaxAttempts, now, o.BatchSize)
            .ToListAsync(cancellationToken);
#pragma warning restore EF1002

        foreach (var message in batch)
        {
            var parent = OutboxTelemetry.Extract(message.Headers);
            using var activity = OutboxTelemetry.ActivitySource.StartActivity(
                $"{message.Destination ?? message.Type} publish", ActivityKind.Producer, parent);
            activity?.SetTag("messaging.message.id", message.Id.ToString());
            activity?.SetTag("messaging.destination.name", message.Destination ?? message.Type);

            try
            {
                await publisher.PublishAsync(
                    new OutboxEnvelope(message.Id, message.Type, message.Destination ?? message.Type, message.Payload, message.Headers, message.CreatedAt),
                    cancellationToken);

                message.ProcessedAt = time.GetUtcNow();
                message.LastError = null;
                OutboxTelemetry.Dispatched.Add(1, new KeyValuePair<string, object?>("type", message.Type));
                OutboxTelemetry.Lag.Record((message.ProcessedAt.Value - message.CreatedAt).TotalSeconds);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                message.Attempts++;
                message.LastError = ex.Message.Length > 2000 ? ex.Message[..2000] : ex.Message;
                message.NextAttemptAt = time.GetUtcNow() + Backoff(message.Attempts, o);
                activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
                OutboxTelemetry.Failed.Add(1, new KeyValuePair<string, object?>("type", message.Type));
                LogPublishFailed(ex, message.Id, message.Attempts);
            }
        }

        await db.SaveChangesAsync(cancellationToken);
        await tx.CommitAsync(cancellationToken);
        return batch.Count;
    }

    internal static TimeSpan Backoff(int attempts, OutboxKitOptions o)
    {
        var delay = o.RetryBaseDelay.TotalMilliseconds * Math.Pow(2, Math.Max(0, attempts - 1));
        return TimeSpan.FromMilliseconds(Math.Min(delay, o.MaxRetryDelay.TotalMilliseconds));
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "Outbox dispatch round failed")]
    private partial void LogDispatchFailed(Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Publishing outbox message {MessageId} failed (attempt {Attempt})")]
    private partial void LogPublishFailed(Exception ex, Guid messageId, int attempt);
}
