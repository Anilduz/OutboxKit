using System.Diagnostics;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace OutboxKit;

public static class DbContextExtensions
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    /// <summary>
    /// Stages <paramref name="message"/> in the outbox. It is written by the same <c>SaveChanges</c>
    /// (and therefore the same transaction) as your entity changes.
    /// </summary>
    public static OutboxMessage AddOutboxMessage<T>(this DbContext db, T message, string type, string? destination = null, TimeProvider? time = null)
    {
        var outbox = new OutboxMessage
        {
            Type = type,
            Destination = destination,
            Payload = JsonSerializer.Serialize(message, Json),
            CreatedAt = (time ?? TimeProvider.System).GetUtcNow(),
        };
        OutboxTelemetry.Inject(Activity.Current, outbox.Headers);
        db.Set<OutboxMessage>().Add(outbox);
        return outbox;
    }

    /// <summary>
    /// Records that <paramref name="consumer"/> handled <paramref name="messageId"/>. Returns <c>false</c> if it
    /// already had: call inside the handler's transaction and skip the work when it returns <c>false</c>.
    /// </summary>
    public static async Task<bool> TryMarkInboxAsync(this DbContext db, Guid messageId, string consumer, CancellationToken cancellationToken = default)
    {
        var table = db.Model.FindEntityType(typeof(InboxMessage))!;
        var name = $"\"{table.GetSchema()}\".\"{table.GetTableName()}\"";

        // The table name comes from the EF model, never from input; values are parameterized.
#pragma warning disable EF1002
        var inserted = await db.Database.ExecuteSqlRawAsync(
            $"INSERT INTO {name} (message_id, consumer, processed_at) VALUES (@id, @consumer, now()) ON CONFLICT DO NOTHING",
            [new NpgsqlParameter("id", messageId), new NpgsqlParameter("consumer", consumer)],
            cancellationToken);
#pragma warning restore EF1002

        if (inserted == 0)
        {
            OutboxTelemetry.InboxDuplicates.Add(1, new KeyValuePair<string, object?>("consumer", consumer));
        }

        return inserted == 1;
    }

    internal static string OutboxTable(this DbContext db)
    {
        var table = db.Model.FindEntityType(typeof(OutboxMessage))
            ?? throw new InvalidOperationException("Call modelBuilder.AddOutboxKit() in OnModelCreating.");
        return $"\"{table.GetSchema()}\".\"{table.GetTableName()}\"";
    }
}
