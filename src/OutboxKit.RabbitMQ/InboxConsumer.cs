using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace OutboxKit.RabbitMQ;

/// <summary>Handles one message type. Runs inside a DB transaction together with the inbox record.</summary>
public interface IMessageHandler<in TMessage>
{
    Task HandleAsync(TMessage message, MessageContext context, CancellationToken cancellationToken);
}

public sealed record MessageContext(Guid MessageId, string Type, bool Redelivered, IReadOnlyDictionary<string, string> Headers);

public sealed record ConsumerRegistration(string Queue, string BindingKey, string ConsumerName);

/// <summary>
/// Consumes a queue with manual acks. For each delivery: begin transaction → insert inbox row → run handler →
/// commit → ack. A redelivered message whose inbox row exists is acked without running the handler again.
/// </summary>
public sealed partial class InboxConsumer<TDbContext, TMessage, THandler>(
    RabbitMqConnection connection,
    IServiceScopeFactory scopes,
    ConsumerRegistration registration,
    ILogger<InboxConsumer<TDbContext, TMessage, THandler>> logger) : BackgroundService
    where TDbContext : DbContext
    where THandler : class, IMessageHandler<TMessage>
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private IChannel? _channel;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var conn = await connection.GetAsync(stoppingToken);
        _channel = await conn.CreateChannelAsync(cancellationToken: stoppingToken);
        await _channel.BasicQosAsync(0, connection.Options.Prefetch, global: false, stoppingToken);
        await _channel.QueueDeclareAsync(registration.Queue, durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);
        await _channel.QueueBindAsync(registration.Queue, connection.Options.Exchange, registration.BindingKey, cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += (_, delivery) => HandleDeliveryAsync(delivery, stoppingToken);
        await _channel.BasicConsumeAsync(registration.Queue, autoAck: false, consumer, stoppingToken);

        await Task.Delay(Timeout.Infinite, stoppingToken).ContinueWith(_ => { }, TaskScheduler.Default);
    }

    internal async Task HandleDeliveryAsync(BasicDeliverEventArgs delivery, CancellationToken cancellationToken)
    {
        var headers = ReadHeaders(delivery.BasicProperties.Headers);
        using var activity = OutboxTelemetry.ActivitySource.StartActivity(
            $"{registration.Queue} process", ActivityKind.Consumer, OutboxTelemetry.Extract(headers));
        activity?.SetTag("messaging.consumer.group.name", registration.ConsumerName);

        if (!Guid.TryParse(delivery.BasicProperties.MessageId, out var messageId))
        {
            LogMissingMessageId(registration.Queue);
            await _channel!.BasicNackAsync(delivery.DeliveryTag, multiple: false, requeue: false, cancellationToken);
            return;
        }

        activity?.SetTag("messaging.message.id", messageId.ToString());

        try
        {
            await using var scope = scopes.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<TDbContext>();
            await using var tx = await db.Database.BeginTransactionAsync(cancellationToken);

            if (await db.TryMarkInboxAsync(messageId, registration.ConsumerName, cancellationToken))
            {
                var message = JsonSerializer.Deserialize<TMessage>(Encoding.UTF8.GetString(delivery.Body.Span), Json)
                    ?? throw new InvalidOperationException("Message body deserialized to null.");
                var handler = scope.ServiceProvider.GetRequiredService<THandler>();
                await handler.HandleAsync(message, new MessageContext(messageId, delivery.BasicProperties.Type ?? "", delivery.Redelivered, headers), cancellationToken);
                await db.SaveChangesAsync(cancellationToken);
            }
            else
            {
                activity?.SetTag("outboxkit.inbox.duplicate", true);
                LogDuplicate(messageId, registration.ConsumerName);
            }

            await tx.CommitAsync(cancellationToken);
            await _channel!.BasicAckAsync(delivery.DeliveryTag, multiple: false, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            LogHandlerFailed(ex, messageId);

            // Retry once via requeue; a second failure goes to the queue's dead-letter exchange if configured.
            await _channel!.BasicNackAsync(delivery.DeliveryTag, multiple: false, requeue: !delivery.Redelivered, cancellationToken);
        }
    }

    private static Dictionary<string, string> ReadHeaders(IDictionary<string, object?>? headers)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        if (headers is null)
        {
            return result;
        }

        foreach (var (key, value) in headers)
        {
            if (value is byte[] bytes)
            {
                result[key] = Encoding.UTF8.GetString(bytes);
            }
            else if (value is string s)
            {
                result[key] = s;
            }
        }

        return result;
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);
        if (_channel is not null)
        {
            await _channel.CloseAsync(cancellationToken);
            await _channel.DisposeAsync();
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Rejecting delivery without a valid MessageId on {Queue}")]
    private partial void LogMissingMessageId(string queue);

    [LoggerMessage(Level = LogLevel.Information, Message = "Skipping duplicate message {MessageId} for {Consumer}")]
    private partial void LogDuplicate(Guid messageId, string consumer);

    [LoggerMessage(Level = LogLevel.Error, Message = "Handler failed for message {MessageId}")]
    private partial void LogHandlerFailed(Exception ex, Guid messageId);
}
