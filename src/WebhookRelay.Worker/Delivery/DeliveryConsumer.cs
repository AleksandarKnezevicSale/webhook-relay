using System.Diagnostics;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using WebhookRelay.Core.Domain;
using WebhookRelay.Core.Messaging;
using WebhookRelay.Core.Observability;
using WebhookRelay.Core.Persistence;

namespace WebhookRelay.Worker.Delivery;

/// <summary>
/// Reads event messages from RabbitMQ and fans each one out to every matching subscription.
///
/// Idempotency: every (event, subscription) pair has one row in deliveries. If RabbitMQ redelivers a message
/// (the outbox published it twice, or we crashed before the ack), subscriptions already marked Succeeded are skipped.
/// The message is acked only after the database says what happened, so a crash mid-way means "redelivered", never "lost".
/// </summary>
public sealed class DeliveryConsumer(
    IServiceScopeFactory scopes,
    IConnectionFactory rabbit,
    IOptions<RetryOptions> retryOptions,
    ILogger<DeliveryConsumer> log) : BackgroundService
{
    private readonly TimeSpan[] _delays = retryOptions.Value.Delays;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var conn = await rabbit.CreateConnectionAsync("delivery-consumer", ct);
                await using var ch = await conn.CreateChannelAsync(cancellationToken: ct);
                // Separate channel, with confirms, for re-publishing into the retry queues.
                await using var pub = await conn.CreateChannelAsync(
                    new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), ct);
                await Topology.DeclareAsync(ch, retryOptions.Value, ct);
                // Prefetch: at most 10 unacked messages in flight on this consumer. Without it RabbitMQ pushes the
                // whole queue into our memory, and a second consumer instance would get nothing to do.
                await ch.BasicQosAsync(prefetchSize: 0, prefetchCount: 10, global: false, ct);

                var consumer = new AsyncEventingBasicConsumer(ch);
                consumer.ReceivedAsync += (_, ea) => HandleAsync(ch, pub, ea, ct);
                await ch.BasicConsumeAsync(Topology.DeliveriesQueue, autoAck: false, consumer, ct);
                log.LogInformation("Delivery consumer listening on {Queue}", Topology.DeliveriesQueue);

                // Stay here until the connection drops or we are stopped.
                var closed = new TaskCompletionSource();
                conn.ConnectionShutdownAsync += (_, _) => { closed.TrySetResult(); return Task.CompletedTask; };
                await closed.Task.WaitAsync(ct);
                log.LogWarning("RabbitMQ connection closed, reconnecting");
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
            catch (Exception ex)
            {
                log.LogError(ex, "Delivery consumer failed, reconnecting in 5s");
                await Task.Delay(TimeSpan.FromSeconds(5), ct);
            }
        }
    }

    private async Task HandleAsync(IChannel ch, IChannel pub, BasicDeliverEventArgs ea, CancellationToken ct)
    {
        // Continue the trace the publisher put in the message headers. Every webhook HTTP call and every SQL statement
        // below becomes a child span, and HttpClient forwards the traceparent to the receiver.
        using var activity = RelayTelemetry.Source.StartActivity("deliver", ActivityKind.Consumer, RelayTelemetry.Extract(ea.BasicProperties.Headers));
        activity?.SetTag("messaging.system", "rabbitmq");
        activity?.SetTag("messaging.destination.name", Topology.DeliveriesQueue);
        activity?.SetTag("messaging.message.id", ea.BasicProperties.MessageId);

        EventMessage? msg;
        try { msg = JsonSerializer.Deserialize<EventMessage>(ea.Body.Span); }
        catch (JsonException) { msg = null; }
        if (msg is null)
        {
            // Will never parse, so retrying is pointless: reject without requeue. The queue's dead-letter
            // exchange moves it to relay.deliveries.dlq, where a human can look at it.
            log.LogError("Unreadable message {MessageId}, sending to the dead-letter queue", ea.BasicProperties.MessageId);
            activity?.SetStatus(ActivityStatusCode.Error, "unreadable message");
            await ch.BasicRejectAsync(ea.DeliveryTag, requeue: false, ct);
            return;
        }

        var retryCount = RetryCount(ea.BasicProperties);
        var lastAttempt = retryCount >= _delays.Length;
        if (activity is not null)
        {
            activity.DisplayName = $"deliver {msg.Type}";
            activity.SetTag("relay.event_id", msg.EventId.ToString());
            activity.SetTag("relay.retry_count", retryCount);
        }

        bool allDone;
        try
        {
            allDone = await DeliverAsync(msg, lastAttempt, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Our own problem (database down, bug): same treatment as a failed delivery, try again later.
            log.LogError(ex, "Handling event {EventId} failed", msg.EventId);
            allDone = false;
        }

        if (!allDone) activity?.SetStatus(ActivityStatusCode.Error, lastAttempt ? "dead-lettered" : "will retry");

        if (allDone)
        {
            await ch.BasicAckAsync(ea.DeliveryTag, multiple: false, ct);
        }
        else if (!lastAttempt)
        {
            await ScheduleRetryAsync(pub, ea, retryCount, ct);
            // Ack only AFTER the copy is safely in the retry queue (publisher confirm). Crash in between means
            // the message exists twice, never zero times, and the deliveries table absorbs the duplicate.
            await ch.BasicAckAsync(ea.DeliveryTag, multiple: false, ct);
        }
        else
        {
            log.LogError("Event {EventId} failed after {Count} retries, sending to the dead-letter queue", msg.EventId, retryCount);
            await ch.BasicRejectAsync(ea.DeliveryTag, requeue: false, ct);
        }
    }

    private async Task ScheduleRetryAsync(IChannel pub, BasicDeliverEventArgs ea, int retryCount, CancellationToken ct)
    {
        var delay = _delays[retryCount];
        var props = new BasicProperties(ea.BasicProperties)
        {
            Headers = new Dictionary<string, object?>(ea.BasicProperties.Headers ?? new Dictionary<string, object?>())
            {
                [Topology.RetryCountHeader] = retryCount + 1,
            },
        };
        // Point the retry at THIS attempt's span, so in the trace the attempts form a chain: try 1 → try 2 → try 3.
        RelayTelemetry.Inject(Activity.Current, props.Headers);
        await pub.BasicPublishAsync(Topology.RetryExchange, routingKey: Topology.RetryQueue(delay), mandatory: true,
            basicProperties: props, body: ea.Body, cancellationToken: ct);
        log.LogInformation("Retry {Retry}/{Max} for message {MessageId} in {Delay}", retryCount + 1, _delays.Length, ea.BasicProperties.MessageId, delay);
    }

    private static int RetryCount(IReadOnlyBasicProperties props)
        => props.Headers is { } h && h.TryGetValue(Topology.RetryCountHeader, out var v) && v is not null
            ? Convert.ToInt32(v, System.Globalization.CultureInfo.InvariantCulture)
            : 0;

    /// <returns>true when every matching subscription has the event.</returns>
    private async Task<bool> DeliverAsync(EventMessage msg, bool lastAttempt, CancellationToken ct)
    {
        await using var scope = scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<RelayDbContext>();
        var sender = scope.ServiceProvider.GetRequiredService<WebhookSender>();

        var subs = (await db.Subscriptions.AsNoTracking().Where(s => s.IsActive).ToListAsync(ct))
            .Where(s => s.Wants(msg.Type)).ToList();
        if (subs.Count == 0) return true;

        // Body sent to receivers: the producer's payload plus who/what/when.
        var body = JsonSerializer.SerializeToUtf8Bytes(new { id = msg.EventId, type = msg.Type, createdAt = msg.CreatedAt, data = msg.Payload });
        var allDone = true;

        foreach (var sub in subs)
        {
            // Get-or-create the delivery row. ON CONFLICT DO NOTHING makes this safe even if two consumers race.
            await db.Database.ExecuteSqlAsync($"""
                INSERT INTO deliveries ("Id", "EventId", "SubscriptionId", "Status", "Attempts", "CreatedAt", "UpdatedAt")
                VALUES ({Guid.CreateVersion7()}, {msg.EventId}, {sub.Id}, {nameof(DeliveryStatus.Pending)}, 0, now(), now())
                ON CONFLICT ("EventId", "SubscriptionId") DO NOTHING
                """, ct);
            var delivery = await db.Deliveries.FirstAsync(d => d.EventId == msg.EventId && d.SubscriptionId == sub.Id, ct);

            if (delivery.Status == DeliveryStatus.Succeeded)
            {
                log.LogInformation("Event {EventId} already delivered to {SubscriptionId}, skipping", msg.EventId, sub.Id);
                continue;
            }

            var result = await sender.SendAsync(sub, delivery, msg.Type, body, ct);
            delivery.Attempts++;
            delivery.LastStatusCode = result.StatusCode;
            delivery.LastError = result.Error;
            delivery.UpdatedAt = DateTimeOffset.UtcNow;
            if (result.Success)
            {
                delivery.Status = DeliveryStatus.Succeeded;
                delivery.DeliveredAt = DateTimeOffset.UtcNow;
                log.LogInformation("Delivered {EventId} to {Url} ({Status})", msg.EventId, sub.Url, result.StatusCode);
            }
            else
            {
                delivery.Status = lastAttempt ? DeliveryStatus.DeadLettered : DeliveryStatus.Retrying;
                allDone = false;
                log.LogWarning("Delivery of {EventId} to {Url} failed: {Error} (attempt {Attempt})", msg.EventId, sub.Url, result.Error, delivery.Attempts);
            }
            await db.SaveChangesAsync(ct);
        }
        return allDone;
    }
}
