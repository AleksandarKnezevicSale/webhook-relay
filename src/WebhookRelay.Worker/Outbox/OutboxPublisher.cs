using System.Diagnostics;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using WebhookRelay.Core.Messaging;
using WebhookRelay.Core.Observability;
using WebhookRelay.Core.Persistence;

namespace WebhookRelay.Worker.Outbox;

public sealed class OutboxOptions
{
    public int BatchSize { get; set; } = 50;
    public TimeSpan IdleDelay { get; set; } = TimeSpan.FromSeconds(1);
}

/// <summary>
/// Moves rows from outbox_messages to RabbitMQ.
///
/// Guarantee: AT-LEAST-ONCE. A row is marked published only after RabbitMQ confirms it. If the process dies
/// after the confirm but before the commit, the row is published again on restart, so consumers must be
/// idempotent (step 3). Exactly-once over a network is not possible; at-least-once + idempotency is the standard answer.
/// </summary>
public sealed class OutboxPublisher(
    IServiceScopeFactory scopes,
    IConnectionFactory rabbit,
    IOptions<OutboxOptions> options,
    IOptions<RetryOptions> retry,
    ILogger<OutboxPublisher> log) : BackgroundService
{
    private readonly OutboxOptions _opt = options.Value;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var conn = await rabbit.CreateConnectionAsync("outbox-publisher", ct);
                // Publisher confirms + tracking: BasicPublishAsync only returns once the broker has the message
                // safely, and throws if it was rejected or could not be routed to any queue.
                await using var ch = await conn.CreateChannelAsync(
                    new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), ct);
                await Topology.DeclareAsync(ch, retry.Value, ct);
                log.LogInformation("Outbox publisher connected to RabbitMQ");

                while (!ct.IsCancellationRequested)
                {
                    var published = await PublishBatchAsync(ch, ct);
                    if (published == 0) await Task.Delay(_opt.IdleDelay, ct);
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
            catch (Exception ex)
            {
                // Broker or database down: log, wait, reconnect. Nothing is lost; the rows are still in the outbox.
                log.LogError(ex, "Outbox publisher failed, reconnecting in 5s");
                await Task.Delay(TimeSpan.FromSeconds(5), ct);
            }
        }
    }

    private async Task<int> PublishBatchAsync(IChannel ch, CancellationToken ct)
    {
        await using var scope = scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<RelayDbContext>();
        await using var tx = await db.Database.BeginTransactionAsync(ct);

        // FOR UPDATE locks the rows we picked; SKIP LOCKED makes a second worker skip them instead of waiting.
        // That is what lets us run several publisher instances without sending the same row twice in parallel.
        var batch = await db.OutboxMessages
            .FromSql($"""
                SELECT * FROM outbox_messages
                WHERE "PublishedAt" IS NULL
                ORDER BY "CreatedAt"
                LIMIT {_opt.BatchSize}
                FOR UPDATE SKIP LOCKED
                """)
            .ToListAsync(ct);
        if (batch.Count == 0) return 0;

        var ids = batch.Select(m => m.EventId).ToList();
        var events = await db.Events.AsNoTracking().Where(e => ids.Contains(e.Id)).ToDictionaryAsync(e => e.Id, ct);

        var sent = 0;
        foreach (var msg in batch)
        {
            // Continue the trace of the HTTP request that created the event (see OutboxMessage.TraceParent).
            ActivityContext.TryParse(msg.TraceParent, null, out var parent);
            using var activity = RelayTelemetry.Source.StartActivity($"publish {msg.Type}", ActivityKind.Producer, parent);
            activity?.SetTag("messaging.system", "rabbitmq");
            activity?.SetTag("messaging.destination.name", Topology.EventsExchange);
            activity?.SetTag("messaging.message.id", msg.EventId.ToString());
            try
            {
                var evt = events[msg.EventId];
                using var payload = JsonDocument.Parse(evt.Payload);
                var body = JsonSerializer.SerializeToUtf8Bytes(new EventMessage(evt.Id, evt.Type, payload.RootElement, evt.CreatedAt));
                var props = new BasicProperties
                {
                    Persistent = true,                 // survive a broker restart
                    MessageId = evt.Id.ToString(),     // lets consumers spot redeliveries
                    Type = evt.Type,
                    ContentType = "application/json",
                    Timestamp = new AmqpTimestamp(evt.CreatedAt.ToUnixTimeSeconds()),
                    Headers = new Dictionary<string, object?>(),
                };
                // The trace context rides along as a message header, so the consumer can continue the same trace.
                RelayTelemetry.Inject(activity, props.Headers, fallbackTraceParent: msg.TraceParent);

                await ch.BasicPublishAsync(Topology.EventsExchange, routingKey: evt.Type, mandatory: true, basicProperties: props, body: body, cancellationToken: ct);

                msg.PublishedAt = DateTimeOffset.UtcNow;
                msg.LastError = null;
                sent++;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
                msg.PublishAttempts++;
                msg.LastError = ex.Message[..Math.Min(ex.Message.Length, 1000)];
                log.LogWarning(ex, "Publishing outbox message {Id} failed (attempt {Attempt})", msg.Id, msg.PublishAttempts);
                break; // keep order: stop the batch, retry from this message next round
            }
        }

        await db.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);
        if (sent > 0) log.LogInformation("Published {Count} outbox message(s)", sent);
        return sent;
    }
}
