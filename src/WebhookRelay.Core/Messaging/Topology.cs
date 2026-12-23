using System.Globalization;
using RabbitMQ.Client;

namespace WebhookRelay.Core.Messaging;

public sealed class RetryOptions
{
    /// <summary>
    /// Comma-separated waits before each retry, e.g. "10s,1m,5m,30m". After the last one the message goes to the
    /// dead-letter queue. A single string on purpose: .NET configuration MERGES arrays by index across sources
    /// (defaults, appsettings, environment), so an array setting cannot be shortened by an override. A string is
    /// replaced as a whole.
    /// </summary>
    public string Schedule { get; set; } = "10s,1m,5m,30m";

    public TimeSpan[] Delays => [.. Schedule.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).Select(ParseDelay)];

    private static TimeSpan ParseDelay(string s)
    {
        var n = int.Parse(s[..^1], CultureInfo.InvariantCulture);
        return s[^1] switch
        {
            's' => TimeSpan.FromSeconds(n),
            'm' => TimeSpan.FromMinutes(n),
            'h' => TimeSpan.FromHours(n),
            _ => throw new FormatException($"Retry delay '{s}' must end in s, m or h."),
        };
    }
}

/// <summary>
/// Everything in RabbitMQ, in one place.
///
///   producer ─► relay.events (topic) ─► relay.deliveries ─► DeliveryConsumer
///                                          ▲         │ reject
///                 TTL expired: back here ──┘         ▼
///   relay.retry (direct) ─► relay.retry.{ms}     relay.dlx (fanout) ─► relay.deliveries.dlq
///
/// Retry queues have no consumer. A message waits there until its TTL runs out, then RabbitMQ dead-letters it
/// straight back into relay.deliveries. That gives delayed retries without a scheduler and without blocking a worker.
/// Declaring is idempotent: the publisher and the consumer both call DeclareAsync at start-up.
/// </summary>
public static class Topology
{
    public const string EventsExchange = "relay.events";
    public const string DeliveriesQueue = "relay.deliveries";
    public const string RetryExchange = "relay.retry";
    public const string DeadLetterExchange = "relay.dlx";
    public const string DeadLetterQueue = "relay.deliveries.dlq";

    /// <summary>Our own header: how many retries this message has already been through.</summary>
    public const string RetryCountHeader = "x-relay-retry-count";

    /// <summary>The queue name carries the delay, so changing a delay creates a new queue instead of clashing with the old one.</summary>
    public static string RetryQueue(TimeSpan delay) => $"relay.retry.{((long)delay.TotalMilliseconds).ToString(CultureInfo.InvariantCulture)}ms";

    public static async Task DeclareAsync(IChannel ch, RetryOptions retry, CancellationToken ct)
    {
        // Dead-letter side first, so the main queue can point at it.
        await ch.ExchangeDeclareAsync(DeadLetterExchange, ExchangeType.Fanout, durable: true, autoDelete: false, cancellationToken: ct);
        await ch.QueueDeclareAsync(DeadLetterQueue, durable: true, exclusive: false, autoDelete: false,
            arguments: new Dictionary<string, object?> { ["x-queue-type"] = "quorum" }, cancellationToken: ct);
        await ch.QueueBindAsync(DeadLetterQueue, DeadLetterExchange, routingKey: "", cancellationToken: ct);

        await ch.ExchangeDeclareAsync(EventsExchange, ExchangeType.Topic, durable: true, autoDelete: false, cancellationToken: ct);
        await ch.QueueDeclareAsync(DeliveriesQueue, durable: true, exclusive: false, autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum",
                // BasicReject(requeue: false) on this queue sends the message to relay.dlx instead of deleting it.
                ["x-dead-letter-exchange"] = DeadLetterExchange,
            }, cancellationToken: ct);
        await ch.QueueBindAsync(DeliveriesQueue, EventsExchange, routingKey: "#", cancellationToken: ct);

        await ch.ExchangeDeclareAsync(RetryExchange, ExchangeType.Direct, durable: true, autoDelete: false, cancellationToken: ct);
        foreach (var delay in retry.Delays)
        {
            var q = RetryQueue(delay);
            await ch.QueueDeclareAsync(q, durable: true, exclusive: false, autoDelete: false,
                arguments: new Dictionary<string, object?>
                {
                    ["x-message-ttl"] = (long)delay.TotalMilliseconds,
                    // "" is the default exchange: it routes by queue name, so this means "put it back in relay.deliveries".
                    ["x-dead-letter-exchange"] = "",
                    ["x-dead-letter-routing-key"] = DeliveriesQueue,
                }, cancellationToken: ct);
            await ch.QueueBindAsync(q, RetryExchange, routingKey: q, cancellationToken: ct);
        }
    }
}
