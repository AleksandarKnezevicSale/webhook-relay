namespace WebhookRelay.Core.Domain;

/// <summary>
/// Transactional outbox row. It is written in the SAME database transaction as the <see cref="Event"/>,
/// so an event can never be saved without a matching message, or a message be sent for an event that was rolled back.
/// A background publisher later moves these rows to RabbitMQ.
/// </summary>
public sealed class OutboxMessage
{
    public Guid Id { get; init; } = Guid.CreateVersion7();
    public required Guid EventId { get; init; }
    public required string Type { get; init; }
    public DateTimeOffset CreatedAt { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>Set once RabbitMQ has confirmed the message. Null means "still to publish".</summary>
    public DateTimeOffset? PublishedAt { get; set; }

    /// <summary>
    /// W3C traceparent of the request that created the event. The publisher runs later, in another process, with no
    /// HTTP request around it: this column is how the trace survives that gap.
    /// </summary>
    public string? TraceParent { get; init; }

    public int PublishAttempts { get; set; }
    public string? LastError { get; set; }
}
