namespace WebhookRelay.Core.Domain;

/// <summary>Something that happened in a producer system, e.g. "payment.succeeded".</summary>
public sealed class Event
{
    public Guid Id { get; init; } = Guid.CreateVersion7();
    public required string Type { get; init; }

    /// <summary>Raw JSON body, stored as jsonb and forwarded to receivers unchanged.</summary>
    public required string Payload { get; init; }

    /// <summary>Optional key from the producer. The same key twice returns the first event instead of creating a duplicate.</summary>
    public string? IdempotencyKey { get; init; }

    public DateTimeOffset CreatedAt { get; init; } = DateTimeOffset.UtcNow;
}
