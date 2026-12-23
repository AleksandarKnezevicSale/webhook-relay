namespace WebhookRelay.Core.Domain;

/// <summary>A receiver that wants some event types POSTed to its URL.</summary>
public sealed class Subscription
{
    public Guid Id { get; init; } = Guid.CreateVersion7();
    public required string Url { get; init; }

    /// <summary>Shared secret used to sign every delivery (HMAC-SHA256), so the receiver can verify it came from us.</summary>
    public required string Secret { get; init; }

    /// <summary>Event types this subscription receives. "*" means all.</summary>
    public required string[] EventTypes { get; init; }

    public bool IsActive { get; set; } = true;
    public DateTimeOffset CreatedAt { get; init; } = DateTimeOffset.UtcNow;

    public bool Wants(string eventType) => IsActive && (EventTypes.Contains("*") || EventTypes.Contains(eventType));
}
