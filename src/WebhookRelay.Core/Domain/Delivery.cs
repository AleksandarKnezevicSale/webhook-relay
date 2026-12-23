namespace WebhookRelay.Core.Domain;

public enum DeliveryStatus { Pending, Succeeded, Retrying, DeadLettered }

/// <summary>
/// One event going to one subscription. The unique (EventId, SubscriptionId) pair is what makes
/// delivery idempotent: if RabbitMQ hands us the same message twice, we find this row and do not send again.
/// </summary>
public sealed class Delivery
{
    public Guid Id { get; init; } = Guid.CreateVersion7();
    public required Guid EventId { get; init; }
    public required Guid SubscriptionId { get; init; }
    public DeliveryStatus Status { get; set; } = DeliveryStatus.Pending;
    public int Attempts { get; set; }
    public int? LastStatusCode { get; set; }
    public string? LastError { get; set; }
    public DateTimeOffset CreatedAt { get; init; } = DateTimeOffset.UtcNow;
    public DateTimeOffset UpdatedAt { get; set; } = DateTimeOffset.UtcNow;
    public DateTimeOffset? DeliveredAt { get; set; }
}
