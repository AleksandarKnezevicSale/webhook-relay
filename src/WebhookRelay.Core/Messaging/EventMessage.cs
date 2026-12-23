using System.Text.Json;

namespace WebhookRelay.Core.Messaging;

/// <summary>What travels through RabbitMQ. The payload is the producer's JSON, untouched.</summary>
public sealed record EventMessage(Guid EventId, string Type, JsonElement Payload, DateTimeOffset CreatedAt);
