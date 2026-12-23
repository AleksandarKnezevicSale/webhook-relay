using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using RabbitMQ.Client;
using WebhookRelay.Core.Messaging;
using WireMock.Logging;
using WireMock.RequestBuilders;
using WireMock.ResponseBuilders;

namespace WebhookRelay.Tests.Integration;

public sealed record SubscriptionCreated(Guid Id, string Url, string Secret);
public sealed record EventAccepted(Guid Id, string Type, bool Duplicate);
public sealed record DeliveryView(Guid SubscriptionId, string Status, int Attempts, int? LastStatusCode, string? LastError);
public sealed record EventView(Guid Id, string Type, DateTimeOffset CreatedAt, DateTimeOffset? PublishedAt, DeliveryView[] Deliveries);

/// <summary>Small helpers that talk to the system the way a client would: through the public HTTP API.</summary>
public abstract class RelayTestBase(RelayFixture f)
{
    private static readonly HashSet<string> SeenInDeadLetterQueue = [];

    protected RelayFixture F => f;
    protected static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>Every test uses its own event type and receiver path, so tests never see each other's events.</summary>
    protected static string UniqueType() => $"test.{Guid.NewGuid():N}";

    protected async Task<SubscriptionCreated> Subscribe(string path, params string[] eventTypes)
    {
        var res = await f.Api.PostAsJsonAsync("/subscriptions", new { url = f.Receiver.Url + path, eventTypes }, Ct);
        Assert.Equal(HttpStatusCode.Created, res.StatusCode);
        return (await res.Content.ReadFromJsonAsync<SubscriptionCreated>(Ct))!;
    }

    protected async Task<(HttpStatusCode Status, EventAccepted Body)> Publish(string type, object payload, string? idempotencyKey = null,
        string? traceParent = null)
    {
        using var req = new HttpRequestMessage(HttpMethod.Post, "/events") { Content = JsonContent.Create(new { type, payload }) };
        if (idempotencyKey is not null) req.Headers.Add("Idempotency-Key", idempotencyKey);
        if (traceParent is not null) req.Headers.Add("traceparent", traceParent);
        var res = await f.Api.SendAsync(req, Ct);
        return (res.StatusCode, (await res.Content.ReadFromJsonAsync<EventAccepted>(Ct))!);
    }

    protected async Task<EventView> GetEvent(Guid id)
        => (await f.Api.GetFromJsonAsync<EventView>($"/events/{id}", Ct))!;

    /// <summary>Waits until the event's (single) delivery reaches the given status.</summary>
    protected Task<EventView> WaitForDelivery(Guid eventId, string status, TimeSpan? timeout = null)
        => Eventually.Get(async () =>
        {
            var e = await GetEvent(eventId);
            return e.Deliveries is [{ } d] && d.Status == status ? e : null;
        }, timeout, $"event {eventId} delivery to reach {status}");

    /// <summary>
    /// The receiver at this path answers with these status codes in order, then keeps answering with the last one.
    /// Built on WireMock scenarios: each mapping matches one state and moves the scenario to the next.
    /// </summary>
    protected void ReceiverAnswers(string path, params int[] statuses)
    {
        var request = Request.Create().WithPath(path).UsingPost();
        for (var i = 0; i < statuses.Length; i++)
        {
            var mapping = f.Receiver.Given(request).InScenario(path);
            if (i > 0) mapping = mapping.WhenStateIs($"step-{i}");
            if (i < statuses.Length - 1) mapping = mapping.WillSetStateTo($"step-{i + 1}");
            mapping.RespondWith(Response.Create().WithStatusCode(statuses[i]));
        }
    }

    protected static string Header(ILogEntry entry, string name)
        => entry.RequestMessage!.Headers!.First(h => h.Key.Equals(name, StringComparison.OrdinalIgnoreCase)).Value.ToString();

    protected IReadOnlyList<ILogEntry> ReceivedAt(string path)
        => [.. f.Receiver.FindLogEntries(Request.Create().WithPath(path).UsingPost())];

    /// <summary>Publishes raw bytes straight to the events exchange, bypassing the API and the outbox.</summary>
    protected async Task PublishRaw(string routingKey, string messageId, ReadOnlyMemory<byte> body)
    {
        await using var conn = await f.Rabbit.CreateConnectionAsync(Ct);
        await using var ch = await conn.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), Ct);
        var props = new BasicProperties { Persistent = true, MessageId = messageId, ContentType = "application/json" };
        await ch.BasicPublishAsync(Topology.EventsExchange, routingKey, mandatory: true, props, body, Ct);
    }

    protected Task PublishRaw(EventMessage msg)
        => PublishRaw(msg.Type, msg.EventId.ToString(), JsonSerializer.SerializeToUtf8Bytes(msg));

    /// <summary>
    /// Waits until a message with this id shows up in relay.deliveries.dlq. Reads (and removes) everything in the
    /// queue, remembering what it saw, because messages from earlier tests may be in front of ours.
    /// </summary>
    protected async Task WaitForDeadLetter(string messageId)
    {
        await using var conn = await f.Rabbit.CreateConnectionAsync(Ct);
        await using var ch = await conn.CreateChannelAsync(cancellationToken: Ct);
        await Eventually.Get<object>(async () =>
        {
            while (await ch.BasicGetAsync(Topology.DeadLetterQueue, autoAck: true, Ct) is { } msg)
                if (msg.BasicProperties.MessageId is { } id) SeenInDeadLetterQueue.Add(id);
            return SeenInDeadLetterQueue.Contains(messageId) ? new object() : null;
        }, because: $"message {messageId} in the dead-letter queue");
    }
}
