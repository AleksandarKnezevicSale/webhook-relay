using System.Net;
using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using WebhookRelay.Core.Messaging;
using WebhookRelay.Core.Signing;
using System.Diagnostics;

namespace WebhookRelay.Tests.Integration;

public sealed class DeliveryTests(RelayFixture f) : RelayTestBase(f)
{
    [Fact]
    public async Task Event_goes_through_outbox_and_queue_and_arrives_signed()
    {
        var type = UniqueType();
        const string path = "/hooks/happy";
        ReceiverAnswers(path, 200);
        var sub = await Subscribe(path, type);

        var (status, accepted) = await Publish(type, new { orderId = 42, amount = 19.99 });
        Assert.Equal(HttpStatusCode.Accepted, status);

        var evt = await WaitForDelivery(accepted.Id, "Succeeded");
        Assert.NotNull(evt.PublishedAt);
        Assert.Equal(1, evt.Deliveries[0].Attempts);

        var request = Assert.Single(ReceivedAt(path)).RequestMessage!;
        var headers = request.Headers!.ToDictionary(h => h.Key, h => h.Value.ToString(), StringComparer.OrdinalIgnoreCase);
        Assert.Equal(accepted.Id.ToString(), headers["Relay-Event-Id"]);
        Assert.Equal(type, headers["Relay-Event-Type"]);

        // The receiver can prove the request came from us, using only its secret.
        var body = request.BodyAsBytes!;
        Assert.True(WebhookSignature.Verify(sub.Secret, headers[WebhookSignature.Header], body, DateTimeOffset.UtcNow, TimeSpan.FromMinutes(5)));
        Assert.False(WebhookSignature.Verify("wrong-secret", headers[WebhookSignature.Header], body, DateTimeOffset.UtcNow, TimeSpan.FromMinutes(5)));

        using var json = JsonDocument.Parse(body);
        Assert.Equal(42, json.RootElement.GetProperty("data").GetProperty("orderId").GetInt32());
    }

    [Fact]
    public async Task Concurrent_requests_with_the_same_idempotency_key_create_one_event()
    {
        var type = UniqueType();
        var key = Guid.NewGuid().ToString();

        // Ten requests at the same moment: several get past the "does it exist?" check together,
        // and only the unique index decides the winner. This is the race the try/catch in POST /events handles.
        var results = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => Publish(type, new { n = 1 }, key)));

        Assert.Single(results.Select(r => r.Body.Id).Distinct());
        Assert.Single(results, r => r.Status == HttpStatusCode.Accepted && !r.Body.Duplicate);
        Assert.All(results.Where(r => r.Status != HttpStatusCode.Accepted), r => Assert.True(r.Body.Duplicate));

        await using var db = F.CreateDb();
        Assert.Equal(1, await db.Events.CountAsync(e => e.IdempotencyKey == key, Ct));
        Assert.Equal(1, await db.OutboxMessages.CountAsync(o => o.Type == type, Ct));
    }

    [Fact]
    public async Task Failing_receiver_is_retried_with_backoff_until_it_recovers()
    {
        var type = UniqueType();
        const string path = "/hooks/flaky";
        ReceiverAnswers(path, 500, 500, 200);
        await Subscribe(path, type);

        var (_, accepted) = await Publish(type, new { });
        var evt = await WaitForDelivery(accepted.Id, "Succeeded");

        Assert.Equal(3, evt.Deliveries[0].Attempts);
        Assert.Equal(3, ReceivedAt(path).Count);
    }

    [Fact]
    public async Task Receiver_that_never_recovers_ends_up_dead_lettered()
    {
        var type = UniqueType();
        const string path = "/hooks/down";
        ReceiverAnswers(path, 503);
        await Subscribe(path, type);

        var (_, accepted) = await Publish(type, new { });
        var evt = await WaitForDelivery(accepted.Id, "DeadLettered");

        // 1 first try + one per retry delay ("1s,2s"), then the dead-letter queue.
        var expectedAttempts = 1 + RelayFixture.RetrySchedule.Split(',').Length;
        Assert.Equal(expectedAttempts, evt.Deliveries[0].Attempts);
        Assert.Equal(503, evt.Deliveries[0].LastStatusCode);
        Assert.Equal(expectedAttempts, ReceivedAt(path).Count);
        await WaitForDeadLetter(accepted.Id.ToString());
    }

    [Fact]
    public async Task Duplicate_message_from_the_broker_is_not_sent_twice()
    {
        var typeA = UniqueType();
        var typeB = UniqueType();
        const string path = "/hooks/dedup";
        ReceiverAnswers(path, 200);
        await Subscribe(path, typeA, typeB);

        var (_, a) = await Publish(typeA, new { x = 1 });
        var evtA = await WaitForDelivery(a.Id, "Succeeded");

        // Simulate at-least-once delivery: the same message arrives again (outbox re-publish, lost ack, ...).
        using (var payload = JsonDocument.Parse("""{"x":1}"""))
            await PublishRaw(new EventMessage(a.Id, typeA, payload.RootElement, evtA.CreatedAt));

        // The consumer handles messages in order, so once B is delivered the duplicate of A has been handled too.
        var (_, b) = await Publish(typeB, new { y = 2 });
        await WaitForDelivery(b.Id, "Succeeded");

        var forA = ReceivedAt(path).Count(e => Header(e, "Relay-Event-Id") == a.Id.ToString());
        Assert.Equal(1, forA);
    }

    [Fact]
    public async Task Unreadable_message_goes_straight_to_the_dead_letter_queue()
    {
        var messageId = $"poison-{Guid.NewGuid():N}";
        await PublishRaw(UniqueType(), messageId, Encoding.UTF8.GetBytes("this is not json"));
        await WaitForDeadLetter(messageId);
    }

    [Fact]
    public async Task Dead_lettered_delivery_can_be_redelivered_once_the_receiver_is_back()
    {
        var type = UniqueType();
        const string path = "/hooks/redeliver";
        ReceiverAnswers(path, 503, 503, 503, 200); // down for all 3 attempts, back up afterwards
        await Subscribe(path, type);

        var (_, accepted) = await Publish(type, new { });
        await WaitForDelivery(accepted.Id, "DeadLettered");

        var res = await F.Api.PostAsync($"/events/{accepted.Id}/redeliver", null, Ct);
        Assert.Equal(HttpStatusCode.Accepted, res.StatusCode);

        var evt = await WaitForDelivery(accepted.Id, "Succeeded");
        Assert.Equal(4, evt.Deliveries[0].Attempts);

        // Nothing left to redeliver now.
        var again = await F.Api.PostAsync($"/events/{accepted.Id}/redeliver", null, Ct);
        Assert.Equal(HttpStatusCode.Conflict, again.StatusCode);
    }

    [Fact]
    public async Task One_trace_spans_the_request_the_queue_and_every_webhook_attempt()
    {
        var type = UniqueType();
        const string path = "/hooks/traced";
        ReceiverAnswers(path, 500, 200); // one retry, so the trace must also survive the retry queue
        await Subscribe(path, type);

        // The producer calls us inside its own trace.
        var traceId = ActivityTraceId.CreateRandom();
        var (_, accepted) = await Publish(type, new { }, traceParent: $"00-{traceId}-{ActivitySpanId.CreateRandom()}-01");
        await WaitForDelivery(accepted.Id, "Succeeded");

        // HTTP request → outbox row → RabbitMQ header → consumer → retry queue → consumer → HttpClient → receiver:
        // both webhook calls arrive with a traceparent from the producer's trace.
        var calls = ReceivedAt(path);
        Assert.Equal(2, calls.Count);
        Assert.All(calls, c => Assert.Equal(traceId.ToHexString(), Header(c, "traceparent").Split('-')[1]));
    }
}
