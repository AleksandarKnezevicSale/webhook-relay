# Webhook Relay

A small, production-shaped webhook delivery service in .NET 10. Producers post events over HTTP. The relay
stores them, publishes them through RabbitMQ and delivers them to subscribers as signed HTTP callbacks. Failed
deliveries are retried with backoff and dead-lettered when retries run out.

The goal is a system that **never loses an event and never double-sends one to a receiver that already has it**,
even when the broker, the database, the worker or the receiver fails halfway.

```mermaid
flowchart LR
    P[Producer] -->|POST /events<br/>Idempotency-Key| API
    subgraph Postgres
        E[(events)]
        O[(outbox_messages)]
        D[(deliveries)]
    end
    API -->|one transaction| E & O
    O -->|OutboxPublisher<br/>FOR UPDATE SKIP LOCKED<br/>publisher confirms| X{{relay.events<br/>topic exchange}}
    X --> Q[[relay.deliveries<br/>quorum queue]]
    Q -->|DeliveryConsumer<br/>manual ack| W[Worker]
    W -->|signed POST| R[Receiver]
    W -->|state| D
    W -->|failed: copy + delay| RQ[[relay.retry.10000ms<br/>relay.retry.60000ms<br/>…]]
    RQ -->|TTL expires| Q
    Q -->|retries exhausted<br/>or unreadable| DLQ[[relay.deliveries.dlq]]
```

## What it shows

| Concern | How it is handled |
|---|---|
| Event saved but never published (crash between DB write and publish) | **Transactional outbox**: the event and its outbox row are written in one transaction. A background publisher moves outbox rows to RabbitMQ. |
| Producer retries the same request | **`Idempotency-Key`** header, checked in code and enforced by a unique index. Concurrent duplicates are resolved by catching the constraint violation. |
| Marked as published, but the broker never got it | **Publisher confirms** + `mandatory` publishing. A row is marked published only after the broker confirms it. |
| Two publisher instances picking the same rows | `SELECT … FOR UPDATE SKIP LOCKED`: each instance claims different rows, so the publisher scales out. |
| Broker restarts | Durable **quorum queues** and persistent messages. |
| The same message delivered twice (at-least-once) | **Idempotent consumer**: one `deliveries` row per (event, subscription), created with `INSERT … ON CONFLICT DO NOTHING`. Subscriptions already `Succeeded` are skipped. Receivers also get a stable `Relay-Delivery-Id`. |
| Worker crashes mid-delivery | **Manual ack**, sent only after the result is stored. A crash means redelivery, not loss. |
| Receiver is down | **Delayed retries without a scheduler**: the failed message is copied into a TTL queue (`10s → 1m → 5m → 30m`), and when the TTL expires RabbitMQ dead-letters it back into the main queue. The worker never sleeps. |
| Receiver stays down | After the last retry the message goes to the **dead-letter queue** and the delivery is `DeadLettered`. `POST /events/{id}/redeliver` replays it through the outbox once the receiver is back. |
| Message that can never be processed (poison) | Rejected without requeue, straight to the DLQ, so it cannot block the queue. |
| Receiver needs to trust the request | **HMAC-SHA256 signature** with a timestamp (`Relay-Signature: t=…,v1=…`), checked in constant time with a 5-minute tolerance against replay. |
| Slow receiver | Typed `HttpClient` from `IHttpClientFactory` with a hard 10 s timeout. Prefetch 10 limits the work in flight. |
| "Where did this event go?" | **OpenTelemetry**: one trace runs from the HTTP request through the outbox and RabbitMQ to every webhook attempt, retries included. See below. |

### Tracing across the gaps

HTTP instrumentation alone loses the trace twice. The first gap is the outbox table: the publisher runs later,
outside any request. The second is RabbitMQ. The relay closes both:

1. The API stores the request's W3C `traceparent` in `outbox_messages.TraceParent`.
2. The publisher starts its span from it and sends the context as an AMQP header.
3. The consumer continues the trace from that header. Retries carry the context of the attempt before them, so attempts
   form a chain.
4. `HttpClient` forwards `traceparent` to the receiver, so the receiver can join the same trace.

SQL spans are recorded only inside a traced operation. Otherwise the outbox poller would create an empty trace
every second.

A delivery that failed once and succeeded on retry, as shown in Jaeger:

```
webhook-relay-api      POST /events
webhook-relay-api        postgresql (INSERT event + outbox, one transaction)
webhook-relay-worker   publish order.paid                     +1.0 s
webhook-relay-worker     deliver order.paid          ERROR    +1.1 s
webhook-relay-worker       POST → receiver           500
webhook-relay-worker       deliver order.paid                 +11.2 s  (after the 10 s retry queue)
webhook-relay-worker         POST → receiver         200
```

## Run it

Requirements: Docker and the .NET 10 SDK.

**Everything in containers:**

```bash
docker compose --profile app up -d --build
# API: http://localhost:8080   RabbitMQ UI: http://localhost:15672 (guest/guest)   Jaeger: http://localhost:16686
```

**Or run the infrastructure in Docker and the code from your IDE:**

```bash
docker compose up -d                                   # Postgres, RabbitMQ, Jaeger
dotnet run --project src/WebhookRelay.Api --urls http://localhost:5080
dotnet run --project src/WebhookRelay.Worker
```

**Try it** (port 8080 when using containers, 5080 when running locally):

```bash
# 1. Subscribe. Keep the secret, it is shown only once.
#    From containers, use http://host.docker.internal:5090/hooks as the URL.
curl -s -X POST localhost:8080/subscriptions -H 'content-type: application/json' \
  -d '{"url":"http://localhost:5090/hooks","eventTypes":["order.paid"]}'

# 2. Start the sample receiver. It verifies signatures; FailFirst=2 makes it return 500 twice, to watch the retries.
dotnet run --project samples/WebhookRelay.SampleReceiver --urls http://0.0.0.0:5090 \
  --Receiver:Secret=<secret> --Receiver:FailFirst=2

# 3. Publish an event. Sending it again with the same key returns the same event.
curl -s -X POST localhost:8080/events -H 'content-type: application/json' -H 'Idempotency-Key: order-7-paid' \
  -d '{"type":"order.paid","payload":{"orderId":7,"amount":49.90}}'

# 4. Follow it.
curl -s localhost:8080/events/<id>
```

Shorter retry delays for experiments: `dotnet run --project src/WebhookRelay.Worker --Retry:Schedule=3s,6s`.

## API

| Method | Path | |
|---|---|---|
| `POST` | `/subscriptions` | `{url, eventTypes}`. `"*"` means every type. Returns the signing secret once. |
| `GET` | `/subscriptions` | List subscriptions. |
| `POST` | `/events` | `{type, payload}` + optional `Idempotency-Key`. `202` when new, `200` with `duplicate: true` when the key was seen before. |
| `GET` | `/events/{id}` | Event, publish time and every delivery with status and attempts. |
| `POST` | `/events/{id}/redeliver` | Resets dead-lettered deliveries and queues the event again. `409` if there is nothing to redeliver. |

## Verifying a webhook (receiver side)

```csharp
var body = await ReadBodyBytes(request);
var ok = WebhookSignature.Verify(secret, request.Headers["Relay-Signature"], body,
                                 DateTimeOffset.UtcNow, tolerance: TimeSpan.FromMinutes(5));
// Then dedupe on the Relay-Delivery-Id header: the relay guarantees at-least-once, not exactly-once.
```

`samples/WebhookRelay.SampleReceiver` is a complete receiver.

## Tests

```bash
dotnet test
```

The integration tests start PostgreSQL and RabbitMQ in throwaway containers (**Testcontainers**). They run the API
in memory and the worker with the same DI setup as production, and use **WireMock.Net** as the receiver. Nothing inside
the relay is mocked. They cover the following:

- an event goes through outbox → queue → worker and arrives signed;
- 10 concurrent requests with one `Idempotency-Key` create exactly one event;
- a receiver that fails twice is retried with backoff until it succeeds;
- a receiver that never recovers ends up `DeadLettered`, and the message is in the DLQ;
- a message the broker delivers twice is sent to the receiver once;
- an unreadable message goes straight to the DLQ;
- a dead-lettered delivery can be redelivered once the receiver is back;
- the producer's trace id reaches the receiver on every attempt, through the outbox, the broker and the retry queue.

Unit tests cover signature verification (tampering, wrong secret, replay window) and the retry schedule.
CI (GitHub Actions) runs everything on every push and pull request, and builds both Docker images.

## Project layout

```
src/WebhookRelay.Core     domain, EF Core model + migrations, RabbitMQ topology, signing, telemetry
src/WebhookRelay.Api      minimal API: subscriptions, events, redelivery
src/WebhookRelay.Worker   OutboxPublisher + DeliveryConsumer (two hosted services)
samples/…SampleReceiver   a receiver that verifies signatures and can simulate outages
tests/WebhookRelay.Tests  integration (Testcontainers, WireMock) and unit tests
```

## Deliberate limits

This is a demo of delivery guarantees, not a finished product. A real deployment would add:

- authentication on the API and per-tenant subscriptions;
- secrets encrypted at rest (they are stored in plain text here);
- per-receiver rate limiting and a circuit breaker, so one dead receiver does not use up retry capacity;
- ordering per subscription, which at-least-once delivery with retries does not guarantee;
- cleanup of old outbox rows and events.
