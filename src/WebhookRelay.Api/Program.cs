using System.Diagnostics;
using System.Security.Cryptography;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using OpenTelemetry.Trace;
using WebhookRelay.Core.Domain;
using WebhookRelay.Core.Observability;
using WebhookRelay.Core.Persistence;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddDbContext<RelayDbContext>(o => o.UseRelayDatabase(builder.Configuration.GetConnectionString("Relay")));
builder.Services.AddRelayTelemetry(builder.Configuration, "webhook-relay-api", t => t.AddAspNetCoreInstrumentation());
builder.Services.AddProblemDetails();

var app = builder.Build();
app.UseExceptionHandler();

if (app.Configuration.GetValue<bool>("Database:MigrateOnStartup"))
{
    await using var scope = app.Services.CreateAsyncScope();
    await scope.ServiceProvider.GetRequiredService<RelayDbContext>().Database.MigrateAsync();
}

app.MapGet("/health", () => Results.Ok(new { status = "ok" }));

// ---- Subscriptions -------------------------------------------------------

app.MapPost("/subscriptions", async (CreateSubscription req, RelayDbContext db, CancellationToken ct) =>
{
    if (!Uri.TryCreate(req.Url, UriKind.Absolute, out var uri) || (uri.Scheme != Uri.UriSchemeHttps && uri.Scheme != Uri.UriSchemeHttp))
        return Results.ValidationProblem(new Dictionary<string, string[]> { ["url"] = ["Must be an absolute http(s) URL."] });
    if (req.EventTypes is not { Length: > 0 })
        return Results.ValidationProblem(new Dictionary<string, string[]> { ["eventTypes"] = ["At least one event type, or \"*\"."] });

    var sub = new Subscription
    {
        Url = uri.ToString(),
        EventTypes = req.EventTypes,
        // The secret is shown once, at creation, like an API key.
        Secret = Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(32)),
    };
    db.Subscriptions.Add(sub);
    await db.SaveChangesAsync(ct);
    return Results.Created($"/subscriptions/{sub.Id}", new { sub.Id, sub.Url, sub.EventTypes, sub.Secret });
});

app.MapGet("/subscriptions", async (RelayDbContext db, CancellationToken ct) =>
    await db.Subscriptions.AsNoTracking()
        .OrderBy(s => s.CreatedAt)
        .Select(s => new { s.Id, s.Url, s.EventTypes, s.IsActive, s.CreatedAt })
        .ToListAsync(ct));

// ---- Events ----------------------------------------------------------------

app.MapPost("/events", async (PublishEvent req, HttpRequest http, RelayDbContext db, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(req.Type))
        return Results.ValidationProblem(new Dictionary<string, string[]> { ["type"] = ["Required."] });

    var key = http.Headers["Idempotency-Key"].FirstOrDefault();
    if (key is not null)
    {
        var existing = await db.Events.AsNoTracking().FirstOrDefaultAsync(e => e.IdempotencyKey == key, ct);
        if (existing is not null)
            return Results.Ok(new { existing.Id, existing.Type, duplicate = true });
    }

    var evt = new Event { Type = req.Type, Payload = req.Payload.GetRawText(), IdempotencyKey = key };

    // Both rows are inserted by ONE SaveChanges, which EF Core wraps in ONE database transaction.
    // Either both exist or neither does: this is the whole point of the outbox pattern.
    db.Events.Add(evt);
    // Activity.Current is this HTTP request's span; storing its id lets the worker continue the same trace.
    db.OutboxMessages.Add(new OutboxMessage { EventId = evt.Id, Type = evt.Type, TraceParent = Activity.Current?.Id });

    try
    {
        await db.SaveChangesAsync(ct);
    }
    catch (DbUpdateException) when (key is not null)
    {
        // Two requests with the same key raced past the check above; the unique index stopped the second one.
        var winner = await db.Events.AsNoTracking().FirstAsync(e => e.IdempotencyKey == key, ct);
        return Results.Ok(new { winner.Id, winner.Type, duplicate = true });
    }

    return Results.Accepted($"/events/{evt.Id}", new { evt.Id, evt.Type, duplicate = false });
});

app.MapGet("/events/{id:guid}", async (Guid id, RelayDbContext db, CancellationToken ct) =>
{
    var evt = await db.Events.AsNoTracking().FirstOrDefaultAsync(e => e.Id == id, ct);
    if (evt is null) return Results.NotFound();

    var published = await db.OutboxMessages.AsNoTracking()
        .Where(o => o.EventId == id).Select(o => o.PublishedAt).FirstOrDefaultAsync(ct);
    var deliveries = await db.Deliveries.AsNoTracking()
        .Where(d => d.EventId == id)
        .Select(d => new { d.SubscriptionId, Status = d.Status.ToString(), d.Attempts, d.LastStatusCode, d.LastError, d.DeliveredAt })
        .ToListAsync(ct);

    return Results.Ok(new { evt.Id, evt.Type, evt.CreatedAt, PublishedAt = published, Deliveries = deliveries });
});

// ---- Redelivery -------------------------------------------------------------
// After a receiver was down long enough to exhaust the retries, its deliveries are DeadLettered. Once it is back, an
// operator calls this. It does not touch RabbitMQ at all: it resets the dead-lettered rows to Pending and writes a NEW
// outbox row, in one transaction, so the normal pipeline (publisher → queue → consumer, with fresh retries) takes over.
// Subscriptions that already succeeded are skipped by the consumer as usual, so only the failed ones get it again.
app.MapPost("/events/{id:guid}/redeliver", async (Guid id, RelayDbContext db, CancellationToken ct) =>
{
    var evt = await db.Events.AsNoTracking().FirstOrDefaultAsync(e => e.Id == id, ct);
    if (evt is null) return Results.NotFound();

    await using var tx = await db.Database.BeginTransactionAsync(ct);
    var reset = await db.Deliveries
        .Where(d => d.EventId == id && d.Status == DeliveryStatus.DeadLettered)
        .ExecuteUpdateAsync(s => s
            .SetProperty(d => d.Status, DeliveryStatus.Pending)
            .SetProperty(d => d.UpdatedAt, DateTimeOffset.UtcNow), ct);
    if (reset == 0)
        return Results.Problem(statusCode: StatusCodes.Status409Conflict, title: "Nothing to redeliver",
            detail: "This event has no dead-lettered deliveries.");

    db.OutboxMessages.Add(new OutboxMessage { EventId = evt.Id, Type = evt.Type, TraceParent = Activity.Current?.Id });
    await db.SaveChangesAsync(ct);
    await tx.CommitAsync(ct);
    return Results.Accepted($"/events/{id}", new { evt.Id, redelivering = reset });
});

app.Run();

public sealed record CreateSubscription(string Url, string[] EventTypes);
public sealed record PublishEvent(string Type, JsonElement Payload);

public partial class Program;
