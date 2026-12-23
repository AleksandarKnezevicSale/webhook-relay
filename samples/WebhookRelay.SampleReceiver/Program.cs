using WebhookRelay.Core.Signing;

// A tiny receiver that shows what a subscriber has to do: verify the signature, ignore repeats, answer 2xx fast.
// Start it with:  dotnet run --project samples/WebhookRelay.SampleReceiver --urls http://localhost:5090
// Set Receiver:Secret to the secret you got when creating the subscription.
// Receiver:FailFirst=N makes it answer 500 to the first N requests, to watch retries.

var app = WebApplication.CreateBuilder(args).Build();
var secret = app.Configuration["Receiver:Secret"] ?? "";
var failFirst = app.Configuration.GetValue<int>("Receiver:FailFirst");
var seen = new System.Collections.Concurrent.ConcurrentDictionary<string, bool>();
var calls = 0;

app.MapPost("/hooks", async (HttpRequest req, ILogger<Program> log) =>
{
    using var ms = new MemoryStream();
    await req.Body.CopyToAsync(ms);
    var body = ms.ToArray();

    if (!WebhookSignature.Verify(secret, req.Headers[WebhookSignature.Header], body, DateTimeOffset.UtcNow, TimeSpan.FromMinutes(5)))
    {
        log.LogWarning("Rejected: bad signature");
        return Results.Unauthorized();
    }

    if (Interlocked.Increment(ref calls) <= failFirst)
    {
        log.LogWarning("Simulating an outage: 500 (call {Call})", calls);
        return Results.StatusCode(500);
    }

    var deliveryId = req.Headers["Relay-Delivery-Id"].ToString();
    if (!seen.TryAdd(deliveryId, true))
    {
        log.LogInformation("Duplicate delivery {DeliveryId}, already processed", deliveryId);
        return Results.Ok();
    }

    log.LogInformation("Received {Type}: {Body}", req.Headers["Relay-Event-Type"].ToString(), System.Text.Encoding.UTF8.GetString(body));
    return Results.Ok();
});

app.Run();
