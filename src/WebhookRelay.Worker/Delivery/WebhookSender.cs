using System.Net.Http.Headers;
using WebhookRelay.Core.Domain;
using WebhookRelay.Core.Signing;

namespace WebhookRelay.Worker.Delivery;

public sealed record SendResult(bool Success, int? StatusCode, string? Error);

/// <summary>Sends one signed HTTP POST to one subscriber.</summary>
public sealed class WebhookSender(HttpClient http, TimeProvider clock)
{
    public async Task<SendResult> SendAsync(Subscription sub, Core.Domain.Delivery delivery, string eventType, byte[] body, CancellationToken ct)
    {
        using var req = new HttpRequestMessage(HttpMethod.Post, sub.Url) { Content = new ByteArrayContent(body) };
        req.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        req.Headers.Add(WebhookSignature.Header, WebhookSignature.Create(sub.Secret, clock.GetUtcNow().ToUnixTimeSeconds(), body));
        req.Headers.Add("Relay-Event-Id", delivery.EventId.ToString());
        req.Headers.Add("Relay-Event-Type", eventType);
        // Stable per (event, subscription). A careful receiver stores it and ignores repeats, which covers the
        // last gap: we sent it, they processed it, but their 200 got lost on the way back.
        req.Headers.Add("Relay-Delivery-Id", delivery.Id.ToString());

        try
        {
            using var res = await http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, ct);
            return res.IsSuccessStatusCode
                ? new SendResult(true, (int)res.StatusCode, null)
                : new SendResult(false, (int)res.StatusCode, $"HTTP {(int)res.StatusCode}");
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException && !ct.IsCancellationRequested)
        {
            // Connection refused, DNS failure, timeout: all "try again later".
            return new SendResult(false, null, ex.GetType().Name + ": " + ex.Message);
        }
    }
}
