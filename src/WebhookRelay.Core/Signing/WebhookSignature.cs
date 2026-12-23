using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace WebhookRelay.Core.Signing;

/// <summary>
/// Signs and verifies webhook bodies, in the same style as Stripe:
///   Relay-Signature: t=1735000000,v1=5f2b...
/// v1 = hex(HMAC-SHA256(secret, "{t}.{body}")).
/// The timestamp is part of what is signed, so an attacker who captures one request cannot replay it
/// days later: the receiver rejects anything older than a few minutes.
/// </summary>
public static class WebhookSignature
{
    public const string Header = "Relay-Signature";

    public static string Create(string secret, long unixTimestamp, ReadOnlySpan<byte> body)
        => $"t={unixTimestamp.ToString(CultureInfo.InvariantCulture)},v1={Compute(secret, unixTimestamp, body)}";

    public static bool Verify(string secret, string? header, ReadOnlySpan<byte> body, DateTimeOffset now, TimeSpan tolerance)
    {
        if (string.IsNullOrEmpty(header)) return false;

        long? t = null;
        string? v1 = null;
        foreach (var part in header.Split(',', StringSplitOptions.TrimEntries))
        {
            if (part.StartsWith("t=", StringComparison.Ordinal) && long.TryParse(part[2..], NumberStyles.None, CultureInfo.InvariantCulture, out var ts)) t = ts;
            else if (part.StartsWith("v1=", StringComparison.Ordinal)) v1 = part[3..];
        }
        if (t is null || v1 is null) return false;
        if ((now - DateTimeOffset.FromUnixTimeSeconds(t.Value)).Duration() > tolerance) return false;

        var expected = Encoding.ASCII.GetBytes(Compute(secret, t.Value, body));
        var actual = Encoding.ASCII.GetBytes(v1);
        // Constant-time comparison: a normal == stops at the first different byte, and the time it takes
        // leaks how many leading characters were right. FixedTimeEquals always takes the same time.
        return CryptographicOperations.FixedTimeEquals(expected, actual);
    }

    private static string Compute(string secret, long t, ReadOnlySpan<byte> body)
    {
        var prefix = Encoding.UTF8.GetBytes($"{t.ToString(CultureInfo.InvariantCulture)}.");
        var data = new byte[prefix.Length + body.Length];
        prefix.CopyTo(data, 0);
        body.CopyTo(data.AsSpan(prefix.Length));
        return Convert.ToHexStringLower(HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), data));
    }
}
