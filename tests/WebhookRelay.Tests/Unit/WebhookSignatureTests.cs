using System.Text;
using WebhookRelay.Core.Signing;

namespace WebhookRelay.Tests.Unit;

public sealed class WebhookSignatureTests
{
    private const string Secret = "s3cr3t";
    private static readonly byte[] Body = Encoding.UTF8.GetBytes("""{"id":"1","type":"order.paid"}""");
    private static readonly DateTimeOffset Now = DateTimeOffset.FromUnixTimeSeconds(1_766_000_000);
    private static readonly TimeSpan Tolerance = TimeSpan.FromMinutes(5);

    private static string Sign(DateTimeOffset at, byte[]? body = null) => WebhookSignature.Create(Secret, at.ToUnixTimeSeconds(), body ?? Body);

    [Fact]
    public void Valid_signature_verifies() => Assert.True(WebhookSignature.Verify(Secret, Sign(Now), Body, Now, Tolerance));

    [Fact]
    public void Changed_body_fails()
        => Assert.False(WebhookSignature.Verify(Secret, Sign(Now), Encoding.UTF8.GetBytes("""{"id":"1","type":"order.refunded"}"""), Now, Tolerance));

    [Fact]
    public void Wrong_secret_fails() => Assert.False(WebhookSignature.Verify("other", Sign(Now), Body, Now, Tolerance));

    [Fact]
    public void Old_signature_is_rejected_as_a_replay()
        => Assert.False(WebhookSignature.Verify(Secret, Sign(Now - TimeSpan.FromMinutes(6)), Body, Now, Tolerance));

    [Fact]
    public void Signature_within_tolerance_is_accepted()
        => Assert.True(WebhookSignature.Verify(Secret, Sign(Now - TimeSpan.FromMinutes(4)), Body, Now, Tolerance));

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("garbage")]
    [InlineData("t=abc,v1=00")]
    [InlineData("t=1766000000")]
    public void Malformed_header_fails(string? header) => Assert.False(WebhookSignature.Verify(Secret, header, Body, Now, Tolerance));
}
