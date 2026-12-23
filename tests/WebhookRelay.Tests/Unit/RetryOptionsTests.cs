using WebhookRelay.Core.Messaging;

namespace WebhookRelay.Tests.Unit;

public sealed class RetryOptionsTests
{
    [Fact]
    public void Default_schedule_backs_off()
        => Assert.Equal([TimeSpan.FromSeconds(10), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(30)], new RetryOptions().Delays);

    [Fact]
    public void Spaces_and_hours_are_understood()
        => Assert.Equal([TimeSpan.FromSeconds(3), TimeSpan.FromHours(2)], new RetryOptions { Schedule = " 3s , 2h " }.Delays);

    [Fact]
    public void Unknown_unit_is_an_error() => Assert.Throws<FormatException>(() => new RetryOptions { Schedule = "5d" }.Delays);

    [Fact]
    public void Retry_queue_name_carries_the_delay()
        => Assert.Equal("relay.retry.60000ms", Topology.RetryQueue(TimeSpan.FromMinutes(1)));
}
