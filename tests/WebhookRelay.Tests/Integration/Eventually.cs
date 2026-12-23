namespace WebhookRelay.Tests.Integration;

/// <summary>
/// The system is asynchronous (outbox → broker → worker), so tests wait for a condition instead of sleeping a
/// fixed time. Polls until the check returns a value, or fails with the last seen state after the deadline.
/// </summary>
public static class Eventually
{
    public static async Task<T> Get<T>(Func<Task<T?>> check, TimeSpan? timeout = null, string? because = null) where T : class
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));
        while (true)
        {
            var result = await check();
            if (result is not null) return result;
            if (DateTime.UtcNow > deadline) throw new TimeoutException($"Condition not met in time: {because}");
            await Task.Delay(200);
        }
    }
}
