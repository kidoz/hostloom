namespace HostLoom.Transport;

internal static class ReceivePause
{
    private static readonly TimeSpan MaxDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    // A receive deadline can be further away than a single timer can represent.
    // Recheck the deadline after each timer, including when a timer rounds down.
    public static async Task WaitUntilAsync(
        DateTimeOffset resumeAt,
        TimeProvider clock,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var remaining = resumeAt - clock.GetUtcNow();
            if (remaining <= TimeSpan.Zero)
                return;

            var delay = TimeSpan.FromTicks(
                Math.Clamp(remaining.Ticks, TimeSpan.TicksPerMillisecond, MaxDelay.Ticks)
            );
            await Task.Delay(delay, clock, cancellationToken).ConfigureAwait(false);
        }
    }
}
