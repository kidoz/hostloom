namespace HostLoom.Actors;

// Each supervised cell owns its history across handler replacements.
internal sealed class ActorRestart<TMessage, TReply>
{
    private readonly Queue<long> _attempts = new();
    private readonly int _maxRestarts;
    private readonly TimeSpan _within;

    private readonly TimeSpan _initialBackoff;
    private readonly long? _maxMilliseconds;
    private readonly Random _random;
    private long _ceilingMilliseconds;

    internal ActorRestart(
        int maxRestarts,
        TimeSpan within,
        Func<IActor<TMessage, TReply>> create,
        TimeSpan backoff,
        TimeSpan? maxBackoff,
        Random? random
    )
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxRestarts, 1);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(within, TimeSpan.Zero);
        ActorSystem.ValidateTimer(backoff, nameof(backoff));
        _maxRestarts = maxRestarts;
        _within = within;
        Create = create;
        _initialBackoff = backoff;
        _random = random ?? Random.Shared;
        if (maxBackoff is { } maximum)
        {
            ActorSystem.ValidateTimer(maximum, nameof(maxBackoff));
            ArgumentOutOfRangeException.ThrowIfLessThan(backoff, TimeSpan.FromMilliseconds(1));
            ArgumentOutOfRangeException.ThrowIfLessThan(maximum, backoff, nameof(maxBackoff));
            _maxMilliseconds = maximum.Ticks / TimeSpan.TicksPerMillisecond;
        }
    }

    internal Func<IActor<TMessage, TReply>> Create { get; }

    internal bool TryReserve(TimeProvider clock)
    {
        var now = clock.GetTimestamp();
        while (_attempts.TryPeek(out var oldest) && clock.GetElapsedTime(oldest, now) >= _within)
            _attempts.Dequeue();
        if (_attempts.Count == _maxRestarts)
            return false;
        if (_maxMilliseconds is { } maximum)
        {
            // Partial expiry replenishes the budget. A full quiet window resets the delay.
            _ceilingMilliseconds =
                _attempts.Count == 0
                    ? _initialBackoff.Ticks / TimeSpan.TicksPerMillisecond
                    : Math.Min(maximum, _ceilingMilliseconds * 2);
        }
        _attempts.Enqueue(now);
        return true;
    }

    internal TimeSpan GetDelay()
    {
        if (_maxMilliseconds is null)
            return _initialBackoff;

        // Sample at the timer's millisecond resolution, including both endpoints.
        var lower = (_ceilingMilliseconds + 1) / 2;
#pragma warning disable CA5394 // Restart jitter only spreads replacement attempts over time.
        var delay = _random.NextInt64(lower, _ceilingMilliseconds + 1);
#pragma warning restore CA5394
        return TimeSpan.FromMilliseconds(delay);
    }
}
