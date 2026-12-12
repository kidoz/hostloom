namespace HostLoom.Actors;

internal sealed record ActorRestartOptions(
    int MaxRestarts,
    TimeSpan Within,
    TimeSpan Backoff = default,
    TimeSpan? MaxBackoff = null
)
{
    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxRestarts, 1);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(Within, TimeSpan.Zero);
        ActorSystem.ValidateTimer(Backoff, nameof(Backoff));
        if (MaxBackoff is { } maximum)
        {
            ActorSystem.ValidateTimer(maximum, nameof(MaxBackoff));
            ArgumentOutOfRangeException.ThrowIfLessThan(Backoff, TimeSpan.FromMilliseconds(1));
            ArgumentOutOfRangeException.ThrowIfLessThan(maximum, Backoff, nameof(MaxBackoff));
        }
    }
}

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
        ActorRestartOptions options,
        Func<ValueTask<IActor<TMessage, TReply>>> createAsync,
        Random? random = null
    )
    {
        options.Validate();
        _maxRestarts = options.MaxRestarts;
        _within = options.Within;
        CreateAsync = createAsync;
        _initialBackoff = options.Backoff;
        _random = random ?? Random.Shared;
        _maxMilliseconds = options.MaxBackoff?.Ticks / TimeSpan.TicksPerMillisecond;
    }

    internal Func<ValueTask<IActor<TMessage, TReply>>> CreateAsync { get; }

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
