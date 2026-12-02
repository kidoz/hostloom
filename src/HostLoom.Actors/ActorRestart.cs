namespace HostLoom.Actors;

// Each supervised cell owns its history across handler replacements.
internal sealed class ActorRestart<TMessage, TReply>
{
    private readonly Queue<long> _attempts = new();
    private readonly int _maxRestarts;
    private readonly TimeSpan _within;

    internal ActorRestart(
        int maxRestarts,
        TimeSpan within,
        Func<IActor<TMessage, TReply>> create,
        TimeSpan backoff
    )
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxRestarts, 1);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(within, TimeSpan.Zero);
        ActorSystem.ValidateTimer(backoff, nameof(backoff));
        _maxRestarts = maxRestarts;
        _within = within;
        Create = create;
        Backoff = backoff;
    }

    internal Func<IActor<TMessage, TReply>> Create { get; }
    internal TimeSpan Backoff { get; }

    internal bool TryReserve(TimeProvider clock)
    {
        var now = clock.GetTimestamp();
        while (_attempts.TryPeek(out var oldest) && clock.GetElapsedTime(oldest, now) >= _within)
            _attempts.Dequeue();
        if (_attempts.Count == _maxRestarts)
            return false;
        _attempts.Enqueue(now);
        return true;
    }
}
