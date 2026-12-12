using HostLoom.Actors;

namespace HostLoom.Tests;

// Spawn one probe per actor. Its first turn stays inside the real mailbox handler until released.
internal sealed class ActorTestProbe<TMessage, TReply>(
    int entryLimit,
    TimeSpan waitBound,
    Func<TMessage, TReply> reply
) : IActor<TMessage, TReply>
{
    private readonly Lock _gate = new();
    private readonly List<TMessage> _entries = [];
    private readonly Dictionary<int, TaskCompletionSource<TMessage>> _pending = [];
    private readonly TaskCompletionSource _release = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    internal TMessage[] Entries
    {
        get
        {
            lock (_gate)
                return [.. _entries];
        }
    }

    internal Task WaitForFirstEntryAsync(CancellationToken cancellationToken) =>
        WaitForEntryAsync(0, cancellationToken);

    // Concurrent observers share a signal for the same zero-based entry,
    // but cancel their waits independently.
    internal Task<TMessage> WaitForEntryAsync(int index, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(index);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(index, entryLimit);
        lock (_gate)
        {
            if (index < _entries.Count)
                return Task.FromResult(_entries[index]);
            if (!_pending.TryGetValue(index, out var signal))
            {
                signal = new(TaskCreationOptions.RunContinuationsAsynchronously);
                _pending.Add(index, signal);
            }
            return signal.Task.WaitAsync(waitBound, cancellationToken);
        }
    }

    internal void Release() => _release.TrySetResult();

    public async ValueTask<TReply> ReceiveAsync(TMessage message, CancellationToken stopping)
    {
        bool first;
        lock (_gate)
        {
            if (_entries.Count >= entryLimit)
                throw new InvalidOperationException(
                    "The actor probe exceeded its observation limit."
                );
            _entries.Add(message);
            first = _entries.Count == 1;
            if (_pending.Remove(_entries.Count - 1, out var signal))
                signal.SetResult(message);
        }
        if (first)
            await _release.Task.WaitAsync(waitBound, stopping);
        return reply(message);
    }
}
