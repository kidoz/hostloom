namespace HostLoom.Actors;

internal readonly record struct Terminated<TMessage, TReply>(
    IActorRef<TMessage, TReply> Target,
    Exception? Failure
);

internal enum WatchResult
{
    Accepted,
    AlreadyWatching,
    Full,
    Stopped,
}

// One lock per system orders registration, cancellation and terminal publication.
// Never acquire an actor lock or run application code while holding this lock.
internal sealed class ActorLifetime(Lock gate)
{
    private readonly TaskCompletionSource _completion = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private HashSet<IActorWatcher>? _watchers;

    internal Lock Gate => gate;
    internal Task Completion => _completion.Task;
    internal int WatcherCount
    {
        get
        {
            lock (Gate)
                return _watchers?.Count ?? 0;
        }
    }

    internal void Register(IActorWatcher watcher)
    {
        if (Completion.IsCompleted)
            watcher.Notify(this);
        else
            (_watchers ??= []).Add(watcher);
    }

    internal void Remove(IActorWatcher watcher) => _watchers?.Remove(watcher);

    internal void Publish(Exception? failure)
    {
        lock (Gate)
        {
            if (failure is null)
                _completion.SetResult();
            else
            {
                _completion.SetException(failure);
                _ = Completion.Exception;
            }
            if (_watchers is null)
                return;
            foreach (var watcher in _watchers)
                watcher.Notify(this);
            _watchers = null;
        }
    }
}

internal interface IActorWatcher
{
    void Notify(ActorLifetime target);
}

// Live registrations and committed notifications share a single capacity limit.
// Only the watcher runner takes a notification and invokes its protocol adapter.
internal sealed class ActorWatches<TMessage>(Lock gate, int capacity, Action wake) : IActorWatcher
{
    private readonly Dictionary<ActorLifetime, Func<TMessage>> _adapters = [];
    private readonly Queue<ActorLifetime> _pending = [];

    internal WatchResult Watch(ActorLifetime target, Func<TMessage> adapt)
    {
        lock (gate)
        {
            if (_adapters.ContainsKey(target))
                return WatchResult.AlreadyWatching;
            if (_adapters.Count >= capacity)
                return WatchResult.Full;
            _adapters.Add(target, adapt);
            target.Register(this);
            return WatchResult.Accepted;
        }
    }

    internal bool Unwatch(ActorLifetime target)
    {
        lock (gate)
        {
            if (target.Completion.IsCompleted || !_adapters.Remove(target))
                return false;
            target.Remove(this);
            return true;
        }
    }

    public void Notify(ActorLifetime target)
    {
        _pending.Enqueue(target);
        wake();
    }

    internal bool HasPending
    {
        get
        {
            lock (gate)
                return _pending.Count != 0;
        }
    }

    internal Func<TMessage>? Take()
    {
        lock (gate)
        {
            if (!_pending.TryDequeue(out var target))
                return null;
            var adapt = _adapters[target];
            _adapters.Remove(target);
            return adapt;
        }
    }

    internal void Close()
    {
        lock (gate)
        {
            foreach (var target in _adapters.Keys)
            {
                if (target.Completion.IsCompleted)
                    continue;
                target.Remove(this);
                _adapters.Remove(target);
            }
        }
    }
}
