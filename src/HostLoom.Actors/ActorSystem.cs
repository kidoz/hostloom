namespace HostLoom.Actors;

internal interface IActorCell
{
    Task Completion { get; }
    bool IsOwnedChild { get; }
    void Close();
    void Abort();
}

/// <summary>Owns a bounded population of explicit, process-local actors, including actors being constructed or disposed.</summary>
public sealed class ActorSystem : IAsyncDisposable
{
    private readonly Lock _gate = new();
    private readonly HashSet<IActorCell> _actors = [];
    private readonly int _maxActors;
    private readonly int _mailboxCapacity;
    private readonly TimeSpan _shutdownGracePeriod;
    private readonly TimeProvider _clock;
    private readonly TaskCompletionSource _terminated = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private bool _closed;
    private readonly ActorDiagnostics _diagnostics;

    public ActorSystem(
        int maxActors,
        int mailboxCapacity,
        TimeSpan shutdownGracePeriod,
        TimeProvider? timeProvider = null
    )
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxActors, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(mailboxCapacity, 1);
        ValidateTimer(shutdownGracePeriod, nameof(shutdownGracePeriod));
        _maxActors = maxActors;
        _mailboxCapacity = mailboxCapacity;
        _shutdownGracePeriod = shutdownGracePeriod;
        _clock = timeProvider ?? TimeProvider.System;
        _diagnostics = new();
    }

    public ActorSnapshot Snapshot => _diagnostics.Snapshot;

    internal static void ValidateTimer(TimeSpan duration, string parameter)
    {
        if (duration < TimeSpan.Zero || duration.TotalMilliseconds > uint.MaxValue - 1)
            throw new ArgumentOutOfRangeException(parameter);
    }

    public ActorHandle<TMessage, TReply> Spawn<TMessage, TReply>(
        Func<IActor<TMessage, TReply>> create
    ) => SpawnCore(create, null);

    // Phase-one contract trial. Public spawn and public hosted registrations keep stop-on-fault.
    internal ActorHandle<TMessage, TReply> SpawnWithRestart<TMessage, TReply>(
        int maxRestarts,
        TimeSpan within,
        Func<IActor<TMessage, TReply>> create,
        TimeSpan backoff = default,
        TimeSpan? maxBackoff = null,
        Random? random = null
    ) =>
        SpawnCore(
            create,
            new ActorRestart<TMessage, TReply>(
                new(maxRestarts, within, backoff, maxBackoff),
                () => ValueTask.FromResult(create()),
                random
            )
        );

    private ActorHandle<TMessage, TReply> SpawnCore<TMessage, TReply>(
        Func<IActor<TMessage, TReply>> create,
        ActorRestart<TMessage, TReply>? restart
    )
    {
        ArgumentNullException.ThrowIfNull(create);
        return ConstructReserved(Reserve<TMessage, TReply>(), create, restart);
    }

    private ActorHandle<TMessage, TReply> ConstructReserved<TMessage, TReply>(
        ActorCell<TMessage, TReply> cell,
        Func<IActor<TMessage, TReply>> create,
        ActorRestart<TMessage, TReply>? restart
    )
    {
        IActor<TMessage, TReply> actor;
        try
        {
            actor =
                create() ?? throw new InvalidOperationException("The actor factory returned null.");
        }
        catch
        {
            // The spawn caller owns the construction error. Shutdown only joins the reservation.
            cell.Finish(null);
            throw;
        }

        return StartReserved(cell, actor, restart);
    }

    internal async ValueTask<(
        ActorHandle<TParent, TParentReply> Parent,
        ActorHandle<TChild, TChildReply> Child
    )> SpawnOwnedPairAsync<TParent, TParentReply, TChild, TChildReply>(
        Func<IActor<TParent, TParentReply>> createParent,
        Func<IActor<TChild, TChildReply>> createChild,
        ActorRestartOptions options
    )
    {
        ArgumentNullException.ThrowIfNull(createParent);
        ArgumentNullException.ThrowIfNull(createChild);
        ArgumentNullException.ThrowIfNull(options);
        var restart = new ActorRestart<TChild, TChildReply>(
            options,
            () => ValueTask.FromResult(createChild())
        );
        ActorCell<TParent, TParentReply> parent;
        ActorCell<TChild, TChildReply> child;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            if (_maxActors - _actors.Count < 2)
                throw new InvalidOperationException("The actor population limit has been reached.");
            var pairGate = new Lock();
            parent = Reserve<TParent, TParentReply>(pairGate);
            child = Reserve<TChild, TChildReply>(pairGate, parent.StopForChildEscalation);
            parent.Own(child);
        }

        IActor<TParent, TParentReply> handler;
        try
        {
            handler =
                createParent()
                ?? throw new InvalidOperationException("The actor factory returned null.");
        }
        catch
        {
            child.Finish(null);
            parent.Finish(null);
            throw;
        }

        parent.Start(handler, null);
        try
        {
            var handle = ConstructReserved(child, createChild, restart);
            return (new(parent), handle);
        }
        catch (Exception construction)
        {
            parent.Close();
            try
            {
                await parent.Completion.ConfigureAwait(false);
            }
            catch (Exception cleanup)
            {
                throw new AggregateException(construction, cleanup);
            }
            throw;
        }
    }

    /// <summary>Retains the population reservation until asynchronous construction or failure cleanup finishes.</summary>
    public ValueTask<ActorHandle<TMessage, TReply>> SpawnAsync<TMessage, TReply>(
        Func<ValueTask<IActor<TMessage, TReply>>> create
    ) => SpawnAsync(create, null);

    internal async ValueTask<ActorHandle<TMessage, TReply>> SpawnAsync<TMessage, TReply>(
        Func<ValueTask<IActor<TMessage, TReply>>> create,
        ActorRestartOptions? options
    )
    {
        ArgumentNullException.ThrowIfNull(create);
        var restart = options is null ? null : new ActorRestart<TMessage, TReply>(options, create);
        var cell = Reserve<TMessage, TReply>();
        IActor<TMessage, TReply> actor;
        try
        {
            actor =
                await create().ConfigureAwait(false)
                ?? throw new InvalidOperationException("The actor factory returned null.");
        }
        catch
        {
            cell.Finish(null);
            throw;
        }
        return StartReserved(cell, actor, restart);
    }

    private ActorCell<TMessage, TReply> Reserve<TMessage, TReply>(
        Lock? gate = null,
        Action<ActorFaultException>? onRestartLimit = null
    )
    {
        ActorCell<TMessage, TReply> cell;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            if (_actors.Count >= _maxActors)
                throw new InvalidOperationException("The actor population limit has been reached.");
            cell = new(_mailboxCapacity, _clock, _diagnostics, Release, gate, onRestartLimit);
            _actors.Add(cell);
            _diagnostics.Reserve();
            return cell;
        }
    }

    private ActorHandle<TMessage, TReply> StartReserved<TMessage, TReply>(
        ActorCell<TMessage, TReply> cell,
        IActor<TMessage, TReply> actor,
        ActorRestart<TMessage, TReply>? restart
    )
    {
        lock (_gate)
        {
            // Shutdown has already closed a reserved cell. Its reader will dispose the
            // constructed actor even when spawn can no longer hand it to the caller.
            cell.Start(actor, restart);
            ObjectDisposedException.ThrowIf(_closed, this);
            return new(cell);
        }
    }

    private void Release(IActorCell cell)
    {
        lock (_gate)
        {
            _actors.Remove(cell);
            _diagnostics.Release();
        }
    }

    public Task StopAsync(CancellationToken cancellationToken = default)
    {
        IActorCell[] cells;
        lock (_gate)
        {
            if (_closed)
                return _terminated.Task.WaitAsync(cancellationToken);
            _closed = true;
            cells = _actors.ToArray();
            foreach (var cell in cells)
                cell.Close();
        }
        _ = ShutdownAsync(cells);
        return _terminated.Task.WaitAsync(cancellationToken);
    }

    private async Task ShutdownAsync(IActorCell[] cells)
    {
        // Abort reaches every cell. Each parent joins its child, including cleanup failures.
        var completed = Task.WhenAll(
            cells.Where(cell => !cell.IsOwnedChild).Select(cell => cell.Completion)
        );
        try
        {
            if (!completed.IsCompleted)
            {
                using var timer = new CancellationTokenSource();
                var deadline = Task.Delay(_shutdownGracePeriod, _clock, timer.Token);
                if (await Task.WhenAny(completed, deadline).ConfigureAwait(false) == deadline)
                {
                    foreach (var cell in cells)
                        cell.Abort();
                }
                await timer.CancelAsync().ConfigureAwait(false);
            }
            await completed.ConfigureAwait(false);
        }
        catch (Exception error)
        {
            _diagnostics.Dispose();
            _terminated.SetException(
                completed.Exception?.InnerExceptions ?? new[] { error }.AsReadOnly()
            );
            _ = _terminated.Task.Exception;
            return;
        }
        _diagnostics.Dispose();
        _terminated.SetResult();
    }

    public ValueTask DisposeAsync() => new(StopAsync());
}
