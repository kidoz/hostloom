namespace HostLoom.Actors;

internal interface IActorCell
{
    Task Completion { get; }
    bool IsOwnedChild { get; }
    void Close(bool discardPending = false);
    void Abort();
}

/// <summary>Owns a bounded population of explicit, process-local actors, including actors being constructed or disposed.</summary>
public sealed class ActorSystem : IAsyncDisposable
{
    private readonly Lock _gate = new();
    private readonly Lock _watchGate = new();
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
            // The escalation trial owns an unnamed child until the parent exits.
            parent.Children.Add(string.Empty, child);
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
        var actor = await ConstructReservedAsync(cell, create).ConfigureAwait(false);
        return StartReserved(cell, actor, restart);
    }

    internal async ValueTask<ActorHandle<TMessage, TReply>> SpawnChildAsync<
        TParent,
        TParentReply,
        TMessage,
        TReply
    >(
        ActorHandle<TParent, TParentReply> owner,
        string name,
        Func<ValueTask<IActor<TMessage, TReply>>> create,
        ActorRestartOptions? options = null
    )
    {
        ArgumentNullException.ThrowIfNull(owner);
        ArgumentNullException.ThrowIfNull(create);
        ArgumentNullException.ThrowIfNull(name);
        if (
            name.Length is < 1 or > 64
            || name.Any(c => !char.IsAsciiLetterOrDigit(c) && c is not '-' and not '_')
        )
            throw new ArgumentException(
                "Expected a single child name of 1–64 ASCII letters, digits, hyphens or underscores.",
                nameof(name)
            );
        var parent = owner.Cell;
        ActorRestart<TMessage, TReply>? restart;
        ActorCell<TMessage, TReply> cell;
        lock (_gate)
        {
            if (_closed)
                throw new ChildSpawnException(ChildSpawnRefusal.SystemClosed);
            if (!_actors.Contains(parent))
                throw new ChildSpawnException(ChildSpawnRefusal.ParentClosed);
            lock (parent.Gate)
            {
                if (!parent.IsAdmissionOpen)
                    throw new ChildSpawnException(ChildSpawnRefusal.ParentClosed);
                if (parent.Children.ContainsKey(name))
                    throw new ChildSpawnException(ChildSpawnRefusal.DuplicateName);
                if (_actors.Count >= _maxActors)
                    throw new ChildSpawnException(ChildSpawnRefusal.Capacity);
                var supervision = parent.Supervision;
                if (supervision is not null && options is not null)
                    throw new InvalidOperationException(
                        "The parent already supplies restart options."
                    );
                options ??= supervision?.Options;
                restart = options is null
                    ? null
                    : new ActorRestart<TMessage, TReply>(options, create);
                if (supervision is null)
                    cell = Reserve<TMessage, TReply>(releaseChild: ReleaseChild);
                else
                {
                    cell = Reserve<TMessage, TReply>(
                        parent.Gate,
                        parent.StopForChildEscalation,
                        ReleaseChild
                    );
                    cell.Join(supervision);
                }
                parent.Children.Add(name, cell);
            }
        }

        var actor = await ConstructReservedAsync(cell, create).ConfigureAwait(false);
        lock (_gate)
            lock (parent.Gate)
            {
                // Even when closure won, the reserved reader owns the new instance
                // and must dispose it before the parent can finish.
                cell.Start(actor, restart);
                if (_closed)
                    throw new ChildSpawnException(ChildSpawnRefusal.SystemClosed);
                if (!parent.IsAdmissionOpen)
                    throw new ChildSpawnException(ChildSpawnRefusal.ParentClosed);
                return new(cell);
            }

        void ReleaseChild(ActorCell<TMessage, TReply> child, Exception? failure)
        {
            lock (_gate)
                lock (parent.Gate)
                {
                    if (
                        parent.IsAdmissionOpen
                        && parent.Children.TryGetValue(name, out var current)
                        && ReferenceEquals(current, child)
                    )
                        parent.Children.Remove(name);
                    Release(child, failure);
                }
        }
    }

    private static async ValueTask<IActor<TMessage, TReply>> ConstructReservedAsync<
        TMessage,
        TReply
    >(ActorCell<TMessage, TReply> cell, Func<ValueTask<IActor<TMessage, TReply>>> create)
    {
        try
        {
            return await create().ConfigureAwait(false)
                ?? throw new InvalidOperationException("The actor factory returned null.");
        }
        catch
        {
            cell.Finish(null);
            throw;
        }
    }

    private ActorCell<TMessage, TReply> Reserve<TMessage, TReply>(
        Lock? gate = null,
        Action<ActorFaultException>? onRestartLimit = null,
        Action<ActorCell<TMessage, TReply>, Exception?>? releaseChild = null
    )
    {
        ActorCell<TMessage, TReply> cell;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            if (_actors.Count >= _maxActors)
                throw new InvalidOperationException("The actor population limit has been reached.");
            cell = new(
                _mailboxCapacity,
                _watchGate,
                _clock,
                _diagnostics,
                releaseChild ?? Release,
                gate,
                onRestartLimit,
                releaseChild is not null || onRestartLimit is not null
            );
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

    private void Release<TMessage, TReply>(ActorCell<TMessage, TReply> cell, Exception? failure)
    {
        lock (_gate)
        {
            _actors.Remove(cell);
            _diagnostics.Release();
            cell.PublishCompletion(failure);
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
