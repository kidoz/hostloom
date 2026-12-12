using System.Threading.Channels;

namespace HostLoom.Actors;

internal sealed class ActorCell<TMessage, TReply> : IActorCell, IActorRef<TMessage, TReply>
{
    private readonly record struct Envelope(
        TMessage Message,
        long Admitted,
        TaskCompletionSource<TReply>? Reply
    );

    private readonly Channel<Envelope> _mailbox;
    private readonly Lock _gate;
    private Action<ActorFaultException>? _onRestartLimit;
    private Dictionary<string, IActorCell>? _children;
    private ActorSupervision.Member? _sibling;
    private ActorFaultException? _childEscalation;
    private readonly TimeProvider _clock;
    private readonly ActorDiagnostics _diagnostics;
    private CancellationTokenSource _stopping = new();
    private readonly TaskCompletionSource _completion = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private Action<ActorCell<TMessage, TReply>, Exception?>? _release;
    private Task? _abortCallbacks;
    private TaskCompletionSource? _admissionClosed;
    private bool _closed;
    private bool _finishing;

    internal ActorCell(
        int capacity,
        TimeProvider clock,
        ActorDiagnostics diagnostics,
        Action<ActorCell<TMessage, TReply>, Exception?> release,
        Lock? gate,
        Action<ActorFaultException>? onRestartLimit,
        bool owned
    )
    {
        _mailbox = Channel.CreateBounded<Envelope>(
            new BoundedChannelOptions(capacity)
            {
                FullMode = BoundedChannelFullMode.Wait,
                AllowSynchronousContinuations = false,
            }
        );
        _gate = gate ?? new();
        _onRestartLimit = onRestartLimit;
        IsOwnedChild = owned;
        _clock = clock;
        _diagnostics = diagnostics;
        _release = release;
    }

    public Task Completion => _completion.Task;

    public bool IsOwnedChild { get; }

    // The system acquires its population lock before this lock. Closing freezes
    // membership so the runner can join every remaining child outside the lock.
    internal Lock Gate => _gate;
    internal Dictionary<string, IActorCell> Children => _children ??= new(StringComparer.Ordinal);
    internal ActorSupervision? Supervision { get; private set; }

    internal void SuperviseChildren(ActorSupervisionScope scope, ActorRestartOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (!Enum.IsDefined(scope))
            throw new ArgumentOutOfRangeException(nameof(scope));
        options.Validate();
        lock (_gate)
        {
            if (_closed || Supervision is not null || _children is { Count: > 0 })
                throw new InvalidOperationException(
                    "Set supervision once on an open parent without children."
                );
            Supervision = new(scope, options);
        }
    }

    internal void Join(ActorSupervision supervision) => _sibling = supervision.Reserve();

    internal ActorFaultException? ChildEscalation
    {
        get
        {
            lock (_gate)
                return _childEscalation;
        }
    }

    // Called with the family's shared admission lock held. The child's completion
    // carries the original fault and any subsequent cleanup errors to its owner.
    internal void StopForChildEscalation(ActorFaultException fault)
    {
        _childEscalation = fault;
        Close();
        DiscardQueued();
    }

    internal bool IsAdmissionOpen
    {
        get
        {
            lock (_gate)
                return !_closed;
        }
    }

    internal void Start(IActor<TMessage, TReply> actor, ActorRestart<TMessage, TReply>? restart)
    {
        if (_sibling is not null)
            _sibling.Published = true;
        // The actor must not inherit a spawning request's AsyncLocal state.
        ThreadPool.UnsafeQueueUserWorkItem(
            static state =>
            {
                _ = state.Cell.RunAsync(state.Actor, state.Restart);
            },
            (Cell: this, Actor: actor, Restart: restart),
            preferLocal: false
        );
    }

    public ActorAdmission TryTell(TMessage message)
    {
        lock (_gate)
            return Admit(new(message, _clock.GetTimestamp(), null));
    }

    public ValueTask<TReply> AskAsync(
        TMessage message,
        TimeSpan timeout,
        CancellationToken cancellationToken = default
    )
    {
        var start = _clock.GetTimestamp();
        ActorSystem.ValidateTimer(timeout, nameof(timeout));
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(timeout, TimeSpan.Zero);
        lock (_gate)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var admitted = _clock.GetTimestamp();
            var remaining = timeout - _clock.GetElapsedTime(start, admitted);
            if (remaining <= TimeSpan.Zero)
            {
                _diagnostics.Timeout();
                throw new TimeoutException();
            }

            var reply = new TaskCompletionSource<TReply>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var admission = Admit(new(message, admitted, reply));
            if (admission != ActorAdmission.Accepted)
                throw new ActorAdmissionException(admission);
            return WaitForReplyAsync(reply.Task, remaining, cancellationToken);
        }
    }

    private async ValueTask<TReply> WaitForReplyAsync(
        Task<TReply> reply,
        TimeSpan remaining,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await reply
                .WaitAsync(remaining, _clock, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            _diagnostics.Timeout();
            throw;
        }
    }

    private ActorAdmission Admit(Envelope envelope)
    {
        if (_closed)
        {
            _diagnostics.Stopped();
            return ActorAdmission.Stopped;
        }
        if (!_mailbox.Writer.TryWrite(envelope))
        {
            _diagnostics.Full();
            return ActorAdmission.Full;
        }
        _diagnostics.Enqueue();
        _sibling?.Wake();
        return ActorAdmission.Accepted;
    }

    public void Close()
    {
        lock (_gate)
        {
            if (_closed)
                return;
            _closed = true;
            LeaveSupervision();
            if (_children is not null)
                foreach (var child in _children.Values)
                    child.Close();
            _admissionClosed?.TrySetResult();
            _mailbox.Writer.TryComplete();
        }
    }

    private void LeaveSupervision()
    {
        _sibling?.Leave();
        _sibling = null;
    }

    public void Abort()
    {
        lock (_gate)
        {
            if (_finishing || _abortCallbacks is not null)
                return;
            // Shutdown closed admission first. Serialize discard with the consumer's take.
            DiscardQueued();
            _abortCallbacks = _stopping.CancelAsync();
        }
    }

    private void DiscardQueued()
    {
        while (_mailbox.Reader.TryRead(out var pending))
        {
            _diagnostics.Discard();
            if (pending.Reply is not null)
                FailReply(pending.Reply, new ActorTerminatedException());
        }
    }

    private static void FailReply(TaskCompletionSource<TReply> reply, Exception error)
    {
        reply.SetException(error);
        // A caller may already have abandoned its wait.
        _ = reply.Task.Exception;
    }

    // Swapping tokens under the admission lock keeps a later abort from racing cleanup
    // of the failed handler. Any in-flight abort has already closed admission.
    private CancellationTokenSource? PrepareRestart(
        ActorRestart<TMessage, TReply>? restart,
        ActorFaultException fault
    )
    {
        lock (_gate)
        {
            if (_closed || restart is null)
            {
                Close();
                return null;
            }
            if (!restart.TryReserve(_clock))
            {
                Close();
                _onRestartLimit?.Invoke(fault);
                return null;
            }
            _sibling?.Fault();
            return ReplaceStoppingToken();
        }
    }

    private CancellationTokenSource ReplaceStoppingToken()
    {
        var previous = _stopping;
        _stopping = new();
        return previous;
    }

    private ValueTask<bool> WaitForTurnAsync()
    {
        if (_sibling is not { } sibling)
            return _mailbox.Reader.WaitToReadAsync();
        lock (_gate)
        {
            if (_closed)
                return _mailbox.Reader.WaitToReadAsync();
            if (sibling.Pending || _mailbox.Reader.TryPeek(out _))
                return ValueTask.FromResult(true);
            return sibling.WaitForWork();
        }
    }

    private async Task<(
        ActorFaultException? Fault,
        CancellationTokenSource PreviousStopping
    )?> RunMailboxAsync(IActor<TMessage, TReply> actor, ActorRestart<TMessage, TReply>? restart)
    {
        var batch = 0;
        while (await WaitForTurnAsync().ConfigureAwait(false))
        {
            Envelope current;
            lock (_gate)
            {
                if (_sibling is { Pending: true })
                    return (null, ReplaceStoppingToken());
                if (!_mailbox.Reader.TryRead(out current))
                    continue;
                _diagnostics.BeginTurn();
            }
            var started = _clock.GetTimestamp();
            try
            {
                var value = await actor
                    .ReceiveAsync(current.Message, _stopping.Token)
                    .ConfigureAwait(false);
                current.Reply?.SetResult(value);
            }
            catch (OperationCanceledException error)
                when (_stopping.IsCancellationRequested
                    && error.CancellationToken == _stopping.Token
                )
            {
                current.Reply?.SetCanceled(_stopping.Token);
            }
            catch (Exception error)
            {
                var fault = new ActorFaultException(error);
                var previousStopping = PrepareRestart(restart, fault);
                if (current.Reply is not null)
                    FailReply(current.Reply, fault);
                _diagnostics.Fault();
                if (previousStopping is null)
                    throw fault;
                return (fault, previousStopping);
            }
            finally
            {
                _diagnostics.EndTurn();
                _diagnostics.RecordTurn(
                    _clock.GetElapsedTime(current.Admitted, started),
                    _clock.GetElapsedTime(started)
                );
            }
            if (++batch == 64)
            {
                batch = 0;
                await Task.Yield();
            }
        }
        return null;
    }

    private async ValueTask<bool> WaitToRestartAsync(TimeSpan backoff)
    {
        if (backoff == TimeSpan.Zero)
            return IsAdmissionOpen;

        Task closed;
        lock (_gate)
        {
            if (_closed)
                return false;
            _admissionClosed ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
            closed = _admissionClosed.Task;
        }
        using var timer = new CancellationTokenSource();
        var elapsed = Task.Delay(backoff, _clock, timer.Token);
        if (await Task.WhenAny(closed, elapsed).ConfigureAwait(false) == closed)
            await timer.CancelAsync().ConfigureAwait(false);
        return IsAdmissionOpen;
    }

    private async Task RunAsync(
        IActor<TMessage, TReply> actor,
        ActorRestart<TMessage, TReply>? restart
    )
    {
        Exception? failure = null;
        var disposeAtExit = true;
        try
        {
            while (await RunMailboxAsync(actor, restart).ConfigureAwait(false) is { } failed)
            {
                failure = failed.Fault;
                disposeAtExit = false;
                using (failed.PreviousStopping)
                    await DisposeActorAsync(actor).ConfigureAwait(false);
                // This check commits the replacement attempt. Close before it vetoes
                // restart; a later close drains through the already committed attempt.
                var delay = failed.Fault is null ? TimeSpan.Zero : restart!.GetDelay();
                if (!await WaitToRestartAsync(delay).ConfigureAwait(false))
                    break;
                actor =
                    await restart!.CreateAsync().ConfigureAwait(false)
                    ?? throw new InvalidOperationException("The actor factory returned null.");
                disposeAtExit = true;
                failure = null;
                Task ready;
                lock (_gate)
                    ready = _sibling?.ReplacementReady() ?? Task.CompletedTask;
                await ready.ConfigureAwait(false);
            }
        }
        catch (Exception error)
        {
            failure = Combine(failure, error);
        }

        Task? callbacks;
        lock (_gate)
        {
            Close();
            DiscardQueued();
            _finishing = true;
            callbacks = _abortCallbacks;
        }
        try
        {
            if (callbacks is not null)
                await callbacks.ConfigureAwait(false);
        }
        catch (Exception error)
        {
            failure = Combine(failure, error);
        }
        if (_children is not null)
        {
            foreach (var child in _children.Values)
            {
                try
                {
                    await child.Completion.ConfigureAwait(false);
                }
                catch (Exception error)
                {
                    failure = Combine(failure, error);
                }
            }
        }
        try
        {
            if (disposeAtExit)
                await DisposeActorAsync(actor).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            failure = Combine(failure, error);
        }
        Finish(failure);
    }

    private static ValueTask DisposeActorAsync(IActor<TMessage, TReply> actor)
    {
        if (actor is IAsyncDisposable asyncDisposable)
            return asyncDisposable.DisposeAsync();
        if (actor is IDisposable disposable)
            disposable.Dispose();
        return ValueTask.CompletedTask;
    }

    private static Exception Combine(Exception? first, Exception second) =>
        first is null ? second : new AggregateException(first, second);

    internal void Finish(Exception? failure)
    {
        lock (_gate)
        {
            _finishing = true;
            _children = null;
            LeaveSupervision();
            Supervision = null;
            _onRestartLimit = null;
            _stopping.Dispose();
        }
        var release = _release!;
        _release = null;
        release(this, failure);
    }

    // Called under the population lock. Continuations always run asynchronously.
    internal void PublishCompletion(Exception? failure)
    {
        if (failure is null)
            _completion.SetResult();
        else
        {
            _completion.SetException(failure);
            _ = Completion.Exception;
        }
    }
}
