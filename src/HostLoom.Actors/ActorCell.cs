using System.Diagnostics;
using System.Threading.Channels;

namespace HostLoom.Actors;

internal sealed class ActorCell<TMessage, TReply>
    : IActorCell,
        IActorRef<TMessage, TReply>,
        IWaitingActorRef<TMessage>
{
    private readonly record struct Envelope(
        TMessage Message,
        long Admitted,
        TaskCompletionSource<TReply>? Reply,
        ActorTrace? Trace
    );

    private readonly Channel<Envelope> _mailbox;
    private ActorTrace? _tailTrace;
    private readonly Lock _gate;
    private Action<ActorFaultException>? _onRestartLimit;
    private Dictionary<string, IActorCell>? _children;
    private ActorSupervision.Member? _sibling;
    private ActorFaultException? _childEscalation;
    private readonly TimeProvider _clock;
    private readonly ActorDiagnostics _diagnostics;
    private CancellationTokenSource _stopping = new();
    private readonly int _capacity;
    private LinkedList<WaitingTell<TMessage>>? _waiting;
    private ActorWatches<TMessage>? _watches;
    private TaskCompletionSource? _idle;
    private TaskCompletionSource<bool>? _started;
    private Action<ActorCell<TMessage, TReply>, Exception?>? _release;
    private Task? _abortCallbacks;
    private TaskCompletionSource? _admissionClosed;
    private bool _closed;
    private bool _restarting;
    private bool _priorityStop;
    private bool _finishing;

    internal ActorCell(
        int capacity,
        Lock watchGate,
        TimeProvider clock,
        ActorDiagnostics diagnostics,
        Action<ActorCell<TMessage, TReply>, Exception?> release,
        Lock? gate,
        Action<ActorFaultException>? onRestartLimit,
        bool owned
    )
    {
        Lifetime = new(watchGate);
        _capacity = capacity;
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

    internal ActorLifetime Lifetime { get; }
    public Task Completion => Lifetime.Completion;

    internal WatchResult Watch(ActorLifetime target, Func<TMessage> adapt)
    {
        if (target == Lifetime || target.Gate != Lifetime.Gate)
            throw new ArgumentException("Watch another actor in the same system.", nameof(target));
        lock (_gate)
        {
            if (_closed)
                return WatchResult.Stopped;
            _watches ??= new(Lifetime.Gate, _capacity, Wake);
            return _watches.Watch(target, adapt);
        }
    }

    internal bool Unwatch(ActorLifetime target)
    {
        lock (_gate)
            return _watches?.Unwatch(target) == true;
    }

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

    internal void Join(ActorSupervision supervision) => _sibling = supervision.Reserve(Wake);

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

    // Sample one cell without taking a turn, reserving space or recording a send.
    internal (bool Open, bool Full, bool Restarting) InspectAdmission()
    {
        lock (_gate)
            return (
                !_closed,
                _mailbox.Reader.Count == _capacity,
                _restarting || _sibling?.RestartReason is not null
            );
    }

    internal void Start(IActor<TMessage, TReply> actor, ActorRestart<TMessage, TReply>? restart)
    {
        if (_sibling is not null)
            _sibling.Published = true;
        // A reservation that lost publication to shutdown only owns disposal.
        if (actor is IActorLifecycle && IsAdmissionOpen)
            _started = new(TaskCreationOptions.RunContinuationsAsynchronously);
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

    internal async ValueTask WaitForStartAsync(CancellationToken cancellationToken)
    {
        if (_started is null)
            return;
        if (!await _started.Task.WaitAsync(cancellationToken).ConfigureAwait(false))
            await Completion.ConfigureAwait(false);
        ObjectDisposedException.ThrowIf(!IsAdmissionOpen, this);
    }

    // Admission and dequeue share the gate, so a full mailbox cannot gain
    // space before TryWrite. A refusal needs no heap copy of the captured parent.
    private ActorTrace? TraceForAdmission(ActivityContext? parent) =>
        parent is null || _closed || _mailbox.Reader.Count == _capacity
            ? null
            : ActorTrace.Share(parent, _tailTrace);

    public ActorAdmission TryTell(TMessage message)
    {
        var parent = ActorTrace.CaptureParent();
        lock (_gate)
            return Admit(new(message, _clock.GetTimestamp(), null, TraceForAdmission(parent)));
    }

    public ValueTask<ActorAdmission> TellAsync(
        TMessage message,
        CancellationToken cancellationToken
    )
    {
        var parent = ActorTrace.CaptureParent();
        lock (_gate)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_closed || _mailbox.Reader.Count < _capacity || _waiting?.Count >= _capacity)
                return ValueTask.FromResult(
                    Admit(new(message, _clock.GetTimestamp(), null, TraceForAdmission(parent)))
                );

            var waiting = _waiting ??= new();
            var waiter = new WaitingTell<TMessage>(
                _gate,
                waiting,
                message,
                ActorTrace.Share(parent, waiting.Last?.Value.Trace ?? _tailTrace),
                cancellationToken
            );
            return new(waiter.Completion.Task);
        }
    }

    // Taking an ordinary envelope frees one position. Fill it before a new sender
    // can overtake a waiting producer. Notifications leave the mailbox untouched.
    private void AdmitNextTell()
    {
        var admitted = _clock.GetTimestamp();
        while (_waiting?.First is { Value: var waiter })
        {
            if (!waiter.TryClaim())
                continue;
            waiter.Completion.SetResult(Admit(new(waiter.Message, admitted, null, waiter.Trace)));
            return;
        }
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
        var parent = ActorTrace.CaptureParent();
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
            var admission = Admit(new(message, admitted, reply, TraceForAdmission(parent)));
            if (admission != ActorAdmission.Accepted)
                throw new ActorAdmissionException(admission);
            return WaitForReplyAsync(reply, remaining, cancellationToken);
        }
    }

    private async ValueTask<TReply> WaitForReplyAsync(
        TaskCompletionSource<TReply> reply,
        TimeSpan remaining,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await reply
                .Task.WaitAsync(remaining, _clock, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            _diagnostics.Timeout();
            AbandonReply(reply);
            throw;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            AbandonReply(reply);
            throw;
        }
    }

    private void AbandonReply(TaskCompletionSource<TReply> reply)
    {
        // Only the reply is abandoned. If the handler won the race after the
        // wait expired, count its result here. Otherwise the handler counts it.
        if (!reply.TrySetCanceled() && reply.Task.IsCompletedSuccessfully)
            _diagnostics.LateReply();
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
        _tailTrace = envelope.Trace;
        _diagnostics.Enqueue();
        Wake();
        return ActorAdmission.Accepted;
    }

    public void Close(bool discardPending = false)
    {
        lock (_gate)
        {
            if (_priorityStop || (_closed && !discardPending))
                return;
            if (!_closed)
            {
                _closed = true;
                while (_waiting?.First is { Value: var waiter })
                {
                    if (!waiter.TryClaim())
                        continue;
                    _diagnostics.Stopped();
                    waiter.Completion.SetResult(ActorAdmission.Stopped);
                }
                _watches?.Close();
                LeaveSupervision();
                _admissionClosed?.TrySetResult();
                _mailbox.Writer.TryComplete();
                Wake();
            }
            // The reader takes work under this same lock. A priority stop can
            // upgrade an existing drain without cancelling the active turn.
            if (discardPending)
            {
                _priorityStop = true;
                DiscardQueued();
            }
            if (_children is not null)
                foreach (var child in _children.Values)
                    child.Close(discardPending);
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
        _tailTrace = null;
        _watches = null;
        while (_mailbox.Reader.TryRead(out var pending))
        {
            _diagnostics.Discard();
            if (pending.Reply is not null)
                FailReply(pending.Reply, new ActorTerminatedException());
        }
    }

    private static void FailReply(TaskCompletionSource<TReply> reply, Exception error)
    {
        if (reply.TrySetException(error))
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
                _diagnostics.RestartBudgetExhausted();
                Close();
                _onRestartLimit?.Invoke(fault);
                return null;
            }
            _sibling?.Fault(fault);
            return ReplaceStoppingToken();
        }
    }

    private CancellationTokenSource ReplaceStoppingToken()
    {
        // Own faults and sibling requests converge here once per retiring handler.
        _restarting = true;
        _diagnostics.RestartAttempt();
        var previous = _stopping;
        _stopping = new();
        return previous;
    }

    // Termination publication holds only the watch lock. Signal the reader
    // without entering a second actor's admission lock.
    private void Wake()
    {
        if (Volatile.Read(ref _idle) is not null)
            Interlocked.Exchange(ref _idle, null)?.TrySetResult();
    }

    private async Task<(
        ActorFaultException Reason,
        bool OwnFault,
        CancellationTokenSource PreviousStopping
    )?> RunMailboxAsync(IActor<TMessage, TReply> actor, ActorRestart<TMessage, TReply>? restart)
    {
        var batch = 0;
        while (true)
        {
            Envelope current = default;
            Func<TMessage>? notification;
            Task? wait = null;
            lock (_gate)
            {
                if (_sibling?.RestartReason is { } reason)
                    return (reason, false, ReplaceStoppingToken());
                notification = _watches?.Take();
                if (notification is null && !_mailbox.Reader.TryRead(out current))
                {
                    _tailTrace = null;
                    if (_closed)
                        return null;
                    var idle = new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    );
                    Volatile.Write(ref _idle, idle);
                    // A watch can commit between Take and arming the signal.
                    if (_watches?.HasPending == true)
                        Wake();
                    wait = idle.Task;
                }
                else
                {
                    _diagnostics.BeginTurn(notification is not null);
                    if (notification is null && _waiting is { Count: > 0 })
                        AdmitNextTell();
                }
            }
            if (wait is not null)
            {
                await wait.ConfigureAwait(false);
                continue;
            }
            var started = _clock.GetTimestamp();
            try
            {
                var message = notification is null ? current.Message : notification();
                var receive = current.Trace is { } trace
                    ? trace.ReceiveAsync(actor, message, _stopping.Token)
                    : actor.ReceiveAsync(message, _stopping.Token);
                var value = await receive.ConfigureAwait(false);
                if (current.Reply is { } reply && !reply.TrySetResult(value))
                    _diagnostics.LateReply();
            }
            catch (OperationCanceledException error)
                when (_stopping.IsCancellationRequested
                    && error.CancellationToken == _stopping.Token
                )
            {
                current.Reply?.TrySetCanceled(_stopping.Token);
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
                return (fault, true, previousStopping);
            }
            finally
            {
                _diagnostics.EndTurn();
                if (notification is null)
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

    private async ValueTask<bool> InitializeAsync(
        IActorLifecycle lifecycle,
        ActorFaultException? reason
    )
    {
        var stopping = _stopping.Token;
        try
        {
            if (reason is null)
                await lifecycle.PreStartAsync(stopping).ConfigureAwait(false);
            else
                await lifecycle.PostRestartAsync(reason, stopping).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException error)
            when (stopping.IsCancellationRequested && error.CancellationToken == stopping)
        {
            return false;
        }
    }

    private async Task RunAsync(
        IActor<TMessage, TReply> actor,
        ActorRestart<TMessage, TReply>? restart
    )
    {
        Exception? failure = null;
        var disposeAtExit = true;
        var lifecycle = _started is null ? null : actor as IActorLifecycle;
        try
        {
            var initialized =
                lifecycle is null || await InitializeAsync(lifecycle, null).ConfigureAwait(false);
            if (initialized)
                _started?.SetResult(true);
            while (
                initialized
                && await RunMailboxAsync(actor, restart).ConfigureAwait(false) is { } failed
            )
            {
                failure = failed.OwnFault ? failed.Reason : null;
                using (failed.PreviousStopping)
                {
                    if (lifecycle is not null)
                        await lifecycle.PreRestartAsync(failed.Reason).ConfigureAwait(false);
                    disposeAtExit = false;
                    await DisposeActorAsync(actor).ConfigureAwait(false);
                }
                // A close before this check vetoes construction. A later close
                // drains through the committed replacement.
                var delay = failed.OwnFault ? restart!.GetDelay() : TimeSpan.Zero;
                if (!await WaitToRestartAsync(delay).ConfigureAwait(false))
                    break;
                actor =
                    await restart!.CreateAsync().ConfigureAwait(false)
                    ?? throw new InvalidOperationException("The actor factory returned null.");
                disposeAtExit = true;
                lifecycle = actor as IActorLifecycle;
                if (
                    lifecycle is not null
                    && !await InitializeAsync(lifecycle, failed.Reason).ConfigureAwait(false)
                )
                    break;
                failure = null;
                Task ready;
                lock (_gate)
                {
                    _restarting = false;
                    _diagnostics.RestartSucceeded();
                    ready = _sibling?.ReplacementReady() ?? Task.CompletedTask;
                }
                await ready.ConfigureAwait(false);
            }
            // Only a stop before construction or cancelled initialization can
            // leave the loop normally with a replacement still pending.
            if (_restarting)
                _diagnostics.RestartStopped();
        }
        catch (Exception error)
        {
            if (_restarting)
                _diagnostics.RestartFailed();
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
        if (disposeAtExit)
        {
            try
            {
                if (lifecycle is not null)
                    await lifecycle.PostStopAsync().ConfigureAwait(false);
            }
            catch (Exception error)
            {
                failure = Combine(failure, error);
            }
            try
            {
                await DisposeActorAsync(actor).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                failure = Combine(failure, error);
            }
        }
        Finish(failure);
        _started?.TrySetResult(false);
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
    internal void PublishCompletion(Exception? failure) => Lifetime.Publish(failure);
}
