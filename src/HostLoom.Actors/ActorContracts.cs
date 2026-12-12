namespace HostLoom.Actors;

/// <summary>Owns local state for one incarnation. Each asynchronous turn finishes before the next begins.</summary>
public interface IActor<in TMessage, TReply>
{
    ValueTask<TReply> ReceiveAsync(TMessage message, CancellationToken stopping);
}

// Internal trial. The reader serializes hooks with turns and owns cleanup.
internal interface IActorLifecycle
{
    ValueTask PreStartAsync(CancellationToken stopping) => ValueTask.CompletedTask;
    ValueTask PreRestartAsync(ActorFaultException reason) => ValueTask.CompletedTask;
    ValueTask PostRestartAsync(ActorFaultException reason, CancellationToken stopping) =>
        PreStartAsync(stopping);
    ValueTask PostStopAsync() => ValueTask.CompletedTask;
}

/// <summary>Sends immutable messages to one live or terminated incarnation.</summary>
public interface IActorRef<in TMessage, TReply>
{
    ActorAdmission TryTell(TMessage message);
    ValueTask<TReply> AskAsync(
        TMessage message,
        TimeSpan timeout,
        CancellationToken cancellationToken = default
    );
}

public enum ActorAdmission
{
    Accepted,
    Full,
    Stopped,
}

public sealed class ActorAdmissionException(ActorAdmission reason)
    : InvalidOperationException($"Actor admission failed ({reason}).")
{
    public ActorAdmission Reason { get; } = reason;
}

/// <summary>The handler began execution and failed. Its external effects may be partial.</summary>
public sealed class ActorFaultException(Exception cause)
    : Exception("The actor handler failed.", cause);

/// <summary>The actor terminated before this admitted message started execution.</summary>
public sealed class ActorTerminatedException() : Exception("The queued message did not start.");

internal enum ChildSpawnRefusal
{
    SystemClosed,
    ParentClosed,
    DuplicateName,
    Capacity,
}

internal sealed class ChildSpawnException(ChildSpawnRefusal reason)
    : InvalidOperationException($"Child creation refused ({reason}).")
{
    internal ChildSpawnRefusal Reason { get; } = reason;
}

/// <summary>The owner can stop this incarnation or observe its failure after cleanup.</summary>
public sealed class ActorHandle<TMessage, TReply>
{
    private readonly ActorCell<TMessage, TReply> _cell;

    internal ActorHandle(ActorCell<TMessage, TReply> cell) => _cell = cell;

    internal ActorCell<TMessage, TReply> Cell => _cell;

    public IActorRef<TMessage, TReply> Ref => _cell;

    /// <summary>Whether admission is open at the instant of observation. A send can still find the mailbox full.</summary>
    public bool IsAdmissionOpen => _cell.IsAdmissionOpen;
    public Task Completion => _cell.Completion;

    internal ActorFaultException? ChildEscalation => _cell.ChildEscalation;

    internal void SuperviseChildren(ActorSupervisionScope scope, ActorRestartOptions options) =>
        _cell.SuperviseChildren(scope, options);

    internal WatchResult Watch<TTarget, TResult>(
        ActorHandle<TTarget, TResult> target,
        Func<Terminated<TTarget, TResult>, TMessage> adapt
    )
    {
        ArgumentNullException.ThrowIfNull(target);
        ArgumentNullException.ThrowIfNull(adapt);
        var cell = target.Cell;
        return _cell.Watch(
            cell.Lifetime,
            () => adapt(new(cell, cell.Completion.Exception?.InnerException))
        );
    }

    internal bool Unwatch<TTarget, TResult>(ActorHandle<TTarget, TResult> target)
    {
        ArgumentNullException.ThrowIfNull(target);
        return _cell.Unwatch(target.Cell.Lifetime);
    }

    public Task StopAsync(CancellationToken cancellationToken = default)
    {
        _cell.Close();
        return Completion.WaitAsync(cancellationToken);
    }

    // Internal trial. The caller can abandon its wait without undoing the stop.
    internal Task StopAfterCurrentTurnAsync(CancellationToken cancellationToken = default)
    {
        _cell.Close(discardPending: true);
        return Completion.WaitAsync(cancellationToken);
    }
}
