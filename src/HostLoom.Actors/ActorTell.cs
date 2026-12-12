namespace HostLoom.Actors;

// Keep the trial off the public contract and support both direct and hosted senders.
internal interface IWaitingActorRef<in TMessage>
{
    ValueTask<ActorAdmission> TellAsync(TMessage message, CancellationToken cancellationToken);
}

internal static class ActorTell
{
    internal static ValueTask<ActorAdmission> TellAsync<TMessage, TReply>(
        this IActorRef<TMessage, TReply> target,
        TMessage message,
        CancellationToken cancellationToken = default
    ) =>
        target is IWaitingActorRef<TMessage> sender
            ? sender.TellAsync(message, cancellationToken)
            : throw new NotSupportedException("This reference does not support waiting sends.");
}

// The cell holds its admission lock across registration, promotion and close.
// Cancellation removes the node immediately, including from the middle of the FIFO.
internal sealed class WaitingTell<TMessage>
{
    private readonly Lock _gate;
    private readonly LinkedListNode<WaitingTell<TMessage>> _position;
    private readonly CancellationToken _token;
    private readonly CancellationTokenRegistration _registration;

    internal WaitingTell(
        Lock gate,
        LinkedList<WaitingTell<TMessage>> queue,
        TMessage message,
        ActorTrace? trace,
        CancellationToken token
    )
    {
        _gate = gate;
        Message = message;
        Trace = trace;
        _token = token;
        _position = queue.AddLast(this);
        _registration = token.UnsafeRegister(
            static state => ((WaitingTell<TMessage>)state!).Cancel(),
            this
        );
    }

    internal TMessage Message { get; }
    internal ActorTrace? Trace { get; }
    internal TaskCompletionSource<ActorAdmission> Completion { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private void Cancel()
    {
        lock (_gate)
        {
            if (_position.List is not { } queue)
                return;
            queue.Remove(_position);
            Completion.SetCanceled(_token);
        }
    }

    internal bool TryClaim()
    {
        // Never block on a callback that may itself be waiting for the admission lock.
        _registration.Unregister();
        _position.List!.Remove(_position);
        if (!_token.IsCancellationRequested)
            return true;
        Completion.SetCanceled(_token);
        return false;
    }
}
