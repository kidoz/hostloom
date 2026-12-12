using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace HostLoom.Actors;

// Keep only the producer's W3C context across the queue. An untraced envelope
// holds a null reference and a traced root needs no per-message allocation.
internal sealed class ActorTrace
{
    private static readonly ActivitySource Source = new("HostLoom.Actors");
    private static readonly ActorTrace Root = new(default);
    private readonly ActivityContext _parent;

    private ActorTrace(ActivityContext parent) => _parent = parent;

    // Null skips tracing. An enabled send without a W3C parent starts a root.
    internal static ActivityContext? CaptureParent()
    {
        if (!Source.HasListeners())
            return null;
        return Activity.Current is { IdFormat: ActivityIdFormat.W3C } producer
            ? producer.Context
            : default(ActivityContext);
    }

    internal static ActorTrace? Share(ActivityContext? parent, ActorTrace? previous)
    {
        if (parent is not { } context)
            return null;
        if (context == default)
            return Root;
        return previous is not null && previous._parent == context ? previous : new(context);
    }

    // Isolate Activity.Current changes from the mailbox loop, including when
    // the handler completes synchronously or a listener throws during stop.
    // The mailbox awaits this private ValueTask exactly once. Reuse its state
    // machine when the handler yields, even if sampling declined the turn.
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<TReply> ReceiveAsync<TMessage, TReply>(
        IActor<TMessage, TReply> actor,
        TMessage message,
        CancellationToken stopping
    )
    {
        Activity.Current = null;
        Activity? turn = null;
        try
        {
            turn = Source.CreateActivity("hostloom actor turn", ActivityKind.Consumer, _parent);
            turn?.Start();
        }
        catch (Exception)
        {
            // Sampling and start callbacks run inline. Still deliver the message.
            Activity.Current = null;
        }

        try
        {
            return await actor.ReceiveAsync(message, stopping).ConfigureAwait(false);
        }
        catch (OperationCanceledException error)
            when (stopping.IsCancellationRequested && error.CancellationToken == stopping)
        {
            throw;
        }
        catch (Exception)
        {
            turn?.SetStatus(ActivityStatusCode.Error);
            throw;
        }
        finally
        {
            try
            {
                turn?.Dispose();
            }
            catch (Exception)
            {
                // A failed observation cannot change the reply or trigger supervision.
            }
        }
    }
}
