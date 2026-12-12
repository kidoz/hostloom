using HostLoom.Actors;

var budget = TimeSpan.FromSeconds(10);
using var deadline = new CancellationTokenSource(budget);
var token = deadline.Token;
var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var cleanups = 0;
var finalCount = 0;
int replyCount;

var system = new ActorSystem(maxActors: 1, mailboxCapacity: 1, shutdownGracePeriod: budget);
await using (system.ConfigureAwait(false))
{
    var owner = system.Spawn<int, int>(() =>
        new CatalogCounter(
            entered,
            release.Task,
            count =>
            {
                finalCount = count;
                cleanups++;
            }
        )
    );
    var sender = owner.Ref;
    var reply = sender.AskAsync(3, budget, token).AsTask();
    Task stopped;
    try
    {
        // Hold the first turn across an await so the one queued slot stays full.
        await entered.Task.WaitAsync(token).ConfigureAwait(false);
        Check(sender.TryTell(4) == ActorAdmission.Accepted, "The tell was refused.");
        Check(sender.TryTell(5) == ActorAdmission.Full, "A full mailbox accepted a tell.");
        try
        {
            await sender.AskAsync(6, budget, token).ConfigureAwait(false);
            throw new InvalidOperationException("A full mailbox accepted an ask.");
        }
        catch (ActorAdmissionException error) when (error.Reason == ActorAdmission.Full)
        {
            // A refused ask must never reach the counter.
        }

        stopped = owner.StopAsync(token);
        Check(!stopped.IsCompleted && !reply.IsCompleted, "The held turn finished early.");
        Check(sender.TryTell(7) == ActorAdmission.Stopped, "Stop left admission open.");
    }
    finally
    {
        release.TrySetResult();
    }

    replyCount = await reply.ConfigureAwait(false);
    Check(replyCount == 3, "The ask observed a later update.");
    await stopped.ConfigureAwait(false);
    Check(owner.Completion.IsCompletedSuccessfully, "Stop did not join completion.");
    Check(cleanups == 1 && finalCount == 7, "Stop did not drain before cleanup.");
    Check(system.Snapshot is { Actors: 0, Queued: 0, Executing: 0 }, "Actor work remains.");
}

Check(cleanups == 1, "System disposal repeated actor cleanup.");
Console.WriteLine(
    $"Local actor verified. The ask returned {replyCount} and the counter drained to {finalCount} before cleanup."
);

static void Check(bool condition, string message)
{
    if (!condition)
        throw new InvalidOperationException(message);
}

sealed class CatalogCounter(TaskCompletionSource entered, Task release, Action<int> onDisposed)
    : IActor<int, int>,
        IAsyncDisposable
{
    private int _count;

    public async ValueTask<int> ReceiveAsync(int observed, CancellationToken stopping)
    {
        entered.TrySetResult();
        await release.WaitAsync(stopping).ConfigureAwait(false);
        _count += observed;
        return _count;
    }

    public async ValueTask DisposeAsync()
    {
        await Task.Yield();
        onDisposed(_count);
    }
}
