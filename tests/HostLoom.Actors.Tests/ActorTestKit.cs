using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

// Only actor deadlines use virtual time. A stalled observation must still fail
// when the test never advances the clock.
internal sealed class ActorTestKit : IAsyncDisposable
{
    internal static readonly TimeSpan WaitBound = TimeSpan.FromSeconds(10);

    internal ActorTestKit(int maxActors, int mailboxCapacity, TimeSpan shutdownGracePeriod)
    {
        System = new ActorSystem(maxActors, mailboxCapacity, shutdownGracePeriod, Clock);
    }

    internal TestClock Clock { get; } = new();
    internal ActorSystem System { get; }

    internal void AdvanceTime(TimeSpan delta) => Clock.Advance(delta);

    internal (
        ActorHandle<TMessage, TReply> Owner,
        ActorTestProbe<TMessage, TReply> Probe
    ) SpawnProbe<TMessage, TReply>(int entryLimit, Func<TMessage, TReply> reply)
    {
        var probe = new ActorTestProbe<TMessage, TReply>(entryLimit, WaitBound, reply);
        return (System.Spawn<TMessage, TReply>(() => probe), probe);
    }

    public async ValueTask DisposeAsync() =>
        await System.DisposeAsync().AsTask().WaitAsync(WaitBound, CancellationToken.None);
}

internal static class ActorTestAssertions
{
    extension<TMessage, TReply>(IActorRef<TMessage, TReply> sender)
    {
        internal void ExpectTellRefused(TMessage message, ActorAdmission expected)
        {
            RequireRefusal(expected);
            Assert.Equal(expected, sender.TryTell(message));
        }

        internal async Task ExpectAskRefusedAsync(
            TMessage message,
            ActorAdmission expected,
            CancellationToken cancellationToken
        )
        {
            RequireRefusal(expected);
            var error = await Assert
                .ThrowsAsync<ActorAdmissionException>(() =>
                    sender.AskAsync(message, ActorTestKit.WaitBound, cancellationToken).AsTask()
                )
                .WaitAsync(ActorTestKit.WaitBound, cancellationToken);
            Assert.Equal(expected, error.Reason);
        }
    }

    private static void RequireRefusal(ActorAdmission expected)
    {
        if (expected is not (ActorAdmission.Full or ActorAdmission.Stopped))
            throw new ArgumentOutOfRangeException(nameof(expected));
    }

    extension<TMessage, TReply>(ActorHandle<TMessage, TReply> owner)
    {
        internal Task ExpectTerminatedAsync(CancellationToken cancellationToken) =>
            owner.Completion.WaitAsync(ActorTestKit.WaitBound, cancellationToken);

        // A timeout in the test must not pass as a TimeoutException from cleanup.
        internal Task<Exception> ExpectFaultedAsync(CancellationToken cancellationToken) =>
            Assert
                .ThrowsAnyAsync<Exception>(() => owner.Completion)
                .WaitAsync(ActorTestKit.WaitBound, cancellationToken);
    }
}
