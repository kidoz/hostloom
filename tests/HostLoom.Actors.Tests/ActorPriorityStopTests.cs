using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

public sealed class ActorPriorityStopTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StopWithTenThousandQueuedMessagesAndWaitingSenders(bool priority)
    {
        const int capacity = 10_000;
        await using var kit = new ActorTestKit(1, capacity, Bound);
        var system = kit.System;
        var (owner, probe) = kit.SpawnProbe<int, int>(capacity + 1, x => x);
        var active = owner.Ref.AskAsync(0, Bound, Token).AsTask();
        var replies = new List<Task<int>>();
        try
        {
            await probe.WaitForFirstEntryAsync(Token);
            for (var message = 1; message <= capacity; message++)
            {
                if (message % 100 == 0)
                    replies.Add(owner.Ref.AskAsync(message, Bound, Token).AsTask());
                else
                    Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(message));
            }
            var waiting = Enumerable
                .Range(1, 4)
                .Select(i => owner.Ref.TellAsync(-i, Token).AsTask())
                .ToArray();
            Assert.All(waiting, wait => Assert.False(wait.IsCompleted));
            Assert.Equal(capacity, system.Snapshot.Queued);
            var terminated = owner.ExpectTerminatedAsync(Token);
            var stop = priority ? owner.StopAfterCurrentTurnAsync(Token) : owner.StopAsync(Token);
            Assert.All(
                await Task.WhenAll(waiting).WaitAsync(Bound, Token),
                r => Assert.Equal(ActorAdmission.Stopped, r)
            );
            owner.Ref.ExpectTellRefused(-5, ActorAdmission.Stopped);
            Assert.Equal(5, system.Snapshot.Stopped);
            Assert.Equal(1, system.Snapshot.Executing);
            Assert.Equal(priority ? 0 : capacity, system.Snapshot.Queued);
            Assert.Equal(priority ? capacity : 0, system.Snapshot.Discarded);
            if (priority)
            {
                foreach (var reply in replies)
                    await Assert
                        .ThrowsAsync<ActorTerminatedException>(() => reply)
                        .WaitAsync(Bound, Token);
            }
            else
                Assert.All(replies, reply => Assert.False(reply.IsCompleted));
            Assert.False(active.IsCompleted);
            Assert.False(stop.IsCompleted);
            Assert.False(terminated.IsCompleted);
            Assert.Equal(1, system.Snapshot.Actors);
            probe.Release();
            Assert.Equal(0, await active.WaitAsync(Bound, Token));
            await stop.WaitAsync(Bound, Token);
            await terminated;
            if (!priority)
                Assert.Equal(
                    Enumerable.Range(1, 100).Select(i => i * 100),
                    await Task.WhenAll(replies).WaitAsync(Bound, Token)
                );
            Assert.Equal(Enumerable.Range(0, priority ? 1 : capacity + 1), probe.Entries);
            Assert.Equal(0, system.Snapshot.Actors);
            Assert.Equal(0, system.Snapshot.Queued);
            Assert.Equal(0, system.Snapshot.Executing);
            Assert.Equal(0, system.Snapshot.Faults);
        }
        finally
        {
            probe.Release();
        }
    }

    [Fact]
    public async Task PriorityUpgradesDrainEvenWhenItsCallerCancelsAndDropsPendingWatch()
    {
        await using var system = new ActorSystem(2, 1, Bound);
        var probe = new ActorTestProbe<int, int>(1, Bound, x => x);
        var owner = system.Spawn<int, int>(() => probe);
        var target = system.Spawn<int, int>(() => new ActorTestProbe<int, int>(1, Bound, x => x));
        using var cancel = new CancellationTokenSource();
        var adapted = 0;
        try
        {
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(0));
            await probe.WaitForFirstEntryAsync(Token);
            var queued = owner.Ref.AskAsync(1, Bound, Token).AsTask();
            Assert.Equal(WatchResult.Accepted, owner.Watch(target, _ => ++adapted));
            await target.StopAsync(Token).WaitAsync(Bound, Token);
            var drain = owner.StopAsync(Token);
            Assert.False(queued.IsCompleted);
            var impatient = owner.StopAfterCurrentTurnAsync(cancel.Token);
            await cancel.CancelAsync();
            await Assert
                .ThrowsAnyAsync<OperationCanceledException>(() => impatient)
                .WaitAsync(Bound, Token);
            await Assert
                .ThrowsAsync<ActorTerminatedException>(() => queued)
                .WaitAsync(Bound, Token);
            var repeated = owner.StopAfterCurrentTurnAsync(Token);
            Assert.False(repeated.IsCompleted);
            Assert.False(drain.IsCompleted);
            probe.Release();
            await Task.WhenAll(repeated, drain, owner.StopAsync(Token)).WaitAsync(Bound, Token);
            Assert.Equal([0], probe.Entries);
            Assert.Equal(0, adapted);
            Assert.Equal(1, system.Snapshot.Discarded);
        }
        finally
        {
            probe.Release();
        }
    }

    [Fact]
    public async Task ParentUpgradeStopsDescendantsAndJoinsTheirActiveTurns()
    {
        await using var system = new ActorSystem(3, 1, Bound);
        var root = system.Spawn<int, int>(() => new ActorTestProbe<int, int>(1, Bound, x => x));
        var child = await system.SpawnChildAsync<int, int, int, int>(
            root,
            "catalog",
            () =>
                ValueTask.FromResult<IActor<int, int>>(
                    new ActorTestProbe<int, int>(1, Bound, x => x)
                )
        );
        var probe = new ActorTestProbe<int, int>(1, Bound, x => x);
        var leaf = await system.SpawnChildAsync<int, int, int, int>(
            child,
            "eu",
            () => ValueTask.FromResult<IActor<int, int>>(probe)
        );
        try
        {
            Assert.Equal(ActorAdmission.Accepted, leaf.Ref.TryTell(0));
            await probe.WaitForFirstEntryAsync(Token);
            var queued = leaf.Ref.AskAsync(1, Bound, Token).AsTask();
            var drain = root.StopAsync(Token);
            Assert.False(queued.IsCompleted);
            var stop = root.StopAfterCurrentTurnAsync(Token);
            await Assert
                .ThrowsAsync<ActorTerminatedException>(() => queued)
                .WaitAsync(Bound, Token);
            Assert.False(child.Completion.IsCompleted);
            Assert.False(stop.IsCompleted);
            Assert.Equal(ActorAdmission.Stopped, leaf.Ref.TryTell(2));
            probe.Release();
            await Task.WhenAll(stop, drain).WaitAsync(Bound, Token);
            Assert.True(leaf.Completion.IsCompletedSuccessfully);
            Assert.True(child.Completion.IsCompletedSuccessfully);
            Assert.Equal([0], probe.Entries);
            Assert.Equal(1, system.Snapshot.Discarded);
            Assert.Equal(0, system.Snapshot.Actors);
        }
        finally
        {
            probe.Release();
        }
    }

    [Fact]
    public async Task ActiveTurnFaultRemainsVisibleAndCannotRestartAfterPriorityStop()
    {
        await using var system = new ActorSystem(1, 1, Bound);
        var probe = new ActorTestProbe<int, int>(1, Bound, _ => throw new FormatException());
        var created = 0;
        var owner = system.SpawnWithRestart<int, int>(
            1,
            Bound,
            () =>
            {
                created++;
                return probe;
            }
        );
        var active = owner.Ref.AskAsync(0, Bound, Token).AsTask();
        try
        {
            await probe.WaitForFirstEntryAsync(Token);
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
            var stopping = owner.StopAfterCurrentTurnAsync(Token);
            probe.Release();
            var fault = await Assert
                .ThrowsAsync<ActorFaultException>(() => active)
                .WaitAsync(Bound, Token);
            Assert.Same(
                fault,
                await Assert
                    .ThrowsAsync<ActorFaultException>(() => stopping)
                    .WaitAsync(Bound, Token)
            );
            Assert.Equal(1, created);
            Assert.Equal(1, system.Snapshot.Faults);
            Assert.Equal(1, system.Snapshot.Discarded);
        }
        finally
        {
            probe.Release();
        }
    }

    [Fact]
    public async Task SystemGraceExpiryCanStillCancelAnActiveTurn()
    {
        await using var system = new ActorSystem(1, 1, TimeSpan.Zero);
        var probe = new ActorTestProbe<int, int>(1, Bound, x => x);
        var owner = system.Spawn<int, int>(() => probe);
        var active = owner.Ref.AskAsync(0, Bound, Token).AsTask();
        await probe.WaitForFirstEntryAsync(Token);
        Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
        var stopping = owner.StopAfterCurrentTurnAsync(Token);
        Assert.False(active.IsCompleted);
        await system.StopAsync(Token).WaitAsync(Bound, Token);
        await Assert
            .ThrowsAnyAsync<OperationCanceledException>(() => active)
            .WaitAsync(Bound, Token);
        await stopping.WaitAsync(Bound, Token);
        Assert.Equal(1, system.Snapshot.Discarded);
        Assert.Equal(0, system.Snapshot.Faults);
    }

    [Fact]
    public async Task ReleaseRacingPriorityStopProducesAnExecutedPrefixAndDiscardedSuffix()
    {
        const int capacity = 16;
        await using var system = new ActorSystem(1, capacity, Bound);
        long discarded = 0;
        for (var round = 0; round < 64; round++)
        {
            var probe = new ActorTestProbe<int, int>(capacity + 2, Bound, x => x);
            var owner = system.Spawn<int, int>(() => probe);
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(0));
            await probe.WaitForFirstEntryAsync(Token);
            var asks = Enumerable
                .Range(1, capacity)
                .Select(i => owner.Ref.AskAsync(i, Bound, Token).AsTask())
                .ToArray();
            var waiter = owner.Ref.TellAsync(capacity + 1, Token).AsTask();
            var start = Signal();
            async Task ReleaseAsync()
            {
                await start.Task.WaitAsync(Bound, Token);
                probe.Release();
            }
            async Task StopAsync()
            {
                await start.Task.WaitAsync(Bound, Token);
                await owner.StopAfterCurrentTurnAsync(Token).WaitAsync(Bound, Token);
            }
            var race = Task.WhenAll(ReleaseAsync(), StopAsync());
            start.SetResult();
            await race.WaitAsync(Bound, Token);
            var entries = probe.Entries;
            Assert.Equal(Enumerable.Range(0, entries.Length), entries);
            for (var i = 0; i < asks.Length; i++)
            {
                var reply = asks[i];
                if (i + 1 < entries.Length)
                    Assert.Equal(i + 1, await reply.WaitAsync(Bound, Token));
                else
                    await Assert
                        .ThrowsAsync<ActorTerminatedException>(() => reply)
                        .WaitAsync(Bound, Token);
            }
            var result = await waiter.WaitAsync(Bound, Token);
            Assert.Equal(
                entries.Length > 1 ? ActorAdmission.Accepted : ActorAdmission.Stopped,
                result
            );
            discarded +=
                1 + capacity + (result == ActorAdmission.Accepted ? 1 : 0) - entries.Length;
            Assert.Equal(discarded, system.Snapshot.Discarded);
            Assert.Equal(0, system.Snapshot.Queued);
        }
    }
}
