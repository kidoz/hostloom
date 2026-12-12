using HostLoom.Actors;
using HostLoom.Actors.DependencyInjection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace HostLoom.Tests;

public sealed class ActorTellTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private sealed class TwoStages : IActor<int, int>
    {
        internal ActorTestProbe<int, int> First { get; } = new(1, Bound, x => x);
        internal ActorTestProbe<int, int> Rest { get; } = new(21, Bound, x => x);

        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping) =>
            (message == 0 ? First : Rest).ReceiveAsync(message, stopping);

        internal void Release()
        {
            First.Release();
            Rest.Release();
        }
    }

    [Fact]
    public async Task CapacityTenBoundsBothQueuesAndPromotesOneSenderPerTake()
    {
        await using var system = new ActorSystem(1, 10, Bound);
        var worker = new TwoStages();
        var owner = system.Spawn<int, int>(() => worker);
        var sender = owner.Ref;
        using var late = new CancellationTokenSource();
        try
        {
            Assert.Equal(ActorAdmission.Accepted, await sender.TellAsync(0, Token));
            await worker.First.WaitForFirstEntryAsync(Token);
            for (var i = 1; i <= 10; i++)
                Assert.Equal(ActorAdmission.Accepted, sender.TryTell(i));

            var first = sender.TellAsync(11, late.Token).AsTask();
            Assert.False(first.IsCompleted);
            Assert.Equal(ActorAdmission.Full, sender.TryTell(-1));
            var error = await Assert.ThrowsAsync<ActorAdmissionException>(() =>
                sender.AskAsync(-2, Bound, Token).AsTask()
            );
            Assert.Equal(ActorAdmission.Full, error.Reason);

            var others = Enumerable
                .Range(12, 9)
                .Select(i => sender.TellAsync(i, Token).AsTask())
                .ToArray();
            Assert.All(others, t => Assert.False(t.IsCompleted));
            Assert.Equal(ActorAdmission.Full, await sender.TellAsync(-3, Token));
            Assert.Equal(10, system.Snapshot.Queued);
            Assert.Equal(3, system.Snapshot.Full);

            worker.First.Release();
            await worker.Rest.WaitForFirstEntryAsync(Token);
            Assert.Equal(ActorAdmission.Accepted, await first.WaitAsync(Bound, Token));
            await late.CancelAsync();
            Assert.All(others, t => Assert.False(t.IsCompleted));
            Assert.Equal(10, system.Snapshot.Queued);
            Assert.Equal(ActorAdmission.Full, sender.TryTell(-4));

            worker.Rest.Release();
            var results = await Task.WhenAll(others).WaitAsync(Bound, Token);
            Assert.All(results, result => Assert.Equal(ActorAdmission.Accepted, result));
            await owner.StopAsync(Token).WaitAsync(Bound, Token);
            Assert.Equal(Enumerable.Range(1, 20), worker.Rest.Entries);
            Assert.Equal(4, system.Snapshot.Full);
            Assert.Equal(0, system.Snapshot.Queued);
            Assert.Equal(0, system.Snapshot.Discarded);
        }
        finally
        {
            worker.Release();
        }
    }

    [Fact]
    public async Task ConcurrentSendersCannotExceedEitherLimit()
    {
        const int capacity = 8;
        const int offers = 64;
        await using var system = new ActorSystem(1, capacity, Bound);
        var probe = new ActorTestProbe<int, int>(1 + 2 * capacity, Bound, x => x);
        var owner = system.Spawn<int, int>(() => probe);
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var offered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var remaining = offers;
        async Task<ActorAdmission> SendAsync(int message)
        {
            await start.Task.WaitAsync(Bound, Token);
            var send = owner.Ref.TellAsync(message, Token);
            if (Interlocked.Decrement(ref remaining) == 0)
                offered.SetResult();
            return await send;
        }

        Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(0));
        await probe.WaitForFirstEntryAsync(Token);
        var sends = Enumerable.Range(1, offers).Select(SendAsync).ToArray();
        try
        {
            start.SetResult();
            await offered.Task.WaitAsync(Bound, Token);
            Assert.Equal(capacity, system.Snapshot.Queued);
            Assert.Equal(offers - 2 * capacity, system.Snapshot.Full);
        }
        finally
        {
            probe.Release();
        }
        var results = await Task.WhenAll(sends).WaitAsync(Bound, Token);
        await owner.StopAsync(Token).WaitAsync(Bound, Token);
        var accepted = Enumerable
            .Range(1, offers)
            .Where(i => results[i - 1] == ActorAdmission.Accepted)
            .ToArray();
        Assert.Equal(2 * capacity, accepted.Length);
        Assert.Equal(offers - accepted.Length, results.Count(r => r == ActorAdmission.Full));
        Assert.Equal(accepted, probe.Entries.Skip(1).Order());
    }

    [Fact]
    public async Task CancellationFreesWaitingCapacityAndPreservesSurvivorOrder()
    {
        await using var system = new ActorSystem(1, 3, Bound);
        var probe = new ActorTestProbe<int, int>(7, Bound, x => x);
        var owner = system.Spawn<int, int>(() => probe);
        var sender = owner.Ref;
        using var cancel = new CancellationTokenSource();
        try
        {
            Assert.Equal(ActorAdmission.Accepted, sender.TryTell(0));
            await probe.WaitForFirstEntryAsync(Token);
            for (var i = 1; i <= 3; i++)
                Assert.Equal(ActorAdmission.Accepted, sender.TryTell(i));
            var first = sender.TellAsync(4, Token).AsTask();
            var middle = sender.TellAsync(-1, cancel.Token).AsTask();
            var last = sender.TellAsync(5, Token).AsTask();
            await cancel.CancelAsync();
            var error = await Assert
                .ThrowsAnyAsync<OperationCanceledException>(() => middle)
                .WaitAsync(Bound, Token);
            Assert.Equal(cancel.Token, error.CancellationToken);
            var next = sender.TellAsync(6, Token).AsTask();
            Assert.False(next.IsCompleted);
            probe.Release();
            var results = await Task.WhenAll(first, last, next).WaitAsync(Bound, Token);
            Assert.All(results, r => Assert.Equal(ActorAdmission.Accepted, r));
            await owner.StopAsync(Token).WaitAsync(Bound, Token);
            Assert.Equal(Enumerable.Range(0, 7), probe.Entries);
            Assert.Equal(0, system.Snapshot.Full);
            Assert.Equal(0, system.Snapshot.Stopped);
            Assert.Equal(0, system.Snapshot.Discarded);
        }
        finally
        {
            probe.Release();
        }
    }

    [Fact]
    public async Task PreCancelledSendNeverConsumesAvailableCapacity()
    {
        await using var system = new ActorSystem(1, 1, Bound);
        var probe = new ActorTestProbe<int, int>(1, Bound, x => x);
        probe.Release();
        var owner = system.Spawn<int, int>(() => probe);
        using var cancel = new CancellationTokenSource();
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            owner.Ref.TellAsync(1, cancel.Token).AsTask()
        );
        await owner.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.Empty(probe.Entries);
        Assert.Equal(0, system.Snapshot.Full);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CloseRefusesAllWaitersAndOnlyDiscardsAdmittedWorkOnAbort(bool abort)
    {
        await using var system = new ActorSystem(1, 2, TimeSpan.Zero);
        var probe = new ActorTestProbe<int, int>(3, Bound, x => x);
        var owner = system.Spawn<int, int>(() => probe);
        var sender = owner.Ref;
        try
        {
            Assert.Equal(ActorAdmission.Accepted, sender.TryTell(0));
            await probe.WaitForFirstEntryAsync(Token);
            var reply = sender.AskAsync(1, Bound, Token).AsTask();
            Assert.Equal(ActorAdmission.Accepted, sender.TryTell(2));
            var first = sender.TellAsync(3, Token).AsTask();
            var last = sender.TellAsync(4, Token).AsTask();
            var closing = abort ? system.StopAsync(Token) : owner.StopAsync(Token);
            Assert.Equal(ActorAdmission.Stopped, await first.WaitAsync(Bound, Token));
            Assert.Equal(ActorAdmission.Stopped, await last.WaitAsync(Bound, Token));
            Assert.Equal(ActorAdmission.Stopped, await sender.TellAsync(5, Token));
            if (abort)
                await Assert
                    .ThrowsAsync<ActorTerminatedException>(() => reply)
                    .WaitAsync(Bound, Token);
            else
            {
                Assert.False(closing.IsCompleted);
                probe.Release();
                Assert.Equal(1, await reply.WaitAsync(Bound, Token));
            }
            await closing.WaitAsync(Bound, Token);
            Assert.Equal<int>(abort ? [0] : [0, 1, 2], probe.Entries);
            Assert.Equal(3, system.Snapshot.Stopped);
            Assert.Equal(abort ? 2 : 0, system.Snapshot.Discarded);
            Assert.Equal(0, system.Snapshot.Queued);
        }
        finally
        {
            probe.Release();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task WaiterFollowsMailboxAcrossRestartOrSeesTerminalRefusal(bool restart)
    {
        await using var system = new ActorSystem(1, 1, Bound);
        var failing = new ActorTestProbe<int, int>(1, Bound, _ => throw new FormatException());
        var replacement = new ActorTestProbe<int, int>(2, Bound, x => x);
        replacement.Release();
        var created = 0;
        var owner = restart
            ? system.SpawnWithRestart<int, int>(
                1,
                Bound,
                () => ++created == 1 ? failing : replacement
            )
            : system.Spawn<int, int>(() => failing);
        try
        {
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(0));
            await failing.WaitForFirstEntryAsync(Token);
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
            var pending = owner.Ref.TellAsync(2, Token).AsTask();
            Assert.False(pending.IsCompleted);
            failing.Release();
            Assert.Equal(
                restart ? ActorAdmission.Accepted : ActorAdmission.Stopped,
                await pending.WaitAsync(Bound, Token)
            );
            if (restart)
                await owner.StopAsync(Token).WaitAsync(Bound, Token);
            else
                await Assert
                    .ThrowsAsync<ActorFaultException>(() => owner.Completion)
                    .WaitAsync(Bound, Token);
            Assert.Equal(restart ? [1, 2] : Array.Empty<int>(), replacement.Entries);
            Assert.Equal(restart ? 0 : 1, system.Snapshot.Discarded);
            Assert.Equal(restart ? 0 : 1, system.Snapshot.Stopped);
        }
        finally
        {
            failing.Release();
        }
    }

    [Fact]
    public async Task WatchNotificationDoesNotReleaseMailboxCapacity()
    {
        await using var system = new ActorSystem(2, 1, Bound);
        var worker = new TwoStages();
        var owner = system.Spawn<int, int>(() => worker);
        var target = system.Spawn<int, int>(() => new TwoStages());
        try
        {
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(0));
            await worker.First.WaitForFirstEntryAsync(Token);
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
            var pending = owner.Ref.TellAsync(2, Token).AsTask();
            Assert.Equal(WatchResult.Accepted, owner.Watch(target, _ => -1));
            await target.StopAsync(Token).WaitAsync(Bound, Token);
            worker.First.Release();
            await worker.Rest.WaitForFirstEntryAsync(Token);
            Assert.False(pending.IsCompleted);
            Assert.Equal(1, system.Snapshot.Queued);
            worker.Rest.Release();
            Assert.Equal(ActorAdmission.Accepted, await pending.WaitAsync(Bound, Token));
            await owner.StopAsync(Token).WaitAsync(Bound, Token);
            Assert.Equal([-1, 1, 2], worker.Rest.Entries);
        }
        finally
        {
            worker.Release();
        }
    }

    [Fact]
    public async Task CancellationRequestedBeforeCloseWinsEvenWithCallbackBlocked()
    {
        await using var system = new ActorSystem(1, 1, Bound);
        var probe = new ActorTestProbe<int, int>(2, Bound, x => x);
        var owner = system.Spawn<int, int>(() => probe);
        using var cancel = new CancellationTokenSource();
        try
        {
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(0));
            await probe.WaitForFirstEntryAsync(Token);
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
            var wait = owner.Ref.TellAsync(2, cancel.Token).AsTask();
            Task cancellation;
            Task close;
            lock (owner.Cell.Gate)
            {
                cancellation = cancel.CancelAsync();
                close = owner.StopAsync(Token);
            }
            await cancellation.WaitAsync(Bound, Token);
            await Assert
                .ThrowsAnyAsync<OperationCanceledException>(() => wait)
                .WaitAsync(Bound, Token);
            probe.Release();
            await close.WaitAsync(Bound, Token);
            Assert.Equal([0, 1], probe.Entries);
            Assert.Equal(0, system.Snapshot.Stopped);
        }
        finally
        {
            probe.Release();
        }
    }

    [Fact]
    public async Task CancellationSpaceAndStopSettleEachOfferExactlyOnce()
    {
        const int rounds = 96;
        await using var system = new ActorSystem(1, 1, Bound);
        var stopped = 0;
        for (var i = 0; i < rounds; i++)
        {
            var probe = new ActorTestProbe<int, int>(3, Bound, x => x);
            var owner = system.Spawn<int, int>(() => probe);
            using var cancel = new CancellationTokenSource();
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(0));
            await probe.WaitForFirstEntryAsync(Token);
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
            var pending = owner.Ref.TellAsync(2, cancel.Token).AsTask();
            var start = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            async Task ReleaseAsync()
            {
                await start.Task.WaitAsync(Bound, Token);
                probe.Release();
            }
            async Task CancelAsync()
            {
                await start.Task.WaitAsync(Bound, Token);
                await cancel.CancelAsync();
            }
            async Task StopAsync()
            {
                await start.Task.WaitAsync(Bound, Token);
                await owner.StopAsync(Token).WaitAsync(Bound, Token);
            }
            var race = Task.WhenAll(ReleaseAsync(), CancelAsync(), StopAsync());
            start.SetResult();
            await race.WaitAsync(Bound, Token);
            if (pending.IsCanceled)
            {
                var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
                Assert.Equal(cancel.Token, error.CancellationToken);
                Assert.Equal([0, 1], probe.Entries);
            }
            else if (await pending.WaitAsync(Bound, Token) == ActorAdmission.Accepted)
                Assert.Equal([0, 1, 2], probe.Entries);
            else
            {
                Assert.Equal(ActorAdmission.Stopped, await pending);
                Assert.Equal([0, 1], probe.Entries);
                stopped++;
            }
        }
        Assert.Equal(stopped, system.Snapshot.Stopped);
        Assert.Equal(0, system.Snapshot.Full);
        Assert.Equal(0, system.Snapshot.Queued);
        Assert.Equal(0, system.Snapshot.Discarded);
    }

    private sealed class HostedWorker(ActorTestProbe<int, int> probe) : IActor<int, int>
    {
        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping) =>
            probe.ReceiveAsync(message, stopping);
    }

    [Fact]
    public async Task HostedAndDirectSendersShareOneWaitingLimit()
    {
        var probe = new ActorTestProbe<int, int>(3, Bound, x => x);
        var services = new ServiceCollection()
            .AddSingleton(probe)
            .AddLocalActorSystem(1, 1, Bound)
            .AddLocalActor<int, int, HostedWorker>();
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        var hosted = provider.GetRequiredService<IHostedService>();
        var sender = provider.GetRequiredService<IActorRef<int, int>>();
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            sender.TellAsync(-1, Token).AsTask()
        );
        await hosted.StartAsync(Token).WaitAsync(Bound, Token);
        var owner = provider.GetRequiredService<ActorHandle<int, int>>();
        try
        {
            Assert.Equal(ActorAdmission.Accepted, await sender.TellAsync(0, Token));
            await probe.WaitForFirstEntryAsync(Token);
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
            var pending = sender.TellAsync(2, Token).AsTask();
            Assert.False(pending.IsCompleted);
            Assert.Equal(ActorAdmission.Full, await owner.Ref.TellAsync(3, Token));
            probe.Release();
            Assert.Equal(ActorAdmission.Accepted, await pending.WaitAsync(Bound, Token));
            await hosted.StopAsync(Token).WaitAsync(Bound, Token);
            Assert.Equal([0, 1, 2], probe.Entries);
            Assert.Equal(ActorAdmission.Stopped, await sender.TellAsync(4, Token));
        }
        finally
        {
            probe.Release();
        }
    }
}
