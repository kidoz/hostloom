using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

public sealed class ActorWatchTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class Target(Func<ValueTask>? dispose = null)
        : IActor<int, int>,
            IAsyncDisposable
    {
        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping) =>
            message < 0 ? throw new FormatException() : ValueTask.FromResult(message);

        public ValueTask DisposeAsync() => dispose?.Invoke() ?? ValueTask.CompletedTask;
    }

    private static Task StopAsync<TMessage, TReply>(ActorHandle<TMessage, TReply> actor) =>
        actor.StopAsync(Token).WaitAsync(Bound, Token);

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task WatchBeforeOrAfterCompletionDeliversSameTerminalOutcomeOnce(
        bool late,
        bool fail
    )
    {
        await using var system = new ActorSystem(3, 1, Bound);
        var target = system.Spawn<int, int>(() => new Target());
        var first = new ActorTestProbe<Terminated<int, int>, int>(2, Bound, _ => 0);
        var second = new ActorTestProbe<Terminated<int, int>, int>(2, Bound, _ => 0);
        first.Release();
        second.Release();
        var a = system.Spawn<Terminated<int, int>, int>(() => first);
        var b = system.Spawn<Terminated<int, int>, int>(() => second);
        Assert.Equal(WatchResult.Accepted, a.Watch(target, notice => notice));
        if (!late)
            Assert.Equal(WatchResult.Accepted, b.Watch(target, notice => notice));

        ActorFaultException? failure = null;
        if (fail)
        {
            Assert.Equal(ActorAdmission.Accepted, target.Ref.TryTell(-1));
            failure = Assert.IsType<ActorFaultException>(await target.ExpectFaultedAsync(Token));
        }
        else
            await StopAsync(target);
        if (late)
            Assert.Equal(WatchResult.Accepted, b.Watch(target, notice => notice));

        // No ordinary send or stop is needed to wake either watcher.
        await Task.WhenAll(
            first.WaitForFirstEntryAsync(Token),
            second.WaitForFirstEntryAsync(Token)
        );
        await Task.WhenAll(StopAsync(a), StopAsync(b));
        foreach (var probe in new[] { first, second })
        {
            var notice = Assert.Single(probe.Entries);
            Assert.Same(target.Ref, notice.Target);
            Assert.Same(failure, notice.Failure);
        }
        Assert.Equal(0, system.Snapshot.Actors);
    }

    [Fact]
    public async Task PendingNoticeKeepsCapacityAndRunsBeforeFullFifoDuringDrain()
    {
        await using var system = new ActorSystem(3, 1, Bound);
        var probe = new ActorTestProbe<string, string>(3, Bound, value => value);
        var watcher = system.Spawn<string, string>(() => probe);
        var target = system.Spawn<int, int>(() => new Target());
        var other = system.Spawn<int, int>(() => new Target());
        var adapters = 0;
        Task<string> queued;
        Task drain;
        try
        {
            Assert.Equal(ActorAdmission.Accepted, watcher.Ref.TryTell("active"));
            await probe.WaitForFirstEntryAsync(Token);
            queued = watcher.Ref.AskAsync("queued", Bound, Token).AsTask();
            Assert.Equal(ActorAdmission.Full, watcher.Ref.TryTell("overflow"));
            Assert.Equal(
                WatchResult.Accepted,
                watcher.Watch(
                    target,
                    _ =>
                    {
                        Interlocked.Increment(ref adapters);
                        return "terminated";
                    }
                )
            );
            Assert.Equal(WatchResult.AlreadyWatching, watcher.Watch(target, _ => "duplicate"));
            Assert.Equal(WatchResult.Full, watcher.Watch(other, _ => "other"));
            await StopAsync(target);
            Assert.False(watcher.Unwatch(target));
            Assert.Equal(WatchResult.AlreadyWatching, watcher.Watch(target, _ => "duplicate"));
            Assert.Equal(WatchResult.Full, watcher.Watch(other, _ => "other"));
            Assert.Equal(1, system.Snapshot.Queued);
            Assert.Equal(0, Volatile.Read(ref adapters));
            drain = StopAsync(watcher);
            Assert.Equal(WatchResult.Stopped, watcher.Watch(other, _ => "other"));
        }
        finally
        {
            probe.Release();
        }
        Assert.Equal("queued", await queued.WaitAsync(Bound, Token));
        await drain;
        Assert.Equal(["active", "terminated", "queued"], probe.Entries);
        Assert.Equal(1, adapters);
        Assert.Equal(0, system.Snapshot.Queued);
        Assert.Equal(0, system.Snapshot.Executing);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CleanupDefinesTheUnwatchBoundary(bool cancel)
    {
        await using var system = new ActorSystem(2, 1, Bound);
        var entered = Signal();
        var release = Signal();
        var failure = new FormatException();
        var target = system.Spawn<int, int>(() =>
            new Target(async () =>
            {
                entered.SetResult();
                await release.Task.WaitAsync(Bound, Token);
                throw failure;
            })
        );
        var probe = new ActorTestProbe<Terminated<int, int>, int>(2, Bound, _ => 0);
        probe.Release();
        var watcher = system.Spawn<Terminated<int, int>, int>(() => probe);
        var terminated = target.ExpectFaultedAsync(Token);
        var stop = StopAsync(target);
        try
        {
            await entered.Task.WaitAsync(Bound, Token);
            Assert.False(terminated.IsCompleted);
            Assert.Equal(WatchResult.Accepted, watcher.Watch(target, notice => notice));
            if (cancel)
            {
                Assert.True(watcher.Unwatch(target));
                Assert.False(watcher.Unwatch(target));
            }
            Assert.Empty(probe.Entries);
        }
        finally
        {
            release.TrySetResult();
        }
        Assert.Same(failure, await Assert.ThrowsAsync<FormatException>(() => stop));
        Assert.Same(failure, await terminated);
        Assert.False(watcher.Unwatch(target));
        await StopAsync(watcher);
        if (cancel)
            Assert.Empty(probe.Entries);
        else
            Assert.Same(failure, Assert.Single(probe.Entries).Failure);
    }

    [Fact]
    public async Task CompletionRacingRegistrationAndUnwatchHasOneWinnerPerWatch()
    {
        const int rounds = 64;
        await using var system = new ActorSystem(3, 1, Bound);
        var observed = new ActorTestProbe<int, int>(rounds * 2, Bound, value => value);
        observed.Release();
        var watcher = system.Spawn<int, int>(() => observed);
        var expected = new List<int>();
        for (var i = 1; i <= rounds; i++)
        {
            var id = i;
            var target = system.Spawn<int, int>(() => new Target());
            var start = Signal();
            var cancel = i % 2 == 0;
            if (cancel)
                Assert.Equal(WatchResult.Accepted, watcher.Watch(target, _ => id));
            async Task<bool> RegisterOrCancelAsync()
            {
                await start.Task.WaitAsync(Bound, Token);
                if (cancel)
                    return !watcher.Unwatch(target);
                Assert.Equal(WatchResult.Accepted, watcher.Watch(target, _ => id));
                return true;
            }
            async Task EndAsync()
            {
                await start.Task.WaitAsync(Bound, Token);
                await StopAsync(target);
            }
            var delivery = RegisterOrCancelAsync();
            var end = EndAsync();
            start.SetResult();
            await end;
            if (await delivery)
                expected.Add(id);
            // The read is a barrier behind any committed notification.
            Assert.Equal(-id, await watcher.Ref.AskAsync(-id, Bound, Token));
            expected.Add(-id);
        }
        await StopAsync(watcher);
        Assert.Equal(expected, observed.Entries);
    }

    [Fact]
    public async Task WatchFollowsMailboxAcrossSiblingRestartButNeverAcrossNameReuse()
    {
        await using var system = new ActorSystem(4, 2, Bound);
        var parent = system.Spawn<int, int>(() => new Target());
        parent.SuperviseChildren(ActorSupervisionScope.AllForOne, new(1, Bound));
        static ValueTask<IActor<int, int>> Create() =>
            ValueTask.FromResult<IActor<int, int>>(new Target());
        var first = await system.SpawnChildAsync(parent, "catalog", Create);
        var sibling = await system.SpawnChildAsync(parent, "orders", Create);
        var probe = new ActorTestProbe<Terminated<int, int>, int>(3, Bound, _ => 0);
        probe.Release();
        var watcher = system.Spawn<Terminated<int, int>, int>(() => probe);
        Assert.Equal(WatchResult.Accepted, watcher.Watch(first, notice => notice));
        await Assert.ThrowsAsync<ActorFaultException>(() =>
            sibling.Ref.AskAsync(-1, Bound, Token).AsTask()
        );
        Assert.Equal(1, await first.Ref.AskAsync(1, Bound, Token));
        Assert.Equal(WatchResult.AlreadyWatching, watcher.Watch(first, notice => notice));
        Assert.Empty(probe.Entries);
        await StopAsync(first);
        var replacement = await system.SpawnChildAsync(parent, "catalog", Create);
        await StopAsync(replacement);
        await StopAsync(watcher);
        Assert.Same(first.Ref, Assert.Single(probe.Entries).Target);
    }

    [Fact]
    public async Task WatcherCloseDetachesAllLiveWatchesAndUnwatchFreesCapacity()
    {
        await using var system = new ActorSystem(4, 2, Bound);
        var watcher = system.Spawn<int, int>(() => new Target());
        var first = system.Spawn<int, int>(() => new Target());
        var second = system.Spawn<int, int>(() => new Target());
        var third = system.Spawn<int, int>(() => new Target());
        Assert.Equal(WatchResult.Accepted, watcher.Watch(first, _ => -1));
        Assert.Equal(WatchResult.Accepted, watcher.Watch(second, _ => -1));
        Assert.Equal(WatchResult.Full, watcher.Watch(third, _ => -1));
        Assert.True(watcher.Unwatch(first));
        Assert.Equal(0, first.Cell.Lifetime.WatcherCount);
        Assert.Equal(WatchResult.Accepted, watcher.Watch(third, _ => -1));
        Assert.Equal(1, second.Cell.Lifetime.WatcherCount);
        Assert.Equal(1, third.Cell.Lifetime.WatcherCount);
        await StopAsync(watcher);
        Assert.Equal(0, second.Cell.Lifetime.WatcherCount);
        Assert.Equal(0, third.Cell.Lifetime.WatcherCount);
        Assert.False(watcher.Unwatch(second));
    }

    [Fact]
    public async Task ShutdownAbortDiscardsNotificationBehindAnActiveTurn()
    {
        await using var system = new ActorSystem(2, 1, TimeSpan.Zero);
        var probe = new ActorTestProbe<int, int>(2, Bound, value => value);
        var watcher = system.Spawn<int, int>(() => probe);
        var target = system.Spawn<int, int>(() => new Target());
        Assert.Equal(WatchResult.Accepted, watcher.Watch(target, _ => 2));
        Assert.Equal(ActorAdmission.Accepted, watcher.Ref.TryTell(1));
        await probe.WaitForFirstEntryAsync(Token);
        await StopAsync(target);
        Assert.False(watcher.Unwatch(target));
        await system.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.Equal([1], probe.Entries);
        Assert.Equal(0, system.Snapshot.Actors);
        Assert.Equal(0, system.Snapshot.Executing);
        Assert.Equal(0, system.Snapshot.Queued);
    }

    [Fact]
    public async Task NotificationDuringWatcherRestartReachesOnlyTheReplacement()
    {
        await using var system = new ActorSystem(2, 1, Bound);
        var cleaning = Signal();
        var release = Signal();
        var replacement = new ActorTestProbe<int, int>(2, Bound, value => value);
        replacement.Release();
        var created = 0;
        var watcher = system.SpawnWithRestart<int, int>(
            1,
            Bound,
            () =>
                ++created == 1
                    ? new Target(async () =>
                    {
                        cleaning.SetResult();
                        await release.Task.WaitAsync(Bound, Token);
                    })
                    : replacement
        );
        var target = system.Spawn<int, int>(() => new Target());
        Assert.Equal(WatchResult.Accepted, watcher.Watch(target, _ => 1));
        Assert.Equal(ActorAdmission.Accepted, watcher.Ref.TryTell(-1));
        Task<int> read;
        try
        {
            await cleaning.Task.WaitAsync(Bound, Token);
            read = watcher.Ref.AskAsync(2, Bound, Token).AsTask();
            await StopAsync(target);
            Assert.Empty(replacement.Entries);
        }
        finally
        {
            release.TrySetResult();
        }
        Assert.Equal(2, await read.WaitAsync(Bound, Token));
        await StopAsync(watcher);
        Assert.Equal([1, 2], replacement.Entries);
        Assert.Equal(2, created);
    }

    [Fact]
    public async Task ThrowingAdapterFaultsOnlyWatcherAndIsNeverReplayed()
    {
        await using var system = new ActorSystem(2, 1, Bound);
        var watcher = system.SpawnWithRestart<int, int>(1, Bound, () => new Target());
        var target = system.Spawn<int, int>(() => new Target());
        var calls = 0;
        Assert.Equal(
            WatchResult.Accepted,
            watcher.Watch(
                target,
                _ =>
                {
                    calls++;
                    throw new InvalidOperationException();
                }
            )
        );
        await StopAsync(target);
        Assert.Equal(7, await watcher.Ref.AskAsync(7, Bound, Token));
        Assert.Equal(1, calls);
        Assert.Equal(1, system.Snapshot.Faults);
        Assert.True(target.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task SelfAndForeignTargetsAreRejectedAndMutualWatchesCanShutDown()
    {
        await using var system = new ActorSystem(2, 1, Bound);
        await using var other = new ActorSystem(1, 1, Bound);
        var first = system.Spawn<int, int>(() => new Target());
        var second = system.Spawn<int, int>(() => new Target());
        var foreign = other.Spawn<int, int>(() => new Target());
        Assert.Throws<ArgumentException>(() => first.Watch(first, _ => 0));
        Assert.Throws<ArgumentException>(() => first.Watch(foreign, _ => 0));
        Assert.Equal(WatchResult.Accepted, first.Watch(second, _ => 1));
        Assert.Equal(WatchResult.Accepted, second.Watch(first, _ => 2));
        await system.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.Equal(0, system.Snapshot.Actors);
    }
}
