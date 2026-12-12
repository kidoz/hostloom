using System.Collections.Concurrent;
using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

public sealed class ActorSupervisionTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class Probe
    {
        private int _created;
        private int _disposed;
        internal int Created => Volatile.Read(ref _created);
        internal int Disposed => Volatile.Read(ref _disposed);
        internal ConcurrentQueue<(int Generation, int Message)> Entries { get; } = new();
        internal Func<int, Task>? Construct { get; init; }
        internal Func<int, Task>? Receive { get; init; }
        internal Func<int, Task>? Cleanup { get; init; }

        internal async ValueTask<IActor<int, int>> CreateAsync()
        {
            var generation = Interlocked.Increment(ref _created);
            if (Construct is not null)
                await Construct(generation);
            return new Worker(this, generation);
        }

        private sealed class Worker(Probe probe, int generation)
            : IActor<int, int>,
                IAsyncDisposable
        {
            public async ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
            {
                probe.Entries.Enqueue((generation, message));
                if (probe.Receive is not null)
                    await probe.Receive(message);
                return message < 0 ? throw new FormatException() : generation;
            }

            public async ValueTask DisposeAsync()
            {
                Interlocked.Increment(ref probe._disposed);
                if (probe.Cleanup is not null)
                    await probe.Cleanup(generation);
            }
        }
    }

    private static async Task<ActorHandle<int, int>> ParentAsync(
        ActorSystem system,
        ActorSupervisionScope scope,
        int limit = 3,
        TimeSpan backoff = default
    )
    {
        var parent = await system.SpawnAsync(new Probe().CreateAsync);
        parent.SuperviseChildren(scope, new(limit, TimeSpan.FromMinutes(1), backoff));
        return parent;
    }

    private static Task<int> Ask(ActorHandle<int, int> actor, int message) =>
        actor.Ref.AskAsync(message, Bound, Token).AsTask().WaitAsync(Bound, Token);

    [Theory]
    [InlineData(nameof(ActorSupervisionScope.OneForOne), 1, 1)]
    [InlineData(nameof(ActorSupervisionScope.AllForOne), 2, 2)]
    [InlineData(nameof(ActorSupervisionScope.RestForOne), 1, 2)]
    public async Task FaultReplacesOnlySelectedSiblingsIncludingIdleReaders(
        string scope,
        int olderGeneration,
        int youngerGeneration
    )
    {
        await using var system = new ActorSystem(5, 1, Bound);
        var parent = await ParentAsync(system, Enum.Parse<ActorSupervisionScope>(scope));
        var older = new Probe();
        var failed = new Probe();
        var younger = new Probe();
        var first = await system.SpawnChildAsync(parent, "z", older.CreateAsync);
        var second = await system.SpawnChildAsync(parent, "m", failed.CreateAsync);
        var last = await system.SpawnChildAsync(parent, "a", younger.CreateAsync);
        var unrelated = await system.SpawnAsync(new Probe().CreateAsync);

        await Assert.ThrowsAsync<ActorFaultException>(() => Ask(second, -1));
        Assert.Equal(2, await Ask(second, 1));
        // No send to the idle siblings was needed to trigger their replacements.
        Assert.Equal(olderGeneration, older.Created);
        Assert.Equal(youngerGeneration, younger.Created);
        Assert.Equal(olderGeneration, await Ask(first, 1));
        Assert.Equal(youngerGeneration, await Ask(last, 1));
        Assert.Equal(1, await Ask(parent, 1));
        Assert.Equal(1, await Ask(unrelated, 1));
        Assert.Equal([(1, -1), (2, 1)], failed.Entries.ToArray());
        Assert.Equal(1, system.Snapshot.Faults);
        Assert.Equal(5, system.Snapshot.Actors);
        await parent.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.All(
            new[] { older, failed, younger },
            probe => Assert.Equal(probe.Created, probe.Disposed)
        );
        Assert.Equal(1, system.Snapshot.Actors);
    }

    [Fact]
    public async Task RestForOneUsesReservationOrderAcrossSlowConstructionAndNameReuse()
    {
        await using var system = new ActorSystem(4, 2, Bound);
        var parent = await ParentAsync(system, ActorSupervisionScope.RestForOne);
        var release = Signal();
        var slow = new Probe { Construct = _ => release.Task.WaitAsync(Bound, Token) };
        var first = system.SpawnChildAsync(parent, "first", slow.CreateAsync).AsTask();
        var other = await system.SpawnChildAsync(parent, "other", new Probe().CreateAsync);
        var source = await system.SpawnChildAsync(parent, "source", new Probe().CreateAsync);
        release.SetResult();
        var oldest = await first.WaitAsync(Bound, Token);
        await other.StopAsync(Token).WaitAsync(Bound, Token);
        var newest = await system.SpawnChildAsync(parent, "other", new Probe().CreateAsync);

        Assert.Equal(ActorAdmission.Accepted, source.Ref.TryTell(-1));
        Assert.Equal(2, await Ask(source, 1));
        Assert.Equal(1, await Ask(oldest, 1));
        Assert.Equal(2, await Ask(newest, 1));
        Assert.Equal(ActorAdmission.Stopped, other.Ref.TryTell(1));
    }

    [Theory]
    [InlineData(nameof(ActorSupervisionScope.RestForOne), false)]
    [InlineData(nameof(ActorSupervisionScope.RestForOne), true)]
    [InlineData(nameof(ActorSupervisionScope.AllForOne), false)]
    [InlineData(nameof(ActorSupervisionScope.AllForOne), true)]
    public async Task OverlappingFaultsCoalesceAndPreserveFullSiblingFifo(
        string scope,
        bool olderFailsFirst
    )
    {
        await using var system = new ActorSystem(4, 2, Bound);
        var parent = await ParentAsync(system, Enum.Parse<ActorSupervisionScope>(scope));
        var releaseFirst = Signal();
        var releaseSecond = Signal();
        var releaseLast = Signal();
        var entered = Signal();
        var remaining = 3;
        Probe HoldFirstTurn(Task release) =>
            new()
            {
                Receive = value =>
                {
                    if (value is not (-1 or 1))
                        return Task.CompletedTask;
                    if (Interlocked.Decrement(ref remaining) == 0)
                        entered.SetResult();
                    return release.WaitAsync(Bound, Token);
                },
            };
        var older = HoldFirstTurn(releaseFirst.Task);
        var younger = HoldFirstTurn(releaseSecond.Task);
        var busy = HoldFirstTurn(releaseLast.Task);
        var first = await system.SpawnChildAsync(parent, "catalog", older.CreateAsync);
        var second = await system.SpawnChildAsync(parent, "inventory", younger.CreateAsync);
        var last = await system.SpawnChildAsync(parent, "orders", busy.CreateAsync);
        var a = Ask(first, -1);
        var b = Ask(second, -1);
        var live = Ask(last, 1);
        try
        {
            await entered.Task.WaitAsync(Bound, Token);
            Assert.Equal(ActorAdmission.Accepted, last.Ref.TryTell(2));
            var queued = Ask(last, 3);
            Assert.Equal(ActorAdmission.Full, last.Ref.TryTell(4));
            (olderFailsFirst ? releaseFirst : releaseSecond).SetResult();
            await Assert.ThrowsAsync<ActorFaultException>(() => olderFailsFirst ? a : b);
            (olderFailsFirst ? releaseSecond : releaseFirst).SetResult();
            await Assert.ThrowsAsync<ActorFaultException>(() => olderFailsFirst ? b : a);
            var next = Ask(first, 2);
            await TestWait.WaitUntilAsync(() => older.Created == 2 && younger.Created == 2);
            Assert.False(next.IsCompleted);
            Assert.Equal(1, busy.Created);
            Assert.Equal(0, busy.Disposed);
            releaseLast.SetResult();
            Assert.Equal(1, await live);
            Assert.Equal(2, await next);
            Assert.Equal(2, await queued);
            Assert.Equal([(1, 1), (2, 2), (2, 3)], busy.Entries.ToArray());
            Assert.Equal([(1, -1), (2, 2)], older.Entries.ToArray());
            Assert.Equal([(1, -1)], younger.Entries.ToArray());
            Assert.Equal(2, system.Snapshot.Faults);
            Assert.Equal(0, system.Snapshot.Discarded);
        }
        finally
        {
            releaseFirst.TrySetResult();
            releaseSecond.TrySetResult();
            releaseLast.TrySetResult();
        }
        await parent.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.All(
            new[] { older, younger, busy },
            probe =>
            {
                Assert.Equal(2, probe.Created);
                Assert.Equal(2, probe.Disposed);
            }
        );
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task BrokenSiblingReplacementSettlesQueueAndReleasesSurvivors(bool cleanupFails)
    {
        await using var system = new ActorSystem(3, 1, Bound);
        var parent = await ParentAsync(system, ActorSupervisionScope.AllForOne);
        var entered = Signal();
        var release = Signal();
        var cause = new InvalidOperationException();
        async Task FailAsync()
        {
            entered.SetResult();
            await release.Task.WaitAsync(Bound, Token);
            throw cause;
        }
        var broken = new Probe
        {
            Construct = generation => generation == 2 ? FailAsync() : Task.CompletedTask,
            Cleanup = _ => cleanupFails ? FailAsync() : Task.CompletedTask,
        };
        var sibling = await system.SpawnChildAsync(parent, "inventory", broken.CreateAsync);
        var source = await system.SpawnChildAsync(parent, "catalog", new Probe().CreateAsync);
        await Assert.ThrowsAsync<ActorFaultException>(() => Ask(source, -1));
        await entered.Task.WaitAsync(Bound, Token);
        var neverStarted = Ask(sibling, 1);
        var next = Ask(source, 1);
        release.SetResult();
        await Assert.ThrowsAsync<ActorTerminatedException>(() => neverStarted);
        Assert.Same(
            cause,
            await Assert
                .ThrowsAsync<InvalidOperationException>(() => sibling.Completion)
                .WaitAsync(Bound, Token)
        );
        Assert.Equal(2, await next);
        Assert.Empty(broken.Entries);
        Assert.Equal(1, broken.Disposed);
        Assert.Equal(1, system.Snapshot.Discarded);
        var replacement = await system.SpawnChildAsync(
            parent,
            "inventory",
            new Probe().CreateAsync
        );
        Assert.Equal(1, await Ask(replacement, 1));
    }

    [Fact]
    public async Task PendingInitialFactoryIsExcludedAndTimedOutAskKeepsItsPlace()
    {
        var clock = new TestClock();
        await using var system = new ActorSystem(4, 2, Bound, clock);
        var parent = await ParentAsync(system, ActorSupervisionScope.AllForOne);
        var initial = Signal();
        var restart = Signal();
        var entered = Signal();
        var pending = new Probe { Construct = _ => initial.Task.WaitAsync(Bound, Token) };
        var starting = system.SpawnChildAsync(parent, "inventory", pending.CreateAsync).AsTask();
        var slow = new Probe
        {
            Construct = async generation =>
            {
                if (generation == 2)
                {
                    entered.SetResult();
                    await restart.Task.WaitAsync(Bound, Token);
                }
            },
        };
        var sibling = await system.SpawnChildAsync(parent, "orders", slow.CreateAsync);
        var source = await system.SpawnChildAsync(parent, "catalog", new Probe().CreateAsync);
        try
        {
            await Assert.ThrowsAsync<ActorFaultException>(() => Ask(source, -1));
            await entered.Task.WaitAsync(Bound, Token);
            var timeout = TimeSpan.FromSeconds(1);
            var queued = sibling.Ref.AskAsync(1, timeout, Token).AsTask();
            clock.Advance(timeout);
            await Assert.ThrowsAsync<TimeoutException>(() => queued).WaitAsync(Bound, Token);
            Assert.Empty(slow.Entries);
            restart.SetResult();
            Assert.Equal(2, await Ask(sibling, 2));
            Assert.Equal([(2, 1), (2, 2)], slow.Entries.ToArray());
            Assert.Equal(1, system.Snapshot.Timeouts);
            Assert.False(starting.IsCompleted);
        }
        finally
        {
            restart.TrySetResult();
            initial.TrySetResult();
        }
        Assert.Equal(1, await Ask(await starting.WaitAsync(Bound, Token), 1));
        Assert.Equal(1, pending.Created);
    }

    [Fact]
    public async Task InvalidAndConflictingPoliciesFailBeforeReservation()
    {
        await using var system = new ActorSystem(3, 1, Bound);
        var parent = await system.SpawnAsync(new Probe().CreateAsync);
        var scope = ActorSupervisionScope.AllForOne;
        var options = new ActorRestartOptions(1, Bound);
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            parent.SuperviseChildren(scope, new(0, Bound))
        );
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            parent.SuperviseChildren((ActorSupervisionScope)99, options)
        );
        parent.SuperviseChildren(scope, options);
        Assert.Throws<InvalidOperationException>(() => parent.SuperviseChildren(scope, options));
        var probe = new Probe();
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            system.SpawnChildAsync(parent, "orders", probe.CreateAsync, options).AsTask()
        );
        Assert.Equal(0, probe.Created);
        Assert.Equal(1, system.Snapshot.Actors);
        var child = await system.SpawnChildAsync(parent, "orders", probe.CreateAsync);
        Assert.Equal(1, await Ask(child, 1));
        await parent.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.Throws<InvalidOperationException>(() => child.SuperviseChildren(scope, options));
    }

    [Fact]
    public async Task OnlyFaultingChildrenSpendBudgetAndExhaustionEscalatesOnce()
    {
        await using var system = new ActorSystem(3, 1, Bound, new TestClock());
        var parent = await ParentAsync(system, ActorSupervisionScope.AllForOne, limit: 1);
        var a = await system.SpawnChildAsync(parent, "catalog", new Probe().CreateAsync);
        var b = await system.SpawnChildAsync(parent, "orders", new Probe().CreateAsync);
        await Assert.ThrowsAsync<ActorFaultException>(() => Ask(a, -1));
        Assert.Equal(2, await Ask(b, 1));
        await Assert.ThrowsAsync<ActorFaultException>(() => Ask(b, -1));
        Assert.Equal(3, await Ask(a, 1));
        var cause = await Assert.ThrowsAsync<ActorFaultException>(() => Ask(a, -1));
        Assert.Same(cause, parent.ChildEscalation);
        Assert.Same(
            cause,
            await Assert
                .ThrowsAsync<ActorFaultException>(() => parent.Completion)
                .WaitAsync(Bound, Token)
        );
        Assert.Equal(ActorAdmission.Stopped, b.Ref.TryTell(1));
        Assert.Equal(0, system.Snapshot.Actors);
    }

    [Fact]
    public async Task ParentStopInterruptsBackoffAndJoinsCommittedSiblingFactory()
    {
        var clock = new TestClock();
        await using var system = new ActorSystem(3, 1, Bound, clock);
        var delay = TimeSpan.FromMinutes(1);
        var parent = await ParentAsync(system, ActorSupervisionScope.AllForOne, backoff: delay);
        var release = Signal();
        var slow = new Probe
        {
            Construct = n => n == 2 ? release.Task.WaitAsync(Bound, Token) : Task.CompletedTask,
        };
        var failed = new Probe();
        var a = await system.SpawnChildAsync(parent, "catalog", failed.CreateAsync);
        var b = await system.SpawnChildAsync(parent, "orders", slow.CreateAsync);
        var cause = await Assert.ThrowsAsync<ActorFaultException>(() => Ask(a, -1));
        await TestWait.WaitUntilAsync(() =>
            slow.Created == 2 && clock.PendingTimersDueAt(clock.GetUtcNow() + delay) == 1
        );
        var dropped = Ask(a, 1);
        var drained = Ask(b, 1);
        var stop = parent.StopAsync(Token);
        try
        {
            await Assert.ThrowsAsync<ActorTerminatedException>(() => dropped);
            Assert.False(stop.IsCompleted);
            Assert.Equal(1, failed.Created);
            Assert.Equal(1, slow.Disposed);
        }
        finally
        {
            release.TrySetResult();
        }
        Assert.Equal(2, await drained);
        Assert.Same(
            cause,
            await Assert.ThrowsAsync<ActorFaultException>(() => stop).WaitAsync(Bound, Token)
        );
        Assert.Equal(2, slow.Disposed);
        Assert.Equal(0, system.Snapshot.Actors);
        await TestWait.WaitUntilAsync(() => clock.PendingTimers == 0);
    }
}
