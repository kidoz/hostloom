using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

public sealed class ActorChildTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class WorkerProbe(Func<ValueTask>? dispose = null)
    {
        internal int Disposals { get; private set; }
        internal int Turns { get; private set; }

        internal IActor<int, int> Create() => new Worker(this);

        internal ValueTask<IActor<int, int>> CreateAsync() => ValueTask.FromResult(Create());

        private sealed class Worker(WorkerProbe probe) : IActor<int, int>, IAsyncDisposable
        {
            public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
            {
                probe.Turns++;
                return message < 0 ? throw new FormatException() : ValueTask.FromResult(message);
            }

            public ValueTask DisposeAsync() => probe.OnDisposeAsync();
        }

        private ValueTask OnDisposeAsync()
        {
            Disposals++;
            return dispose?.Invoke() ?? ValueTask.CompletedTask;
        }
    }

    private static ValueTask<IActor<int, int>> Create() => new WorkerProbe().CreateAsync();

    private static async Task AssertRefusedAsync(Task spawn, ChildSpawnRefusal reason)
    {
        var error = await Assert
            .ThrowsAsync<ChildSpawnException>(() => spawn)
            .WaitAsync(Bound, Token);
        Assert.Equal(reason, error.Reason);
    }

    [Fact]
    public async Task NamesAreValidatedBeforeReservationAndScopedToOneParent()
    {
        await using var system = new ActorSystem(6, 1, Bound);
        var first = system.Spawn<int, int>(new WorkerProbe().Create);
        var second = system.Spawn<int, int>(new WorkerProbe().Create);
        var calls = 0;
        ValueTask<IActor<int, int>> Factory()
        {
            calls++;
            return Create();
        }
        foreach (var name in new string?[] { null, "", " ", "a/b", "..", "café", new('a', 65) })
        {
            var spawn = system.SpawnChildAsync(first, name!, Factory).AsTask();
            await Assert.ThrowsAnyAsync<ArgumentException>(() => spawn).WaitAsync(Bound, Token);
        }
        Assert.Equal(0, calls);
        Assert.Equal(2, system.Snapshot.Actors);
        await system.SpawnChildAsync(first, "catalog", Factory);
        await system.SpawnChildAsync(first, "Catalog", Factory);
        await system.SpawnChildAsync(second, "catalog", Factory);
        await system.SpawnChildAsync(first, "a-1_" + new string('b', 60), Factory);
        Assert.Equal(4, calls);
        Assert.Equal(6, system.Snapshot.Actors);
        await first.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.Equal(2, system.Snapshot.Actors);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PendingFactoryReservesNameAcrossProtocolsBeforeCapacityCheck(bool fail)
    {
        await using var system = new ActorSystem(2, 1, Bound);
        var parent = system.Spawn<int, int>(new WorkerProbe().Create);
        var release = Signal();
        var cause = new FormatException();
        var calls = 0;
        var pending = system
            .SpawnChildAsync<int, int, int, int>(
                parent,
                "catalog",
                async () =>
                {
                    calls++;
                    await release.Task.WaitAsync(Bound, Token);
                    return fail ? throw cause : await Create();
                }
            )
            .AsTask();
        try
        {
            foreach (var name in new[] { "catalog", "inventory" })
            {
                var spawn = system
                    .SpawnChildAsync<int, int, string, int>(
                        parent,
                        name,
                        () =>
                        {
                            calls++;
                            throw new InvalidOperationException();
                        }
                    )
                    .AsTask();
                await AssertRefusedAsync(
                    spawn,
                    name == "catalog" ? ChildSpawnRefusal.DuplicateName : ChildSpawnRefusal.Capacity
                );
            }
            Assert.Equal(1, calls);
            Assert.Equal(2, system.Snapshot.Actors);
            Assert.False(pending.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
        }
        if (fail)
            Assert.Same(
                cause,
                await Assert.ThrowsAsync<FormatException>(() => pending).WaitAsync(Bound, Token)
            );
        else
            await (await pending.WaitAsync(Bound, Token)).StopAsync(Token).WaitAsync(Bound, Token);
        Assert.Equal(1, system.Snapshot.Actors);
        var next = await system.SpawnChildAsync(parent, fail ? "catalog" : "inventory", Create);
        Assert.Equal(1, await next.Ref.AskAsync(1, Bound, Token));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NameReuseAfterCleanupNeverRedirectsOldReferences(bool fault)
    {
        await using var system = new ActorSystem(2, 1, Bound);
        var parent = system.Spawn<int, int>(new WorkerProbe().Create);
        var cleaning = Signal();
        var release = Signal();
        var old = new WorkerProbe(async () =>
        {
            cleaning.SetResult();
            await release.Task.WaitAsync(Bound, Token);
        });
        var child = await system.SpawnChildAsync<int, int, int, int>(
            parent,
            "catalog",
            old.CreateAsync
        );
        try
        {
            if (fault)
                Assert.Equal(ActorAdmission.Accepted, child.Ref.TryTell(-1));
            else
                _ = child.StopAsync(Token);
            await cleaning.Task.WaitAsync(Bound, Token);
            await AssertRefusedAsync(
                system.SpawnChildAsync(parent, "catalog", Create).AsTask(),
                ChildSpawnRefusal.DuplicateName
            );
            Assert.False(child.Completion.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
        }

        await JoinOldAsync(child.Completion);
        Assert.Equal(1, old.Disposals);
        var fresh = new WorkerProbe();
        var next = await system.SpawnChildAsync(parent, "catalog", fresh.CreateAsync);
        Assert.Equal(ActorAdmission.Stopped, child.Ref.TryTell(1));
        var error = await Assert.ThrowsAsync<ActorAdmissionException>(() =>
            child.Ref.AskAsync(2, Bound, Token).AsTask()
        );
        Assert.Equal(ActorAdmission.Stopped, error.Reason);
        await JoinOldAsync(child.StopAsync(Token));
        Assert.Equal(3, await next.Ref.AskAsync(3, Bound, Token));
        Assert.Equal(1, fresh.Turns);

        async Task JoinOldAsync(Task task)
        {
            if (fault)
                await Assert.ThrowsAsync<ActorFaultException>(() => task).WaitAsync(Bound, Token);
            else
                await task.WaitAsync(Bound, Token);
        }
    }

    [Fact]
    public async Task HandlerRestartRetainsNameAndMailbox()
    {
        await using var system = new ActorSystem(2, 1, Bound);
        var parent = system.Spawn<int, int>(new WorkerProbe().Create);
        var workers = new List<WorkerProbe>();
        ValueTask<IActor<int, int>> Factory()
        {
            var worker = new WorkerProbe();
            workers.Add(worker);
            return worker.CreateAsync();
        }
        var child = await system.SpawnChildAsync(parent, "catalog", Factory, new(1, Bound));
        await Assert.ThrowsAsync<ActorFaultException>(() =>
            child.Ref.AskAsync(-1, Bound, Token).AsTask()
        );
        Assert.Equal(1, await child.Ref.AskAsync(1, Bound, Token));
        await AssertRefusedAsync(
            system.SpawnChildAsync(parent, "catalog", Factory).AsTask(),
            ChildSpawnRefusal.DuplicateName
        );
        Assert.Equal(2, system.Snapshot.Actors);
        Assert.Equal(2, workers.Count);
        Assert.All(workers, worker => Assert.Equal(1, worker.Turns));
        await parent.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.All(workers, worker => Assert.Equal(1, worker.Disposals));
    }

    [Fact]
    public async Task ParentJoinsAllDescendantsAndPreservesBothCleanupFailures()
    {
        await using var system = new ActorSystem(4, 1, Bound);
        var root = new WorkerProbe();
        var branch = new WorkerProbe();
        var leafError = new FormatException();
        var siblingError = new InvalidOperationException();
        var release = Signal();
        var leaf = new WorkerProbe(async () =>
        {
            await release.Task.WaitAsync(Bound, Token);
            throw leafError;
        });
        var sibling = new WorkerProbe(() => throw siblingError);
        var parent = system.Spawn<int, int>(root.Create);
        var child = await system.SpawnChildAsync(parent, "catalog", branch.CreateAsync);
        await system.SpawnChildAsync(child, "eu", leaf.CreateAsync);
        var other = await system.SpawnChildAsync(parent, "inventory", sibling.CreateAsync);

        var stop = parent.StopAsync(Token);
        try
        {
            var failure = await Assert
                .ThrowsAsync<InvalidOperationException>(() => other.Completion)
                .WaitAsync(Bound, Token);
            Assert.Same(siblingError, failure);
            Assert.False(stop.IsCompleted);
            Assert.Equal(0, root.Disposals);
            Assert.Equal(0, branch.Disposals);
        }
        finally
        {
            release.TrySetResult();
        }

        var errors = await Assert
            .ThrowsAsync<AggregateException>(() => stop)
            .WaitAsync(Bound, Token);
        Assert.Equal(2, errors.InnerExceptions.Count);
        Assert.Contains(leafError, errors.InnerExceptions);
        Assert.Contains(siblingError, errors.InnerExceptions);
        Assert.All(
            new[] { root, branch, leaf, sibling },
            worker => Assert.Equal(1, worker.Disposals)
        );
        Assert.Equal(0, system.Snapshot.Actors);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ShutdownJoinsPendingFactoryAndSiblingBeforeParent(bool stopSystem, bool fail)
    {
        await using var system = new ActorSystem(3, 1, TimeSpan.Zero);
        var owner = new WorkerProbe();
        var parent = system.Spawn<int, int>(owner.Create);
        var releaseSibling = Signal();
        var sibling = new WorkerProbe(async () =>
            await releaseSibling.Task.WaitAsync(Bound, Token)
        );
        var other = await system.SpawnChildAsync(parent, "inventory", sibling.CreateAsync);
        var constructed = new WorkerProbe();
        var releaseFactory = Signal();
        var cause = new FormatException();
        var pending = system
            .SpawnChildAsync<int, int, int, int>(
                parent,
                "catalog",
                async () =>
                {
                    await releaseFactory.Task.WaitAsync(Bound, Token);
                    return fail ? throw cause : await constructed.CreateAsync();
                }
            )
            .AsTask();
        var reason = stopSystem ? ChildSpawnRefusal.SystemClosed : ChildSpawnRefusal.ParentClosed;
        var stop = stopSystem ? system.StopAsync(Token) : parent.StopAsync(Token);
        try
        {
            Assert.False(other.IsAdmissionOpen);
            Assert.False(stop.IsCompleted);
            await AssertRefusedAsync(
                system
                    .SpawnChildAsync<int, int, int, int>(
                        parent,
                        "catalog",
                        () => throw new InvalidOperationException()
                    )
                    .AsTask(),
                reason
            );
            using var cancellation = new CancellationTokenSource();
            var waiter = parent.StopAsync(cancellation.Token);
            await cancellation.CancelAsync();
            await Assert
                .ThrowsAnyAsync<OperationCanceledException>(() => waiter)
                .WaitAsync(Bound, Token);
            releaseFactory.SetResult();
            if (fail)
                Assert.Same(
                    cause,
                    await Assert.ThrowsAsync<FormatException>(() => pending).WaitAsync(Bound, Token)
                );
            else
                await AssertRefusedAsync(pending, reason);
            Assert.False(parent.Completion.IsCompleted);
            Assert.Equal(0, owner.Disposals);
        }
        finally
        {
            releaseFactory.TrySetResult();
            releaseSibling.TrySetResult();
        }
        await stop.WaitAsync(Bound, Token);
        Assert.Equal(1, owner.Disposals);
        Assert.Equal(1, sibling.Disposals);
        Assert.Equal(fail ? 0 : 1, constructed.Disposals);
        Assert.Equal(0, system.Snapshot.Actors);
    }
}
