using System.Collections.Concurrent;
using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

public sealed class ActorRestartTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task QueuedAskAfterHandlerFaultFollowsSelectedPolicy(bool restart)
    {
        await using var system = new ActorSystem(1, 2, Bound);
        var entered = Signal();
        var release = Signal();
        var entries = new ConcurrentQueue<(int Generation, int Message)>();
        var generations = 0;
        var disposals = 0;
        IActor<int, int> Create()
        {
            var generation = ++generations;
            Assert.Equal(generation - 1, disposals);
            int sum = 0;
            return new Worker(
                () =>
                {
                    disposals++;
                    return ValueTask.CompletedTask;
                },
                async (message, _) =>
                {
                    entries.Enqueue((generation, message));
                    sum += message;
                    if (message == 1)
                    {
                        entered.SetResult();
                        await release.Task.WaitAsync(Bound, Token);
                        throw new FormatException();
                    }
                    return sum;
                }
            );
        }
        var owner = restart
            ? system.SpawnWithSingleRestart<int, int>(Create)
            : system.Spawn<int, int>(Create);
        var reference = owner.Ref;
        var failed = reference.AskAsync(1, Bound, Token).AsTask();
        Task<int> queued;
        try
        {
            await entered.Task.WaitAsync(Bound, Token);
            Assert.Equal(ActorAdmission.Accepted, reference.TryTell(2));
            queued = reference.AskAsync(4, Bound, Token).AsTask();
            Assert.Equal(ActorAdmission.Full, reference.TryTell(8));
        }
        finally
        {
            release.TrySetResult();
        }
        var fault = await Assert
            .ThrowsAsync<ActorFaultException>(() => failed)
            .WaitAsync(Bound, Token);
        Assert.IsType<FormatException>(fault.InnerException);
        if (restart)
        {
            Assert.Equal(6, await queued.WaitAsync(Bound, Token));
            Assert.False(owner.Completion.IsCompleted);
            Assert.Equal(14, await reference.AskAsync(8, Bound, Token));
            await owner.StopAsync(Token).WaitAsync(Bound, Token);
            Assert.Equal([(1, 1), (2, 2), (2, 4), (2, 8)], entries.ToArray());
        }
        else
        {
            await Assert
                .ThrowsAsync<ActorTerminatedException>(() => queued)
                .WaitAsync(Bound, Token);
            await Assert
                .ThrowsAsync<ActorFaultException>(() => owner.Completion)
                .WaitAsync(Bound, Token);
            Assert.Equal([(1, 1)], entries.ToArray());
        }
        Assert.Equal(ActorAdmission.Stopped, reference.TryTell(16));
        Assert.Equal(restart ? 2 : 1, disposals);
        Assert.Equal(1, system.Snapshot.Faults);
        Assert.Equal(restart ? 0 : 2, system.Snapshot.Discarded);
    }

    private sealed class Worker(
        Func<ValueTask> dispose,
        Func<int, CancellationToken, ValueTask<int>>? receive = null
    ) : IActor<int, int>, IAsyncDisposable
    {
        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping) =>
            receive?.Invoke(message, stopping) ?? throw new FormatException();

        public ValueTask DisposeAsync() => dispose();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task FailedRestartTerminatesQueuedAskAndReleasesPopulation(bool cleanupFails)
    {
        await using var system = new ActorSystem(1, 1, Bound);
        var cleaning = Signal();
        var release = Signal();
        int creations = 0,
            disposals = 0;
        var owner = system.SpawnWithSingleRestart<int, int>(() =>
        {
            if (++creations > 1)
                throw new InvalidOperationException("Construction failed.");
            return new Worker(async () =>
            {
                disposals++;
                cleaning.TrySetResult();
                await release.Task.WaitAsync(Bound, Token);
                if (cleanupFails)
                    throw new InvalidOperationException("Cleanup failed.");
            });
        });
        Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
        await cleaning.Task.WaitAsync(Bound, Token);
        var queued = owner.Ref.AskAsync(2, Bound, Token).AsTask();
        try
        {
            Assert.Equal(1, system.Snapshot.Actors);
            Assert.Equal(ActorAdmission.Full, owner.Ref.TryTell(3));
        }
        finally
        {
            release.TrySetResult();
        }
        await Assert.ThrowsAsync<ActorTerminatedException>(() => queued).WaitAsync(Bound, Token);
        var error = await Assert
            .ThrowsAsync<AggregateException>(() => owner.Completion)
            .WaitAsync(Bound, Token);
        Assert.Collection(
            error.InnerExceptions,
            first => Assert.IsType<ActorFaultException>(first),
            second => Assert.IsType<InvalidOperationException>(second)
        );
        Assert.Equal(cleanupFails ? 1 : 2, creations);
        Assert.Equal(1, disposals);
        Assert.Equal(0, system.Snapshot.Actors);
        Assert.Equal(1, system.Snapshot.Discarded);
    }

    [Fact]
    public async Task GracefulStopDuringFaultCleanupVetoesPendingRestart()
    {
        await using var system = new ActorSystem(1, 1, Bound);
        var cleaning = Signal();
        var release = Signal();
        var creations = 0;
        var owner = system.SpawnWithSingleRestart<int, int>(() =>
        {
            creations++;
            return new Worker(async () =>
            {
                cleaning.TrySetResult();
                await release.Task.WaitAsync(Bound, Token);
            });
        });
        var failed = owner.Ref.AskAsync(1, Bound, Token).AsTask();
        await cleaning.Task.WaitAsync(Bound, Token);
        var queued = owner.Ref.AskAsync(2, Bound, Token).AsTask();
        var stop = owner.StopAsync(Token);
        try
        {
            await Assert.ThrowsAsync<ActorFaultException>(() => failed).WaitAsync(Bound, Token);
            Assert.Equal(ActorAdmission.Stopped, owner.Ref.TryTell(3));
            Assert.False(stop.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
        }
        await Assert.ThrowsAsync<ActorTerminatedException>(() => queued).WaitAsync(Bound, Token);
        await Assert.ThrowsAsync<ActorFaultException>(() => stop).WaitAsync(Bound, Token);
        Assert.Equal(1, creations);
    }

    [Fact]
    public async Task TimedOutQueuedAskKeepsItsTurnAcrossRestart()
    {
        var clock = new TestClock();
        await using var system = new ActorSystem(1, 2, Bound, clock);
        var cleaning = Signal();
        var release = Signal();
        var creations = 0;
        var sum = 0;
        var owner = system.SpawnWithSingleRestart<int, int>(() =>
        {
            if (++creations == 1)
                return new Worker(async () =>
                {
                    cleaning.TrySetResult();
                    await release.Task.WaitAsync(Bound, Token);
                });
            return new Worker(
                () => ValueTask.CompletedTask,
                (message, _) => ValueTask.FromResult(sum += message)
            );
        });
        Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
        await cleaning.Task.WaitAsync(Bound, Token);
        var budget = TimeSpan.FromMilliseconds(50);
        var abandoned = owner.Ref.AskAsync(2, budget, Token).AsTask();
        var queued = owner.Ref.AskAsync(4, Bound, Token).AsTask();
        try
        {
            clock.Advance(budget);
            await Assert.ThrowsAsync<TimeoutException>(() => abandoned).WaitAsync(Bound, Token);
            Assert.False(queued.IsCompleted);
            Assert.Equal(ActorAdmission.Full, owner.Ref.TryTell(8));
        }
        finally
        {
            release.TrySetResult();
        }
        Assert.Equal(6, await queued.WaitAsync(Bound, Token));
        await owner.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.Equal(1, system.Snapshot.Timeouts);
        Assert.Equal(0, system.Snapshot.Discarded);
    }

    [Fact]
    public async Task SecondHandlerFaultExhaustsSingleRestart()
    {
        await using var system = new ActorSystem(1, 2, Bound);
        var disposals = 0;
        var owner = system.SpawnWithSingleRestart<int, int>(() =>
            new Worker(() =>
            {
                disposals++;
                return ValueTask.CompletedTask;
            })
        );
        for (var message = 0; message < 2; message++)
        {
            var ask = owner.Ref.AskAsync(message, Bound, Token).AsTask();
            await Assert.ThrowsAsync<ActorFaultException>(() => ask).WaitAsync(Bound, Token);
        }
        await Assert
            .ThrowsAsync<ActorFaultException>(() => owner.Completion)
            .WaitAsync(Bound, Token);
        Assert.Equal(ActorAdmission.Stopped, owner.Ref.TryTell(3));
        Assert.Equal(2, disposals);
        Assert.Equal(2, system.Snapshot.Faults);
    }
}
