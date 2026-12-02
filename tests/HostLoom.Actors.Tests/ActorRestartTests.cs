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
            ? system.SpawnWithRestart<int, int>(1, Bound, Create)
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
        var owner = system.SpawnWithRestart<int, int>(
            1,
            Bound,
            () =>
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
            }
        );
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
        var owner = system.SpawnWithRestart<int, int>(
            1,
            Bound,
            () =>
            {
                creations++;
                return new Worker(async () =>
                {
                    cleaning.TrySetResult();
                    await release.Task.WaitAsync(Bound, Token);
                });
            }
        );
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
        var owner = system.SpawnWithRestart<int, int>(
            1,
            Bound,
            () =>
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
            }
        );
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
    public async Task OnlyRestartsInsideTheSlidingWindowConsumeBudget()
    {
        var clock = new TestClock();
        await using var system = new ActorSystem(1, 2, Bound, clock);
        var generations = 0;
        var owner = system.SpawnWithRestart<int, int>(
            2,
            TimeSpan.FromSeconds(10),
            () =>
            {
                var generation = ++generations;
                return new Worker(
                    () => ValueTask.CompletedTask,
                    (message, _) =>
                        message == 0
                            ? throw new FormatException()
                            : ValueTask.FromResult(generation)
                );
            }
        );

        async Task FailTurn()
        {
            var failed = owner.Ref.AskAsync(0, Bound, Token).AsTask();
            await Assert.ThrowsAsync<ActorFaultException>(() => failed).WaitAsync(Bound, Token);
        }

        // At t=10 the first attempt expires. The one at t=4 still counts.
        foreach (var (advance, generation) in new[] { (0, 2), (4, 3), (6, 4) })
        {
            clock.Advance(TimeSpan.FromSeconds(advance));
            await FailTurn();
            Assert.Equal(
                generation,
                await owner.Ref.AskAsync(1, Bound, Token).AsTask().WaitAsync(Bound, Token)
            );
        }
        clock.Advance(TimeSpan.FromSeconds(1));
        await FailTurn();
        await Assert
            .ThrowsAsync<ActorFaultException>(() => owner.Completion)
            .WaitAsync(Bound, Token);
        Assert.Equal(4, generations);
        Assert.Equal(4, system.Snapshot.Faults);
    }

    [Fact]
    public async Task BackoffDefersReplacementUntilTheDeadline()
    {
        var clock = new TestClock();
        await using var system = new ActorSystem(1, 1, Bound, clock);
        var backoff = TimeSpan.FromSeconds(2);
        var due = clock.GetUtcNow() + backoff;
        var creations = 0;
        var owner = system.SpawnWithRestart<int, int>(
            1,
            Bound,
            () =>
            {
                var generation = ++creations;
                return new Worker(
                    () => ValueTask.CompletedTask,
                    (message, _) =>
                        generation == 1
                            ? throw new FormatException()
                            : ValueTask.FromResult(message)
                );
            },
            backoff
        );
        Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
        await TestWait.WaitUntilAsync(() => clock.PendingTimersDueAt(due) == 1);
        var queued = owner.Ref.AskAsync(2, Bound, Token).AsTask();
        var tick = TimeSpan.FromTicks(1);
        clock.Advance(backoff - tick);
        Assert.False(queued.IsCompleted);
        Assert.Equal(ActorAdmission.Full, owner.Ref.TryTell(3));
        Assert.Equal(1, creations);
        clock.Advance(tick);
        Assert.Equal(2, await queued.WaitAsync(Bound, Token));
        Assert.Equal(2, creations);
        await owner.StopAsync(Token).WaitAsync(Bound, Token);
    }

    private sealed class EndpointRandom(bool upper) : Random
    {
        public override long NextInt64(long minValue, long maxValue) =>
            upper ? maxValue - 1 : minValue;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task JitteredBackoffDoublesToCapAndResetsAfterAQuietWindow(bool upper)
    {
        var clock = new TestClock();
        var start = clock.GetUtcNow();
        await using var system = new ActorSystem(1, 1, Bound, clock);
        var generation = 0;
        var owner = system.SpawnWithRestart<int, int>(
            3,
            TimeSpan.FromMilliseconds(100),
            () =>
            {
                var current = ++generation;
                return new Worker(
                    () => ValueTask.CompletedTask,
                    (message, _) =>
                        message == 0 ? throw new FormatException() : ValueTask.FromResult(current)
                );
            },
            backoff: TimeSpan.FromMilliseconds(7),
            maxBackoff: TimeSpan.FromMilliseconds(19),
            random: new EndpointRandom(upper)
        );

        // At 139 ms two old grants have expired. At 239 ms the last grant has expired too.
        var expectedGeneration = 1;
        foreach (
            var (faultAt, low, high) in new[]
            {
                (0, 4, 7),
                (20, 7, 14),
                (40, 10, 19),
                (139, 10, 19),
                (239, 4, 7),
            }
        )
        {
            var faultTime = start + TimeSpan.FromMilliseconds(faultAt);
            clock.Advance(faultTime - clock.GetUtcNow());
            var failed = owner.Ref.AskAsync(0, Bound, Token).AsTask();
            await Assert.ThrowsAsync<ActorFaultException>(() => failed).WaitAsync(Bound, Token);

            var delay = TimeSpan.FromMilliseconds(upper ? high : low);
            await TestWait.WaitUntilAsync(() => clock.PendingTimersDueAt(faultTime + delay) == 1);
            var queued = owner.Ref.AskAsync(1, Bound, Token).AsTask();
            clock.Advance(delay - TimeSpan.FromTicks(1));
            Assert.False(queued.IsCompleted);
            Assert.Equal(expectedGeneration, generation);
            clock.Advance(TimeSpan.FromTicks(1));
            Assert.Equal(++expectedGeneration, await queued.WaitAsync(Bound, Token));
        }
    }

    [Theory]
    [InlineData(0, 1)]
    [InlineData(10, 9)]
    [InlineData(1, 4294967295L)]
    public async Task InvalidExponentialBoundsAreRejectedBeforeSpawn(long initial, long maximum)
    {
        await using var system = new ActorSystem(1, 1, Bound);
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            system.SpawnWithRestart<int, int>(
                1,
                Bound,
                () => throw new InvalidOperationException("Factory was invoked."),
                TimeSpan.FromMilliseconds(initial),
                TimeSpan.FromMilliseconds(maximum)
            )
        );
        Assert.Equal(0, system.Snapshot.Actors);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task StopCancelsArmedBackoffAndSettlesQueuedAsk(bool stopSystem, bool exponential)
    {
        var clock = new TestClock();
        ActorFaultException? shutdownFault = null;
        try
        {
            await using var system = new ActorSystem(1, 1, Bound, clock);
            var backoff = TimeSpan.FromMinutes(1);
            var due = clock.GetUtcNow() + (exponential ? backoff / 2 : backoff);
            var creations = 0;
            var owner = system.SpawnWithRestart<int, int>(
                1,
                Bound,
                () =>
                {
                    creations++;
                    return new Worker(() => ValueTask.CompletedTask);
                },
                backoff,
                maxBackoff: exponential ? backoff * 2 : null,
                random: new EndpointRandom(false)
            );
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
            await TestWait.WaitUntilAsync(() => clock.PendingTimersDueAt(due) == 1);
            var queued = owner.Ref.AskAsync(2, Bound, Token).AsTask();
            var stop = stopSystem ? system.StopAsync(Token) : owner.StopAsync(Token);
            var fault = await Assert
                .ThrowsAsync<ActorFaultException>(() => stop)
                .WaitAsync(Bound, Token);
            Assert.IsType<FormatException>(fault.InnerException);
            await Assert
                .ThrowsAsync<ActorTerminatedException>(() => queued)
                .WaitAsync(Bound, Token);
            Assert.Equal(0, clock.PendingTimersDueAt(due));
            await TestWait.WaitUntilAsync(() => clock.PendingTimers == 0);
            clock.Advance(backoff);
            Assert.Equal(1, creations);
            Assert.Equal(0, system.Snapshot.Actors);
            Assert.Equal(1, system.Snapshot.Discarded);
            if (stopSystem)
                shutdownFault = fault;
        }
        catch (ActorFaultException error) when (ReferenceEquals(error, shutdownFault))
        {
            // Disposal joins the same failed system shutdown after the assertions above.
        }
    }

    [Fact]
    public async Task SecondHandlerFaultExhaustsSingleRestart()
    {
        await using var system = new ActorSystem(1, 2, Bound);
        var disposals = 0;
        var owner = system.SpawnWithRestart<int, int>(
            1,
            Bound,
            () =>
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
