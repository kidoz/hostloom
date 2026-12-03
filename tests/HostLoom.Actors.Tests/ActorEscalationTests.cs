using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

public sealed class ActorEscalationTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class Worker<T>(
        Func<T, CancellationToken, ValueTask<int>> receive,
        Func<ValueTask>? dispose = null
    ) : IActor<T, int>, IAsyncDisposable
    {
        public Worker(Func<T, ValueTask<int>> receive, Func<ValueTask>? dispose = null)
            : this((message, _) => receive(message), dispose) { }

        public ValueTask<int> ReceiveAsync(T message, CancellationToken stopping) =>
            receive(message, stopping);

        public ValueTask DisposeAsync() => dispose?.Invoke() ?? ValueTask.CompletedTask;
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public async Task EleventhChildFaultReachesBusyParentExactlyOnce(
        bool finalAsk,
        bool expireQueuedAsk
    )
    {
        var clock = new TestClock();
        await using var system = new ActorSystem(2, 2, Bound, clock);
        var entered = Signal();
        var throwFault = Signal();
        var childAskQueued = Signal();
        var disposingChild = Signal();
        var releaseDisposal = Signal();
        var cause = new FormatException("Eleventh failure.");
        var generations = 0;
        var childDisposals = 0;
        var parentTurns = 0;
        var parentDisposals = 0;
        var failedMessages = new List<int>();
        IActor<int, int> CreateChild()
        {
            var generation = ++generations;
            return new Worker<int>(
                async message =>
                {
                    if (message == -1)
                        return generation;
                    failedMessages.Add(message);
                    if (message == 11)
                    {
                        entered.SetResult();
                        await throwFault.Task.WaitAsync(Bound, Token);
                        throw cause;
                    }
                    throw new FormatException();
                },
                async () =>
                {
                    if (generation == 11)
                    {
                        disposingChild.SetResult();
                        await releaseDisposal.Task.WaitAsync(Bound, Token);
                    }
                    ++childDisposals;
                }
            );
        }
        var (parent, child) = await system.SpawnOwnedPairAsync<IActorRef<int, int>, int, int, int>(
            () =>
                new Worker<IActorRef<int, int>>(
                    async target =>
                    {
                        parentTurns++;
                        var ask = target.AskAsync(13, Bound, Token).AsTask();
                        childAskQueued.SetResult();
                        await Assert
                            .ThrowsAsync<ActorTerminatedException>(() => ask)
                            .WaitAsync(Bound, Token);
                        return 42;
                    },
                    () =>
                    {
                        Assert.Equal(11, childDisposals);
                        parentDisposals++;
                        return ValueTask.CompletedTask;
                    }
                ),
            CreateChild,
            new ActorRestartOptions(10, TimeSpan.FromMinutes(1))
        );
        try
        {
            for (var message = 1; message <= 10; message++)
            {
                var failed = child.Ref.AskAsync(message, Bound, Token).AsTask();
                await Assert.ThrowsAsync<ActorFaultException>(() => failed).WaitAsync(Bound, Token);
                Assert.Equal(
                    message + 1,
                    await child.Ref.AskAsync(-1, Bound, Token).AsTask().WaitAsync(Bound, Token)
                );
                Assert.Null(parent.ChildEscalation);
            }
            Task<int>? lastAsk = null;
            if (finalAsk)
                lastAsk = child.Ref.AskAsync(11, Bound, Token).AsTask();
            else
                Assert.Equal(ActorAdmission.Accepted, child.Ref.TryTell(11));

            await entered.Task.WaitAsync(Bound, Token);
            var timeout = TimeSpan.FromSeconds(1);
            Task<int>? abandoned = null;
            if (expireQueuedAsk)
                abandoned = child.Ref.AskAsync(12, timeout, Token).AsTask();
            else
                Assert.Equal(ActorAdmission.Accepted, child.Ref.TryTell(12));
            var active = parent.Ref.AskAsync(child.Ref, Bound, Token).AsTask();
            await childAskQueued.Task.WaitAsync(Bound, Token);
            var pending = parent.Ref.AskAsync(child.Ref, Bound, Token).AsTask();
            Assert.Equal(ActorAdmission.Accepted, parent.Ref.TryTell(child.Ref));
            Assert.Equal(ActorAdmission.Full, parent.Ref.TryTell(child.Ref));
            if (abandoned is not null)
            {
                clock.Advance(timeout);
                await Assert.ThrowsAsync<TimeoutException>(() => abandoned).WaitAsync(Bound, Token);
                Assert.Null(parent.ChildEscalation);
                Assert.Equal(ActorAdmission.Full, child.Ref.TryTell(14));
                Assert.Equal(0, system.Snapshot.Discarded);
            }
            throwFault.SetResult();

            await disposingChild.Task.WaitAsync(Bound, Token);
            Assert.Equal(42, await active.WaitAsync(Bound, Token));
            await Assert
                .ThrowsAsync<ActorTerminatedException>(() => pending)
                .WaitAsync(Bound, Token);
            var escalation = Assert.IsType<ActorFaultException>(parent.ChildEscalation);
            Assert.Same(cause, escalation.InnerException);
            if (lastAsk is not null)
                Assert.Same(
                    escalation,
                    await Assert
                        .ThrowsAsync<ActorFaultException>(() => lastAsk)
                        .WaitAsync(Bound, Token)
                );
            Assert.Equal(ActorAdmission.Stopped, parent.Ref.TryTell(child.Ref));
            Assert.Equal(ActorAdmission.Stopped, child.Ref.TryTell(14));
            var stop = parent.StopAsync(Token);
            Assert.False(stop.IsCompleted);
            Assert.Equal(0, parentDisposals);
            Assert.Equal(2, system.Snapshot.Actors);
            releaseDisposal.SetResult();
            Assert.Same(
                escalation,
                await Assert.ThrowsAsync<ActorFaultException>(() => stop).WaitAsync(Bound, Token)
            );
            Assert.Same(
                escalation,
                await Assert.ThrowsAsync<ActorFaultException>(() => child.Completion)
            );
            if (abandoned is not null)
                await Assert.ThrowsAsync<TimeoutException>(() => abandoned);
            Assert.Equal(expireQueuedAsk ? 1 : 0, system.Snapshot.Timeouts);
            Assert.Equal(Enumerable.Range(1, 11), failedMessages);
            Assert.Equal(11, generations);
            Assert.Equal(11, system.Snapshot.Faults);
            Assert.Equal(4, system.Snapshot.Discarded);
            Assert.Equal(1, parentTurns);
            Assert.Equal(1, parentDisposals);
            Assert.Equal(0, system.Snapshot.Actors);
        }
        finally
        {
            throwFault.TrySetResult();
            releaseDisposal.TrySetResult();
        }
    }

    [Theory]
    [InlineData(-1, false)]
    [InlineData(0, true)]
    public async Task OldestChildRestartGrantExpiresAtTheWindowBoundary(
        int ticksFromBoundary,
        bool restartExpected
    )
    {
        var clock = new TestClock();
        var window = TimeSpan.FromMinutes(1);
        var oneSecond = TimeSpan.FromSeconds(1);
        await using var system = new ActorSystem(2, 1, Bound, clock);
        var generations = 0;
        var (parent, child) = await system.SpawnOwnedPairAsync<int, int, bool, int>(
            () => new Worker<int>(ValueTask.FromResult),
            () =>
            {
                var generation = ++generations;
                return new Worker<bool>(fail =>
                    fail ? throw new FormatException() : ValueTask.FromResult(generation)
                );
            },
            new(10, window)
        );

        Task<ActorFaultException> FailChild() =>
            Assert
                .ThrowsAsync<ActorFaultException>(() =>
                    child.Ref.AskAsync(true, Bound, Token).AsTask()
                )
                .WaitAsync(Bound, Token);

        Task<int> ReadGeneration() =>
            child.Ref.AskAsync(false, Bound, Token).AsTask().WaitAsync(Bound, Token);

        await FailChild();
        Assert.Equal(2, await ReadGeneration());
        clock.Advance(oneSecond);
        for (var generation = 3; generation <= 11; generation++)
        {
            await FailChild();
            Assert.Equal(generation, await ReadGeneration());
        }

        clock.Advance(window - oneSecond + TimeSpan.FromTicks(ticksFromBoundary));
        var fault = await FailChild();
        if (restartExpected)
        {
            Assert.Equal(12, await ReadGeneration());
            Assert.Null(parent.ChildEscalation);
            Assert.Equal(
                42,
                await parent.Ref.AskAsync(42, Bound, Token).AsTask().WaitAsync(Bound, Token)
            );

            // Only the grant at zero expired. Another fault at this instant exhausts the budget.
            fault = await FailChild();
        }

        Assert.Same(fault, parent.ChildEscalation);
        Assert.Equal(ActorAdmission.Stopped, child.Ref.TryTell(false));
        Assert.Equal(ActorAdmission.Stopped, parent.Ref.TryTell(42));
        Assert.Same(
            fault,
            await Assert
                .ThrowsAsync<ActorFaultException>(() => parent.Completion)
                .WaitAsync(Bound, Token)
        );
        Assert.Equal(restartExpected ? 12 : 11, generations);
    }

    [Fact]
    public async Task ParentStopBeforeChildFaultJoinsWithoutEscalating()
    {
        await using var system = new ActorSystem(2, 1, Bound);
        var entered = Signal();
        var release = Signal();
        var (parent, child) = await system.SpawnOwnedPairAsync<int, int, int, int>(
            () => new Worker<int>(ValueTask.FromResult),
            () =>
                new Worker<int>(async _ =>
                {
                    entered.SetResult();
                    await release.Task.WaitAsync(Bound, Token);
                    throw new FormatException();
                }),
            new(1, Bound)
        );
        Assert.Equal(ActorAdmission.Accepted, child.Ref.TryTell(1));
        await entered.Task.WaitAsync(Bound, Token);
        var stop = parent.StopAsync(Token);
        try
        {
            Assert.Equal(ActorAdmission.Stopped, child.Ref.TryTell(2));
            Assert.False(stop.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
        }
        var fault = await Assert
            .ThrowsAsync<ActorFaultException>(() => stop)
            .WaitAsync(Bound, Token);
        Assert.Same(fault, await Assert.ThrowsAsync<ActorFaultException>(() => child.Completion));
        Assert.Null(parent.ChildEscalation);
        Assert.Equal(0, system.Snapshot.Actors);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CancellingAParentStopWaiterLeavesCleanupOwnedThroughGraceExpiry(
        bool stopFirst
    )
    {
        var clock = new TestClock();
        var grace = TimeSpan.FromSeconds(1);
        var parentProbe = new ActorTestProbe<int, int>(1, Bound, value => value);
        var finalTurn = Signal();
        var releaseFault = Signal();
        var cleaning = Signal();
        var releaseCleanup = Signal();
        var cause = new FormatException("Eleventh child fault.");
        var generation = 0;
        var disposedChildren = new List<int>();
        var parentDisposals = 0;
        ActorFaultException? shutdownFault = null;
        try
        {
            await using var system = new ActorSystem(2, 1, grace, clock);
            var (parent, child) = await system.SpawnOwnedPairAsync<int, int, int, int>(
                () =>
                    new Worker<int>(
                        parentProbe.ReceiveAsync,
                        () =>
                        {
                            Assert.Equal(11, disposedChildren.Count);
                            parentDisposals++;
                            return ValueTask.CompletedTask;
                        }
                    ),
                () =>
                {
                    var current = ++generation;
                    return new Worker<int>(
                        async message =>
                        {
                            if (message == 11)
                            {
                                finalTurn.SetResult();
                                await releaseFault.Task.WaitAsync(Bound, Token);
                                throw cause;
                            }
                            throw new FormatException();
                        },
                        async () =>
                        {
                            if (current == 11)
                            {
                                cleaning.SetResult();
                                await releaseCleanup.Task.WaitAsync(Bound, Token);
                            }
                            disposedChildren.Add(current);
                        }
                    );
                },
                new(10, TimeSpan.FromMinutes(1))
            );
            try
            {
                for (var message = 1; message <= 10; message++)
                {
                    var failed = child.Ref.AskAsync(message, Bound, Token).AsTask();
                    await Assert
                        .ThrowsAsync<ActorFaultException>(() => failed)
                        .WaitAsync(Bound, Token);
                }

                var parentTurn = parent.Ref.AskAsync(1, Bound, Token).AsTask();
                await parentProbe.WaitForFirstEntryAsync(Token);
                var last = child.Ref.AskAsync(11, Bound, Token).AsTask();
                await finalTurn.Task.WaitAsync(Bound, Token);
                using var caller = CancellationTokenSource.CreateLinkedTokenSource(Token);
                var cancelledWait = stopFirst ? parent.StopAsync(caller.Token) : null;
                releaseFault.SetResult();
                var fault = await Assert
                    .ThrowsAsync<ActorFaultException>(() => last)
                    .WaitAsync(Bound, Token);
                await cleaning.Task.WaitAsync(Bound, Token);
                Assert.Same(cause, fault.InnerException);
                Assert.Same(stopFirst ? null : fault, parent.ChildEscalation);

                cancelledWait ??= parent.StopAsync(caller.Token);
                var remainingWait = parent.StopAsync(Token);
                Assert.False(cancelledWait.IsCompleted);
                await caller.CancelAsync();
                var cancellation = await Assert
                    .ThrowsAnyAsync<OperationCanceledException>(() => cancelledWait)
                    .WaitAsync(Bound, Token);
                Assert.Equal(caller.Token, cancellation.CancellationToken);

                var shutdown = system.StopAsync(Token);
                Assert.False(parentTurn.IsCompleted);
                clock.Advance(grace);
                // The active parent turn observes the system's abort at grace expiry.
                await Assert
                    .ThrowsAnyAsync<OperationCanceledException>(() => parentTurn)
                    .WaitAsync(Bound, Token);
                Assert.False(remainingWait.IsCompleted);
                Assert.False(parent.Completion.IsCompleted);
                Assert.False(shutdown.IsCompleted);
                Assert.Equal(0, parentDisposals);
                Assert.Equal(2, system.Snapshot.Actors);

                releaseCleanup.SetResult();
                Assert.Same(
                    fault,
                    await Assert
                        .ThrowsAsync<ActorFaultException>(() => remainingWait)
                        .WaitAsync(Bound, Token)
                );
                Assert.Same(
                    fault,
                    await Assert
                        .ThrowsAsync<ActorFaultException>(() => shutdown)
                        .WaitAsync(Bound, Token)
                );
                Assert.Equal(Enumerable.Range(1, 11), disposedChildren);
                Assert.Equal(1, parentDisposals);
                Assert.Equal(0, system.Snapshot.Actors);
                shutdownFault = fault;
            }
            finally
            {
                releaseFault.TrySetResult();
                releaseCleanup.TrySetResult();
                parentProbe.Release();
            }
        }
        catch (ActorFaultException error) when (ReferenceEquals(error, shutdownFault))
        {
            // Disposal joins the same faulted shutdown.
        }
    }

    [Fact]
    public async Task SystemShutdownJoinsChildThroughParentAndPreservesBothCausesOnce()
    {
        AggregateException? shutdownFailure = null;
        try
        {
            await using var system = new ActorSystem(2, 1, TimeSpan.Zero);
            var cleaning = Signal();
            var release = Signal();
            var cleanupFailure = new InvalidOperationException("Child disposal failed.");
            var generation = 0;
            var (parent, child) = await system.SpawnOwnedPairAsync<int, int, int, int>(
                () => new Worker<int>(ValueTask.FromResult),
                () =>
                {
                    var current = ++generation;
                    return new Worker<int>(
                        _ => throw new FormatException(),
                        async () =>
                        {
                            if (current == 1)
                                return;
                            cleaning.SetResult();
                            await release.Task.WaitAsync(Bound, Token);
                            throw cleanupFailure;
                        }
                    );
                },
                new(1, Bound)
            );
            var first = child.Ref.AskAsync(1, Bound, Token).AsTask();
            await Assert.ThrowsAsync<ActorFaultException>(() => first).WaitAsync(Bound, Token);
            var last = child.Ref.AskAsync(2, Bound, Token).AsTask();
            var fault = await Assert
                .ThrowsAsync<ActorFaultException>(() => last)
                .WaitAsync(Bound, Token);
            Task stop;
            try
            {
                await cleaning.Task.WaitAsync(Bound, Token);
                stop = system.StopAsync(Token);
                Assert.False(stop.IsCompleted);
                Assert.Same(fault, parent.ChildEscalation);
            }
            finally
            {
                release.TrySetResult();
            }
            var errors = await Assert
                .ThrowsAsync<AggregateException>(() => stop)
                .WaitAsync(Bound, Token);
            Assert.Same(errors, Assert.Single(stop.Exception!.InnerExceptions));
            Assert.Collection(
                errors.InnerExceptions,
                e => Assert.Same(fault, e),
                e => Assert.Same(cleanupFailure, e)
            );
            Assert.Equal(0, system.Snapshot.Actors);
            shutdownFailure = errors;
        }
        catch (AggregateException error) when (ReferenceEquals(error, shutdownFailure))
        {
            // Disposal joins the same completed shutdown.
        }
    }

    [Theory]
    [InlineData(1, false)]
    [InlineData(2, false)]
    [InlineData(2, true)]
    public async Task FailedPairSpawnReleasesReservations(int capacity, bool failChild)
    {
        await using var system = new ActorSystem(capacity, 1, Bound);
        var factories = 0;
        var disposals = 0;
        var spawn = system
            .SpawnOwnedPairAsync<int, int, int, int>(
                () =>
                {
                    factories++;
                    if (!failChild)
                        throw new FormatException();
                    return new Worker<int>(
                        ValueTask.FromResult,
                        () =>
                        {
                            disposals++;
                            return ValueTask.CompletedTask;
                        }
                    );
                },
                () =>
                {
                    factories++;
                    throw new FormatException();
                },
                new(1, Bound)
            )
            .AsTask();
        if (capacity < 2)
            await Assert
                .ThrowsAsync<InvalidOperationException>(() => spawn)
                .WaitAsync(Bound, Token);
        else
            await Assert.ThrowsAsync<FormatException>(() => spawn).WaitAsync(Bound, Token);
        Assert.Equal(
            capacity < 2 ? 0
                : failChild ? 2
                : 1,
            factories
        );
        Assert.Equal(failChild ? 1 : 0, disposals);
        Assert.Equal(0, system.Snapshot.Actors);
    }
}
