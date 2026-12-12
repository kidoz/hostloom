using System.Collections.Concurrent;
using HostLoom.Actors;
using HostLoom.Actors.DependencyInjection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace HostLoom.Tests;

public sealed class ActorLifecycleTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class Probe
    {
        internal int Created;
        internal ConcurrentQueue<string> Events { get; } = new();
        internal Func<CancellationToken, ValueTask>? Start { get; init; }
        internal Func<ActorFaultException, ValueTask>? Retire { get; init; }
        internal Func<ActorFaultException, CancellationToken, ValueTask>? Replace { get; init; }
        internal Func<ValueTask>? Stop { get; init; }
        internal Func<ValueTask>? Dispose { get; init; }

        internal Worker Create() => new Worker(this);

        internal ValueTask<IActor<int, int>> CreateAsync() =>
            ValueTask.FromResult<IActor<int, int>>(Create());
    }

    private sealed class Worker(Probe probe) : IActor<int, int>, IActorLifecycle, IAsyncDisposable
    {
        private readonly int _id = Interlocked.Increment(ref probe.Created);

        public ValueTask PreStartAsync(CancellationToken stopping)
        {
            probe.Events.Enqueue($"start {_id}");
            return probe.Start?.Invoke(stopping) ?? ValueTask.CompletedTask;
        }

        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
        {
            probe.Events.Enqueue($"turn {_id}");
            return message < 0 ? throw new FormatException() : ValueTask.FromResult(_id);
        }

        public ValueTask PreRestartAsync(ActorFaultException reason)
        {
            probe.Events.Enqueue($"retire {_id}");
            return probe.Retire?.Invoke(reason) ?? ValueTask.CompletedTask;
        }

        public ValueTask PostRestartAsync(ActorFaultException reason, CancellationToken stopping)
        {
            probe.Events.Enqueue($"replace {_id}");
            return probe.Replace?.Invoke(reason, stopping) ?? ValueTask.CompletedTask;
        }

        public ValueTask PostStopAsync()
        {
            probe.Events.Enqueue($"stop {_id}");
            return probe.Stop?.Invoke() ?? ValueTask.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            probe.Events.Enqueue($"dispose {_id}");
            return probe.Dispose?.Invoke() ?? ValueTask.CompletedTask;
        }
    }

    private static Task<int> Ask(ActorHandle<int, int> owner, int message = 0) =>
        owner.Ref.AskAsync(message, Bound, Token).AsTask().WaitAsync(Bound, Token);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StopDuringStartupDrainsAfterInitializationOrAbortsBeforeFirstTurn(bool abort)
    {
        var entered = Signal();
        var release = Signal();
        var probe = new Probe
        {
            Start = async stopping =>
            {
                entered.SetResult();
                await release.Task.WaitAsync(Bound, stopping);
            },
        };
        await using var system = new ActorSystem(1, 1, TimeSpan.Zero);
        var owner = system.Spawn(probe.Create);
        try
        {
            await entered.Task.WaitAsync(Bound, Token);
            var queued = Ask(owner);
            Assert.Equal(ActorAdmission.Full, owner.Ref.TryTell(1));
            Assert.Equal(0, system.Snapshot.Executing);
            var stop = abort ? system.StopAsync(Token) : owner.StopAsync(Token);
            Assert.Equal(ActorAdmission.Stopped, owner.Ref.TryTell(1));
            if (abort)
                await Assert.ThrowsAsync<ActorTerminatedException>(() => queued);
            else
            {
                Assert.False(stop.IsCompleted);
                Assert.False(queued.IsCompleted);
                release.SetResult();
                Assert.Equal(1, await queued);
            }
            await stop.WaitAsync(Bound, Token);
            Assert.Equal(abort ? 1 : 0, system.Snapshot.Discarded);
            Assert.Equal(0, system.Snapshot.Faults);
            Assert.Equal<string>(
                abort
                    ? ["start 1", "stop 1", "dispose 1"]
                    : ["start 1", "turn 1", "stop 1", "dispose 1"],
                probe.Events
            );
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task FailedInitializationPreservesStopAndDisposalErrorsForDeathWatch()
    {
        var release = Signal();
        var disposing = Signal();
        var finish = Signal();
        var probe = new Probe
        {
            Start = async stopping =>
            {
                await release.Task.WaitAsync(Bound, stopping);
                throw new FormatException();
            },
            Stop = () => throw new InvalidOperationException(),
            Dispose = async () =>
            {
                disposing.SetResult();
                await finish.Task.WaitAsync(Bound, Token);
                throw new IOException();
            },
        };
        await using var system = new ActorSystem(2, 1, Bound);
        var owner = system.SpawnWithRestart(2, Bound, probe.Create);
        var notices = new ActorTestProbe<Terminated<int, int>, int>(1, Bound, _ => 0);
        notices.Release();
        var watcher = system.Spawn<Terminated<int, int>, int>(() => notices);
        try
        {
            Assert.Equal(WatchResult.Accepted, watcher.Watch(owner, n => n));
            var queued = Ask(owner);
            release.SetResult();
            await disposing.Task.WaitAsync(Bound, Token);
            await Assert.ThrowsAsync<ActorTerminatedException>(() => queued);
            Assert.Empty(notices.Entries);
            Assert.False(owner.Completion.IsCompleted);
            Assert.Equal(2, system.Snapshot.Actors);
            finish.SetResult();
            var failure = await Assert
                .ThrowsAsync<AggregateException>(() => owner.Completion)
                .WaitAsync(Bound, Token);
            var errors = failure.Flatten().InnerExceptions;
            Assert.Equal(3, errors.Count);
            Assert.Contains(errors, e => e is FormatException);
            Assert.Contains(errors, e => e is InvalidOperationException);
            Assert.Contains(errors, e => e is IOException);
            await notices.WaitForFirstEntryAsync(Token);
            Assert.Same(failure, Assert.Single(notices.Entries).Failure);
            Assert.Equal(0, system.Snapshot.Faults);
            Assert.Equal(["start 1", "stop 1", "dispose 1"], probe.Events);
        }
        finally
        {
            release.TrySetResult();
            finish.TrySetResult();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RestartHookFailureStopsWithoutRetryAndRetainsTurnFault(bool before)
    {
        var entered = Signal();
        var release = Signal();
        ActorFaultException? seen = null;
        async ValueTask FailAsync(ActorFaultException reason)
        {
            seen = reason;
            entered.SetResult();
            await release.Task.WaitAsync(Bound, Token);
            throw new InvalidOperationException();
        }
        var probe = new Probe
        {
            Retire = before ? FailAsync : null,
            Replace = before ? null : (reason, _) => FailAsync(reason),
        };
        await using var system = new ActorSystem(1, 1, Bound);
        var owner = system.SpawnWithRestart(3, Bound, probe.Create);
        try
        {
            var fault = await Assert.ThrowsAsync<ActorFaultException>(() => Ask(owner, -1));
            await entered.Task.WaitAsync(Bound, Token);
            Assert.Same(fault, seen);
            var queued = Ask(owner);
            release.SetResult();
            await Assert.ThrowsAsync<ActorTerminatedException>(() => queued);
            var error = await Assert
                .ThrowsAsync<AggregateException>(() => owner.Completion)
                .WaitAsync(Bound, Token);
            Assert.Collection(
                error.InnerExceptions,
                e => Assert.Same(fault, e),
                e => Assert.IsType<InvalidOperationException>(e)
            );
            Assert.Equal(1, system.Snapshot.Faults);
            Assert.Equal<string>(
                before
                    ? ["start 1", "turn 1", "retire 1", "stop 1", "dispose 1"]
                    :
                    [
                        "start 1",
                        "turn 1",
                        "retire 1",
                        "dispose 1",
                        "replace 2",
                        "stop 2",
                        "dispose 2",
                    ],
                probe.Events
            );
        }
        finally
        {
            release.TrySetResult();
        }
    }

    private sealed class InitializingWorker : IActor<int, int>, IActorLifecycle
    {
        private bool _ready;

        public ValueTask PreStartAsync(CancellationToken stopping)
        {
            _ready = true;
            return ValueTask.CompletedTask;
        }

        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping) =>
            message < 0 ? throw new FormatException() : ValueTask.FromResult(_ready ? 1 : 0);
    }

    [Fact]
    public async Task DefaultPostRestartInitializesTheReplacement()
    {
        await using var system = new ActorSystem(1, 1, Bound);
        var actor = system.SpawnWithRestart<int, int>(1, Bound, () => new InitializingWorker());
        await Assert.ThrowsAsync<ActorFaultException>(() => Ask(actor, -1));
        Assert.Equal(1, await Ask(actor));
    }

    [Fact]
    public async Task SiblingsShareTheCauseAndWaitForReplacementInitialization()
    {
        var release = Signal();
        var entered = Signal();
        var ready = Signal();
        ActorFaultException? retiring = null;
        ActorFaultException? replacing = null;
        var source = new Probe
        {
            Replace = (_, _) =>
            {
                ready.SetResult();
                return ValueTask.CompletedTask;
            },
        };
        var sibling = new Probe
        {
            Retire = reason =>
            {
                retiring = reason;
                return ValueTask.CompletedTask;
            },
            Replace = async (reason, stopping) =>
            {
                replacing = reason;
                entered.SetResult();
                await release.Task.WaitAsync(Bound, stopping);
            },
        };
        await using var system = new ActorSystem(3, 1, Bound);
        var parent = system.Spawn(new Probe().Create);
        parent.SuperviseChildren(ActorSupervisionScope.AllForOne, new(1, Bound));
        var a = await system.SpawnChildAsync(parent, "a", source.CreateAsync);
        var b = await system.SpawnChildAsync(parent, "b", sibling.CreateAsync);
        try
        {
            var fault = await Assert.ThrowsAsync<ActorFaultException>(() => Ask(a, -1));
            await Task.WhenAll(entered.Task, ready.Task).WaitAsync(Bound, Token);
            Assert.Same(fault, retiring);
            Assert.Same(fault, replacing);
            var first = Ask(a);
            var second = Ask(b);
            Assert.False(first.IsCompleted);
            Assert.False(second.IsCompleted);
            release.SetResult();
            Assert.Equal(2, await first);
            Assert.Equal(2, await second);
            await parent.StopAsync(Token).WaitAsync(Bound, Token);
            Assert.Equal(
                ["start 1", "retire 1", "dispose 1", "replace 2", "turn 2", "stop 2", "dispose 2"],
                sibling.Events
            );
            Assert.Equal(1, system.Snapshot.Faults);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task ParentStopHookJoinsChildHookAndDisposalEvenOnFailure()
    {
        var entered = Signal();
        var release = Signal();
        var child = new Probe
        {
            Stop = async () =>
            {
                entered.SetResult();
                await release.Task.WaitAsync(Bound, Token);
                throw new FormatException();
            },
        };
        var owner = new Probe
        {
            Stop = () =>
            {
                Assert.Equal(["start 1", "stop 1", "dispose 1"], child.Events);
                return ValueTask.CompletedTask;
            },
        };
        await using var system = new ActorSystem(2, 1, Bound);
        var parent = system.Spawn(owner.Create);
        var handle = await system.SpawnChildAsync(parent, "child", child.CreateAsync);
        try
        {
            var stop = parent.StopAsync(Token);
            await entered.Task.WaitAsync(Bound, Token);
            Assert.False(stop.IsCompleted);
            Assert.DoesNotContain("stop 1", owner.Events);
            release.SetResult();
            var failure = await Assert
                .ThrowsAsync<FormatException>(() => stop)
                .WaitAsync(Bound, Token);
            Assert.Same(
                failure,
                await Assert.ThrowsAsync<FormatException>(() => handle.Completion)
            );
            Assert.Equal(["start 1", "stop 1", "dispose 1"], owner.Events);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task HostWaitsForStartupAndOwnsEachScopeThroughItsLastHook(bool fail)
    {
        var entered = Signal();
        var release = Signal();
        var probe = new Probe
        {
            Start = async stopping =>
            {
                entered.SetResult();
                await release.Task.WaitAsync(Bound, stopping);
                if (fail)
                    throw new FormatException();
            },
        };
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddLocalActorSystem(1, 1, Bound);
        services.AddLocalActor<int, int, Worker>(new ActorRestartOptions(1, Bound));
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        var hosted = provider.GetRequiredService<IHostedService>();
        var reference = provider.GetRequiredService<IActorRef<int, int>>();
        var system = provider.GetRequiredService<ActorSystem>();
        var startup = hosted.StartAsync(Token);
        try
        {
            await entered.Task.WaitAsync(Bound, Token);
            Assert.False(startup.IsCompleted);
            Assert.Throws<InvalidOperationException>(() => reference.TryTell(0));
            release.SetResult();
            if (fail)
            {
                await Assert.ThrowsAsync<FormatException>(() => startup).WaitAsync(Bound, Token);
                Assert.Throws<InvalidOperationException>(() => reference.TryTell(0));
                Assert.Equal(["start 1", "stop 1", "dispose 1"], probe.Events);
            }
            else
            {
                await startup.WaitAsync(Bound, Token);
                await Assert.ThrowsAsync<ActorFaultException>(() =>
                    reference.AskAsync(-1, Bound, Token).AsTask()
                );
                Assert.Equal(2, await reference.AskAsync(1, Bound, Token));
                await hosted.StopAsync(Token).WaitAsync(Bound, Token);
                Assert.Equal(
                    [
                        "start 1",
                        "turn 1",
                        "retire 1",
                        "dispose 1",
                        "replace 2",
                        "turn 2",
                        "stop 2",
                        "dispose 2",
                    ],
                    probe.Events
                );
            }
            Assert.Equal(0, system.Snapshot.Actors);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task ShutdownBeforePublicationOnlyDisposesTheConstructedInstance()
    {
        await using var system = new ActorSystem(1, 1, TimeSpan.Zero);
        var probe = new Probe();
        var release = Signal();
        var spawning = system
            .SpawnAsync<int, int>(async () =>
            {
                await release.Task.WaitAsync(Bound, Token);
                return await probe.CreateAsync();
            })
            .AsTask();
        var shutdown = system.StopAsync(Token);
        release.SetResult();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => spawning).WaitAsync(Bound, Token);
        await shutdown.WaitAsync(Bound, Token);
        Assert.Equal(["dispose 1"], probe.Events);
    }

    [Fact]
    public async Task StopDuringRetirementVetoesReplacementAndNeverReentersDisposedHandler()
    {
        var entered = Signal();
        var release = Signal();
        var probe = new Probe
        {
            Retire = async _ =>
            {
                entered.SetResult();
                await release.Task.WaitAsync(Bound, Token);
            },
        };
        await using var system = new ActorSystem(1, 1, Bound);
        var owner = system.SpawnWithRestart(1, Bound, probe.Create);
        try
        {
            var fault = await Assert.ThrowsAsync<ActorFaultException>(() => Ask(owner, -1));
            await entered.Task.WaitAsync(Bound, Token);
            var queued = Ask(owner);
            var stop = owner.StopAsync(Token);
            Assert.False(stop.IsCompleted);
            release.SetResult();
            await Assert.ThrowsAsync<ActorTerminatedException>(() => queued);
            Assert.Same(
                fault,
                await Assert.ThrowsAsync<ActorFaultException>(() => stop).WaitAsync(Bound, Token)
            );
            Assert.Equal(["start 1", "turn 1", "retire 1", "dispose 1"], probe.Events);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task CancellingHostStartupJoinsInitializationAndScopeCleanup()
    {
        var entered = Signal();
        var release = Signal();
        var probe = new Probe
        {
            Start = async stopping =>
            {
                entered.SetResult();
                await release.Task.WaitAsync(Bound, stopping);
            },
        };
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddLocalActorSystem(1, 1, TimeSpan.Zero);
        services.AddLocalActor<int, int, Worker>();
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Token);
        var startup = provider.GetRequiredService<IHostedService>().StartAsync(cancel.Token);
        await entered.Task.WaitAsync(Bound, Token);
        await cancel.CancelAsync();
        await Assert
            .ThrowsAnyAsync<OperationCanceledException>(() => startup)
            .WaitAsync(Bound, Token);
        Assert.Equal(["start 1", "stop 1", "dispose 1"], probe.Events);
        Assert.Equal(0, provider.GetRequiredService<ActorSystem>().Snapshot.Actors);
        Assert.Throws<InvalidOperationException>(() =>
            provider.GetRequiredService<IActorRef<int, int>>().TryTell(0)
        );
    }
}
