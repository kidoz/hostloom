using System.Diagnostics.Metrics;
using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

[Collection(nameof(ActorDiagnosticsTests))]
public sealed class ActorRestartDiagnosticsTests
{
    private static readonly TimeSpan Bound = ActorTestKit.WaitBound;
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private sealed class Counters : IDisposable
    {
        private readonly MeterListener _listener = new();
        private readonly Dictionary<string, long> _values = new(StringComparer.Ordinal);

        internal Counters()
        {
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (
                    instrument.Meter.Name == "HostLoom.Actors"
                    && instrument is ObservableCounter<long>
                )
                    listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>(
                (instrument, value, tags, _) =>
                {
                    Assert.Null(instrument.Unit);
                    Assert.Empty(instrument.Meter.Tags ?? []);
                    Assert.Empty(instrument.Tags ?? []);
                    Assert.Equal(0, tags.Length);
                    _values.Add(instrument.Name, value);
                }
            );
            _listener.Start();
        }

        internal void Check(
            long faults,
            long attempts,
            long successes = 0,
            long failures = 0,
            long stops = 0,
            long exhausted = 0
        )
        {
            _values.Clear();
            _listener.RecordObservableInstruments();
            Assert.Equal(faults, _values["hostloom.actors.faults"]);
            Assert.Equal(attempts, _values["hostloom.actors.restart_attempts"]);
            Assert.Equal(successes, _values["hostloom.actors.restart_successes"]);
            Assert.Equal(failures, _values["hostloom.actors.restart_failures"]);
            Assert.Equal(stops, _values["hostloom.actors.restart_stops"]);
            Assert.Equal(exhausted, _values["hostloom.actors.restart_budget_exhausted"]);
        }

        public void Dispose() => _listener.Dispose();
    }

    private sealed class Worker(
        bool failCleanup = false,
        Func<CancellationToken, ValueTask>? initialize = null
    ) : IActor<int, int>, IActorLifecycle, IDisposable
    {
        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping) =>
            message < 0 ? throw new FormatException() : new(message);

        public ValueTask PostRestartAsync(ActorFaultException reason, CancellationToken stopping) =>
            initialize?.Invoke(stopping) ?? ValueTask.CompletedTask;

        public void Dispose()
        {
            if (failCleanup)
                throw new InvalidOperationException();
        }
    }

    private static Task<int> Ask(ActorHandle<int, int> owner, int message) =>
        owner.Ref.AskAsync(message, Bound, Token).AsTask().WaitAsync(Bound, Token);

    [Fact]
    public async Task BudgetRefusalAndUnsupervisedFaultDoNotStartAttempts()
    {
        using var counters = new Counters();
        await using var kit = new ActorTestKit(1, 1, Bound);
        var plain = kit.System.Spawn<int, int>(() => new Worker());
        Assert.Equal(ActorAdmission.Accepted, plain.Ref.TryTell(-1));
        Assert.IsType<ActorFaultException>(await plain.ExpectFaultedAsync(Token));
        counters.Check(faults: 1, attempts: 0);

        var owner = kit.System.SpawnWithRestart<int, int>(1, Bound, () => new Worker());
        await Assert.ThrowsAsync<ActorFaultException>(() => Ask(owner, -1));
        Assert.Equal(1, await Ask(owner, 1));
        counters.Check(faults: 2, attempts: 1, successes: 1);
        Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(-1));
        Assert.IsType<ActorFaultException>(await owner.ExpectFaultedAsync(Token));
        counters.Check(faults: 3, attempts: 1, successes: 1, exhausted: 1);
    }

    [Theory]
    [InlineData("cleanup")]
    [InlineData("factory")]
    [InlineData("initialization")]
    public async Task FailedRecoveryCountsOnceAndPreservesTheTurnFault(string stage)
    {
        using var counters = new Counters();
        await using var kit = new ActorTestKit(1, 1, Bound);
        var created = 0;
        var owner = kit.System.SpawnWithRestart<int, int>(
            1,
            Bound,
            () =>
            {
                if (++created == 1)
                    return new Worker(failCleanup: stage == "cleanup");
                if (stage == "factory")
                    throw new InvalidOperationException();
                return new Worker(initialize: _ => throw new InvalidOperationException());
            }
        );
        Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(-1));
        var error = Assert.IsType<AggregateException>(await owner.ExpectFaultedAsync(Token));
        Assert.Collection(
            error.InnerExceptions,
            first => Assert.IsType<ActorFaultException>(first),
            second => Assert.IsType<InvalidOperationException>(second)
        );
        counters.Check(faults: 1, attempts: 1, failures: 1);
    }

    [Fact]
    public async Task StopDuringBackoffSettlesThePendingAttemptWithoutAnotherFault()
    {
        using var counters = new Counters();
        await using var kit = new ActorTestKit(1, 1, Bound);
        var delay = TimeSpan.FromMinutes(1);
        var due = kit.Clock.GetUtcNow() + delay;
        var owner = kit.System.SpawnWithRestart<int, int>(1, Bound, () => new Worker(), delay);
        Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(-1));
        await TestWait.WaitUntilAsync(() => kit.Clock.PendingTimersDueAt(due) == 1);
        counters.Check(faults: 1, attempts: 1);
        await Assert
            .ThrowsAsync<ActorFaultException>(() => owner.StopAsync(Token))
            .WaitAsync(Bound, Token);
        kit.AdvanceTime(delay);
        counters.Check(faults: 1, attempts: 1, stops: 1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task OnlyAbortInterruptsAnInitializingReplacement(bool abort)
    {
        using var counters = new Counters();
        await using var kit = new ActorTestKit(1, 1, Bound);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async ValueTask Initialize(CancellationToken stopping)
        {
            entered.SetResult();
            await release.Task.WaitAsync(Bound, stopping);
        }
        var owner = kit.System.SpawnWithRestart<int, int>(
            1,
            Bound,
            () => new Worker(initialize: Initialize)
        );
        try
        {
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(-1));
            await entered.Task.WaitAsync(Bound, Token);
            counters.Check(faults: 1, attempts: 1);
            var stop = owner.StopAsync(Token);
            if (abort)
            {
                // Apply the system's grace-expiry action while its meter is still live.
                owner.Cell.Abort();
                await Assert.ThrowsAsync<ActorFaultException>(() => stop).WaitAsync(Bound, Token);
                counters.Check(faults: 1, attempts: 1, stops: 1);
            }
            else
            {
                release.SetResult();
                await stop.WaitAsync(Bound, Token);
                counters.Check(faults: 1, attempts: 1, successes: 1);
            }
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task OverlappingFaultsCountEachSelectedSiblingOnceIncludingTheIdleOne()
    {
        using var counters = new Counters();
        await using var kit = new ActorTestKit(4, 1, Bound);
        var parent = kit.System.Spawn<int, int>(() => new Worker());
        parent.SuperviseChildren(ActorSupervisionScope.AllForOne, new(1, Bound));
        var held = new ActorTestProbe<int, int>(1, Bound, _ => throw new FormatException());
        var created = 0;
        ValueTask<IActor<int, int>> Create() => new(new Worker());
        var source = await kit.System.SpawnChildAsync(parent, "catalog", Create);
        var busy = await kit.System.SpawnChildAsync<int, int, int, int>(
            parent,
            "inventory",
            () => new(++created == 1 ? held : new Worker())
        );
        var idle = await kit.System.SpawnChildAsync(parent, "orders", Create);
        try
        {
            Assert.Equal(ActorAdmission.Accepted, busy.Ref.TryTell(-1));
            await held.WaitForFirstEntryAsync(Token);
            await Assert.ThrowsAsync<ActorFaultException>(() => Ask(source, -1));
        }
        finally
        {
            held.Release();
        }
        Assert.Equal(1, await Ask(source, 1));
        Assert.Equal(2, await Ask(busy, 2));
        Assert.Equal(3, await Ask(idle, 3));
        counters.Check(faults: 2, attempts: 3, successes: 3);
    }
}
