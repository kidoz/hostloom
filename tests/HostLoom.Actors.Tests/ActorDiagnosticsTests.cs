using System.Diagnostics.Metrics;
using System.Globalization;
using HostLoom.Actors;
using HostLoom.Examples.Actors;
using Xunit;

namespace HostLoom.Tests;

// MeterListener sees actor systems across the process. Collect only while this test runs.
[Collection(nameof(ActorDiagnosticsTests))]
[CollectionDefinition(nameof(ActorDiagnosticsTests), DisableParallelization = true)]
public sealed class ActorDiagnosticsTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ThrowingTimingListenerPreservesTurnAndQueuedAsk(bool fail, bool restart)
    {
        var token = TestContext.Current.CancellationToken;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, owner) =>
        {
            if (instrument.Meter.Name == "HostLoom.Actors" && instrument is Histogram<double>)
                owner.EnableMeasurementEvents(instrument);
        };
        var timings = new List<string>();
        listener.SetMeasurementEventCallback<double>(
            (instrument, _, _, _) =>
            {
                timings.Add(instrument.Name);
                throw new InvalidOperationException("Listener failed.");
            }
        );
        listener.Start();

        await using var system = new ActorSystem(1, 1, Bound);
        var cause = new FormatException();
        var first = new ActorTestProbe<int, int>(2, Bound, value => fail ? throw cause : value);
        var replacement = new ActorTestProbe<int, int>(1, Bound, value => value);
        replacement.Release();
        var creations = 0;
        var actor = restart
            ? system.SpawnWithRestart<int, int>(
                1,
                Bound,
                () => ++creations == 1 ? first : replacement
            )
            : system.Spawn<int, int>(() => first);
        var reply = actor.Ref.AskAsync(1, Bound, token).AsTask();
        Task<int> queued;
        try
        {
            await first.WaitForFirstEntryAsync(token);
            queued = actor.Ref.AskAsync(2, Bound, token).AsTask();
        }
        finally
        {
            first.Release();
        }

        ActorFaultException? fault = null;
        if (fail)
        {
            fault = await Assert
                .ThrowsAsync<ActorFaultException>(() => reply)
                .WaitAsync(Bound, token);
            Assert.Same(cause, fault.InnerException);
        }
        else
            Assert.Equal(1, await reply.WaitAsync(Bound, token));

        if (fail && !restart)
        {
            await Assert
                .ThrowsAsync<ActorTerminatedException>(() => queued)
                .WaitAsync(Bound, token);
            var terminal = await Assert
                .ThrowsAsync<ActorFaultException>(() => actor.Completion)
                .WaitAsync(Bound, token);
            Assert.Same(fault, terminal);
        }
        else
        {
            Assert.Equal(2, await queued.WaitAsync(Bound, token));
            await actor.StopAsync(token).WaitAsync(Bound, token);
        }
        Assert.Equal(fail ? 1 : 0, system.Snapshot.Faults);
        Assert.Equal(fail && !restart ? 1 : 0, system.Snapshot.Discarded);
        Assert.Equal(restart ? [2] : Array.Empty<int>(), replacement.Entries);
        var turns = fail && !restart ? 1 : 2;
        Assert.Equal(turns, timings.Count(name => name == "hostloom.actors.queue_delay"));
        Assert.Equal(turns, timings.Count(name => name == "hostloom.actors.turn_duration"));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ThrowingCompletionListenerCannotStrandShutdown(bool spawn, bool fail)
    {
        var token = TestContext.Current.CancellationToken;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, owner) =>
        {
            if (instrument.Name == "hostloom.actors.queue_delay")
                owner.EnableMeasurementEvents(instrument);
        };
        var callbacks = 0;
        listener.MeasurementsCompleted = (_, _) =>
        {
            callbacks++;
            throw new InvalidOperationException("Listener failed.");
        };
        listener.Start();

        // Bound disposal explicitly so a broken shutdown task cannot hang this test.
        var system = new ActorSystem(1, 1, Bound);
        var cause = new FormatException();
        var probe = new ActorTestProbe<int, int>(1, Bound, value => fail ? throw cause : value);
        try
        {
            if (spawn)
            {
                var actor = system.Spawn<int, int>(() => probe);
                Assert.Equal(ActorAdmission.Accepted, actor.Ref.TryTell(1));
                await probe.WaitForFirstEntryAsync(token);
            }
            var stop = system.StopAsync(token);
            var second = system.StopAsync(token);
            probe.Release();
            await CheckShutdownAsync(stop);
            await CheckShutdownAsync(second);
            Assert.Equal(0, system.Snapshot.Actors);
            Assert.Equal(1, callbacks);
        }
        finally
        {
            probe.Release();
            listener.MeasurementsCompleted = null;
            await CheckShutdownAsync(system.DisposeAsync().AsTask());
        }

        async Task CheckShutdownAsync(Task shutdown)
        {
            if (!fail)
                await shutdown.WaitAsync(Bound, token);
            else
            {
                var fault = await Assert
                    .ThrowsAsync<ActorFaultException>(() => shutdown)
                    .WaitAsync(Bound, token);
                Assert.Same(cause, fault.InnerException);
            }
        }
    }

    [Fact]
    public async Task MeterReportsMailboxPressureAndExecutionAfterCallerTimeout()
    {
        var token = TestContext.Current.CancellationToken;
        var observations = new List<(Instrument Instrument, long Value, int Tags)>();
        var timings = new List<(Instrument Instrument, double Seconds, int Tags)>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, owner) =>
        {
            if (instrument.Meter.Name == "HostLoom.Actors")
                owner.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>(
            (instrument, value, tags, _) => observations.Add((instrument, value, tags.Length))
        );
        listener.SetMeasurementEventCallback<double>(
            (instrument, value, tags, _) => timings.Add((instrument, value, tags.Length))
        );
        listener.Start();

        void AssertMailboxCounts(
            long population,
            long queued,
            long executing,
            long timeouts,
            long late = 0
        )
        {
            observations.Clear();
            listener.RecordObservableInstruments();
            Assert.All(
                observations,
                item =>
                {
                    var expectedType = item.Instrument.Name
                        is "hostloom.actors.population"
                            or "hostloom.actors.queued"
                            or "hostloom.actors.executing"
                        ? typeof(ObservableGauge<long>)
                        : typeof(ObservableCounter<long>);
                    Assert.IsType(expectedType, item.Instrument);
                    AssertUntagged(item.Instrument, item.Tags);
                }
            );
            var counts = observations.ToDictionary(
                item => item.Instrument.Name,
                item => item.Value,
                StringComparer.Ordinal
            );
            Assert.Equal(population, counts["hostloom.actors.population"]);
            Assert.Equal(queued, counts["hostloom.actors.queued"]);
            Assert.Equal(executing, counts["hostloom.actors.executing"]);
            Assert.Equal(timeouts, counts["hostloom.actors.ask_timeouts"]);
            Assert.Equal(late, counts["hostloom.actors.late_replies"]);
            Assert.Equal(late, counts["hostloom.actors.dead_letters"]);
            Assert.Equal(1, counts["hostloom.actors.full"]);
            Assert.Equal(0, counts["hostloom.actors.discarded"]);
            Assert.Equal(0, counts["hostloom.actors.faults"]);
            Assert.Equal(0, counts["hostloom.actors.stopped_sends"]);
        }

        var clock = new TestClock();
        await using var system = new ActorSystem(1, 1, Bound, clock);
        var probe = new ActorTestProbe<int, int>(2, Bound, value => value);
        var actor = system.Spawn<int, int>(() => probe);
        try
        {
            Assert.Equal(ActorAdmission.Accepted, actor.Ref.TryTell(1));
            await probe.WaitForFirstEntryAsync(token);
            clock.Advance(TimeSpan.FromMilliseconds(250));
            var budget = TimeSpan.FromMilliseconds(125);
            var queued = actor.Ref.AskAsync(2, budget, token).AsTask();
            Assert.Equal(ActorAdmission.Full, actor.Ref.TryTell(3));
            AssertMailboxCounts(population: 1, queued: 1, executing: 1, timeouts: 0);

            clock.Advance(budget);
            await Assert.ThrowsAsync<TimeoutException>(() => queued).WaitAsync(Bound, token);
            AssertMailboxCounts(population: 1, queued: 1, executing: 1, timeouts: 1);
            Assert.Equal([1], probe.Entries);
        }
        finally
        {
            probe.Release();
        }

        await actor.StopAsync(token).WaitAsync(Bound, token);
        Assert.Equal([1, 2], probe.Entries);
        AssertMailboxCounts(population: 0, queued: 0, executing: 0, timeouts: 1, late: 1);
        Assert.All(
            timings,
            sample =>
            {
                Assert.IsType<Histogram<double>>(sample.Instrument);
                Assert.Equal("s", sample.Instrument.Unit);
                AssertUntagged(sample.Instrument, sample.Tags);
            }
        );
        Assert.Equal(
            [0.0, 0.125],
            timings
                .Where(s => s.Instrument.Name == "hostloom.actors.queue_delay")
                .Select(s => s.Seconds)
        );
        Assert.Equal(
            [0.375, 0.0],
            timings
                .Where(s => s.Instrument.Name == "hostloom.actors.turn_duration")
                .Select(s => s.Seconds)
        );
        var failing = system.Spawn<int, int>(() =>
            new ActorTestProbe<int, int>(0, Bound, value => value)
        );
        Assert.Equal(ActorAdmission.Accepted, failing.Ref.TryTell(1));
        await Assert
            .ThrowsAsync<ActorFaultException>(() => failing.Completion)
            .WaitAsync(Bound, token);
        using var exported = new StringWriter(CultureInfo.InvariantCulture);
        RegionalCatalogMetrics.Write(exported);
        Assert.Equal(
            [
                "hostloom.actors.ask_timeouts 1",
                "hostloom.actors.faults 1",
                "hostloom.actors.full 1",
            ],
            exported
                .ToString()
                .Split(Environment.NewLine, StringSplitOptions.RemoveEmptyEntries)
                .Order(StringComparer.Ordinal)
        );
    }

    [Fact]
    public async Task PriorityStopCountsAbandonedWorkOnceWithUntaggedCounters()
    {
        var token = TestContext.Current.CancellationToken;
        using var listener = new MeterListener();
        var counts = new Dictionary<string, long>(StringComparer.Ordinal);
        listener.InstrumentPublished = (instrument, owner) =>
        {
            if (instrument.Meter.Name == "HostLoom.Actors" && instrument is ObservableCounter<long>)
                owner.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>(
            (instrument, value, tags, _) =>
            {
                AssertUntagged(instrument, tags.Length);
                counts[instrument.Name] = value;
            }
        );
        listener.Start();
        await using var system = new ActorSystem(1, 2, Bound);
        var probe = new ActorTestProbe<int, int>(1, Bound, x => x);
        var owner = system.Spawn<int, int>(() => probe);
        using var cancel = new CancellationTokenSource();
        var active = owner.Ref.AskAsync(1, Bound, cancel.Token).AsTask();
        try
        {
            await probe.WaitForFirstEntryAsync(token);
            var queued = owner.Ref.AskAsync(2, Bound, cancel.Token).AsTask();
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(3));
            Assert.Equal(ActorAdmission.Full, owner.Ref.TryTell(4));
            var waiting = owner.Ref.TellAsync(5, token).AsTask();
            await cancel.CancelAsync();
            await Assert
                .ThrowsAnyAsync<OperationCanceledException>(() => active)
                .WaitAsync(Bound, token);
            await Assert
                .ThrowsAnyAsync<OperationCanceledException>(() => queued)
                .WaitAsync(Bound, token);
            var stop = owner.StopAfterCurrentTurnAsync(token);
            Assert.Equal(ActorAdmission.Stopped, await waiting.WaitAsync(Bound, token));
            listener.RecordObservableInstruments();
            Assert.Equal(2, counts["hostloom.actors.discarded"]);
            Assert.Equal(1, counts["hostloom.actors.stopped_sends"]);
            Assert.Equal(0, counts["hostloom.actors.late_replies"]);
            Assert.Equal(3, counts["hostloom.actors.dead_letters"]);
            probe.Release();
            await stop.WaitAsync(Bound, token);
            listener.RecordObservableInstruments();
            Assert.Equal(1, counts["hostloom.actors.late_replies"]);
            Assert.Equal(4, counts["hostloom.actors.dead_letters"]);
            Assert.Equal(0, counts["hostloom.actors.faults"]);
        }
        finally
        {
            probe.Release();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReplyRacingAbandonmentCountsOnlySuccessfulRepliesLostToTheCaller(bool timeout)
    {
        var token = TestContext.Current.CancellationToken;
        using var listener = new MeterListener();
        long late = -1;
        listener.InstrumentPublished = (instrument, owner) =>
        {
            if (instrument.Name == "hostloom.actors.late_replies")
                owner.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) => late = value);
        listener.Start();
        var clock = new TestClock();
        await using var system = new ActorSystem(1, 1, Bound, clock);
        var abandoned = 0;
        for (var round = 0; round < 64; round++)
        {
            using var cancel = new CancellationTokenSource();
            var probe = new ActorTestProbe<int, int>(1, Bound, x => x);
            var owner = system.Spawn<int, int>(() => probe);
            var reply = owner.Ref.AskAsync(round, Bound, cancel.Token).AsTask();
            await probe.WaitForFirstEntryAsync(token);
            var start = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            async Task ReleaseAsync()
            {
                await start.Task.WaitAsync(Bound, token);
                probe.Release();
            }
            async Task AbandonAsync()
            {
                await start.Task.WaitAsync(Bound, token);
                if (timeout)
                    clock.Advance(Bound);
                else
                    await cancel.CancelAsync();
            }
            var race = Task.WhenAll(ReleaseAsync(), AbandonAsync());
            start.SetResult();
            await race.WaitAsync(Bound, token);
            await owner.StopAfterCurrentTurnAsync(token).WaitAsync(Bound, token);
            var error = await Record.ExceptionAsync(() => reply).AsTask().WaitAsync(Bound, token);
            if (error is null)
                Assert.Equal(round, await reply);
            else
            {
                if (timeout)
                    Assert.IsType<TimeoutException>(error);
                else
                    Assert.IsAssignableFrom<OperationCanceledException>(error);
                abandoned++;
            }
        }
        listener.RecordObservableInstruments();
        Assert.Equal(abandoned, late);
        Assert.Equal(timeout ? abandoned : 0, system.Snapshot.Timeouts);
        Assert.Equal(0, system.Snapshot.Faults);
    }

    private static void AssertUntagged(Instrument instrument, int measurementTags)
    {
        Assert.Equal(0, measurementTags);
        Assert.Empty(instrument.Tags ?? []);
        Assert.Empty(instrument.Meter.Tags ?? []);
    }
}
