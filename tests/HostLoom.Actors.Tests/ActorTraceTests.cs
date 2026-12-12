using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

[Collection(nameof(ActorDiagnosticsTests))]
public sealed class ActorTraceTests
{
    private static readonly TimeSpan Bound = ActorTestKit.WaitBound;
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private sealed class Worker(Func<int, CancellationToken, ValueTask<int>> receive)
        : IActor<int, int>
    {
        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping) =>
            receive(message, stopping);
    }

    private static Activity Producer()
    {
        var producer = new Activity("catalog request");
        producer
            .SetParentId(
                ActivityTraceId.CreateRandom(),
                ActivitySpanId.CreateRandom(),
                ActivityTraceFlags.Recorded
            )
            .AddBaggage("region", "eu")
            .SetTag("category", "books")
            .Start();
        return producer;
    }

    private static ActivityListener Listen(ConcurrentQueue<Activity> turns)
    {
        var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "HostLoom.Actors",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = turns.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    private static void AssertTurn(
        Activity turn,
        ActivityContext parent,
        ActivityStatusCode status = ActivityStatusCode.Unset
    )
    {
        Assert.Equal("hostloom actor turn", turn.OperationName);
        Assert.Equal(turn.OperationName, turn.DisplayName);
        Assert.Equal(ActivityKind.Consumer, turn.Kind);
        Assert.Equal(parent.TraceId, turn.TraceId);
        Assert.Equal(parent.SpanId, turn.ParentSpanId);
        Assert.NotEqual(parent.SpanId, turn.SpanId);
        Assert.Equal(parent.TraceState, turn.TraceStateString);
        Assert.Null(turn.Parent);
        Assert.Empty(turn.Baggage);
        Assert.Empty(turn.TagObjects);
        Assert.Empty(turn.Events);
        Assert.Empty(turn.Links);
        Assert.Equal(status, turn.Status);
        Assert.Null(turn.StatusDescription);
    }

    private static Task<int> Ask(ActorHandle<int, int> owner, int message) =>
        owner.Ref.AskAsync(message, Bound, Token).AsTask().WaitAsync(Bound, Token);

    [Fact]
    public async Task TwoHopsKeepTheOriginAcrossAwaitsWithoutCopyingProducerState()
    {
        var turns = new ConcurrentQueue<Activity>();
        using var listener = Listen(turns);
        await using var kit = new ActorTestKit(2, 1, Bound);
        var local = new AsyncLocal<string?> { Value = "producer" };
        using var producer = Producer();
        producer.TraceStateString = "vendor=sample";
        var second = kit.System.Spawn<int, int>(() =>
            new Worker(
                async (message, _) =>
                {
                    var current = Activity.Current;
                    await Task.Yield();
                    Assert.Same(current, Activity.Current);
                    Assert.Null(local.Value);
                    return message;
                }
            )
        );
        var first = kit.System.Spawn<int, int>(() =>
            new Worker(
                async (message, _) =>
                {
                    var current = Activity.Current;
                    await Task.Yield();
                    var value = await Ask(second, message);
                    Assert.Same(current, Activity.Current);
                    return value;
                }
            )
        );

        Assert.Equal(42, await Ask(first, 42));
        Assert.Same(producer, Activity.Current);
        Assert.Equal(2, turns.Count);
        var spans = turns.ToArray();
        AssertTurn(spans[1], producer.Context);
        AssertTurn(spans[0], spans[1].Context);
    }

    [Fact]
    public async Task QueuedAskAndWaitingTellRetainDistinctParentsAcrossReplacement()
    {
        var turns = new ConcurrentQueue<Activity>();
        using var listener = Listen(turns);
        await using var kit = new ActorTestKit(1, 1, Bound);
        var failed = new ActorTestProbe<int, int>(
            1,
            Bound,
            _ => throw new FormatException("private catalog detail")
        );
        var created = 0;
        var owner = kit.System.SpawnWithRestart<int, int>(
            1,
            Bound,
            () =>
            {
                if (++created == 1)
                    return failed;
                Assert.Null(Activity.Current);
                return new Worker((value, _) => new(value));
            }
        );
        ActivityContext one,
            two,
            three;
        Task<int> queued;
        Task<ActorAdmission> waiting;
        try
        {
            using (var producer = Producer())
            {
                one = producer.Context;
                Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(-1));
            }
            await failed.WaitForFirstEntryAsync(Token);
            using (var producer = Producer())
            {
                two = producer.Context;
                queued = Ask(owner, 2);
            }
            using (var producer = Producer())
            {
                three = producer.Context;
                waiting = owner.Ref.TellAsync(3, Token).AsTask();
                Assert.False(waiting.IsCompleted);
            }
        }
        finally
        {
            failed.Release();
        }
        Assert.Equal(2, await queued);
        Assert.Equal(ActorAdmission.Accepted, await waiting.WaitAsync(Bound, Token));
        Activity.Current = null;
        Assert.Equal(
            ActorAdmission.Accepted,
            await owner.Ref.TellAsync(4, Token).AsTask().WaitAsync(Bound, Token)
        );
        await owner.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.Equal(2, created);
        Assert.Collection(
            turns,
            turn => AssertTurn(turn, one, ActivityStatusCode.Error),
            turn => AssertTurn(turn, two),
            turn => AssertTurn(turn, three),
            root =>
            {
                Assert.Equal(default, root.ParentSpanId);
                Assert.NotEqual(three.TraceId, root.TraceId);
            }
        );
    }

    [Fact]
    public async Task QueuedAndWaitingSendsSnapshotChangesToTheSameParent()
    {
        await using var kit = new ActorTestKit(1, 3, Bound);
        var (owner, probe) = kit.SpawnProbe<int, int>(7, x => x);
        var parents = new ConcurrentQueue<ActivityContext>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "HostLoom.Actors",
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
            {
                parents.Enqueue(options.Parent);
                return ActivitySamplingResult.None;
            },
        };
        var expected = new List<ActivityContext>();
        var pending = new List<Task<ActorAdmission>>();
        Task<int> reply;
        try
        {
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(0));
            await probe.WaitForFirstEntryAsync(Token);
            ActivitySource.AddActivityListener(listener);
            using var producer = Producer();
            producer.TraceStateString = "vendor=first";
            expected.Add(producer.Context);
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
            expected.Add(producer.Context);
            reply = Ask(owner, 2);
            producer.TraceStateString = "vendor=second";
            expected.Add(producer.Context);
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(3));
            producer.ActivityTraceFlags = ActivityTraceFlags.None;
            for (var i = 4; i <= 6; i++)
            {
                if (i == 5)
                    producer.TraceStateString = "vendor=third";
                expected.Add(producer.Context);
                var wait = owner.Ref.TellAsync(i, Token).AsTask();
                Assert.False(wait.IsCompleted);
                pending.Add(wait);
            }
            producer.TraceStateString = "vendor=last";
            Assert.Equal(
                ActorAdmission.Full,
                await owner.Ref.TellAsync(7, Token).AsTask().WaitAsync(Bound, Token)
            );
        }
        finally
        {
            probe.Release();
        }
        Assert.Equal(2, await reply);
        Assert.All(
            await Task.WhenAll(pending).WaitAsync(Bound, Token),
            result => Assert.Equal(ActorAdmission.Accepted, result)
        );
        await owner.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.Equal(expected, parents.ToArray());
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (
        WeakReference Producer,
        WeakReference Baggage,
        Task<ActorAdmission> Waiting
    ) QueueWithBaggage(IActorRef<int, int> sender)
    {
        using var producer = Producer();
        var baggage = new string('x', 8192);
        producer.AddBaggage("note", baggage);
        Assert.Equal(ActorAdmission.Accepted, sender.TryTell(1));
        var waiting = sender.TellAsync(2, Token).AsTask();
        return (new(producer), new(baggage), waiting);
    }

    [Fact]
    public async Task QueuedAndWaitingSendsReleaseTheProducerAndBaggageBeforeDrain()
    {
        await using var kit = new ActorTestKit(1, 1, Bound);
        var (owner, probe) = kit.SpawnProbe<int, int>(3, x => x);
        var turns = new ConcurrentQueue<Activity>();
        using var listener = Listen(turns);
        Task<ActorAdmission> wait;
        try
        {
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(0));
            await probe.WaitForFirstEntryAsync(Token);
            var queued = QueueWithBaggage(owner.Ref);
            wait = queued.Waiting;
            Assert.False(wait.IsCompleted);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.False(queued.Producer.IsAlive);
            Assert.False(queued.Baggage.IsAlive);
        }
        finally
        {
            probe.Release();
        }
        Assert.Equal(ActorAdmission.Accepted, await wait.WaitAsync(Bound, Token));
        await owner.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.Equal(3, turns.Count);
        Assert.All(turns, turn => Assert.Empty(turn.Baggage));
    }

    [Fact]
    public async Task RefusalsAndDiscardedMessagesHaveNoTurn()
    {
        var turns = new ConcurrentQueue<Activity>();
        using var listener = Listen(turns);
        await using var kit = new ActorTestKit(1, 1, Bound);
        var (owner, probe) = kit.SpawnProbe<int, int>(1, x => x);
        using var producer = Producer();
        Task stop;
        try
        {
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
            await probe.WaitForFirstEntryAsync(Token);
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(2));
            owner.Ref.ExpectTellRefused(3, ActorAdmission.Full);
            stop = owner.StopAfterCurrentTurnAsync(Token);
            owner.Ref.ExpectTellRefused(4, ActorAdmission.Stopped);
        }
        finally
        {
            probe.Release();
        }
        await stop.WaitAsync(Bound, Token);
        AssertTurn(Assert.Single(turns), producer.Context);
    }

    [Fact]
    public async Task ATimeoutEndsTheWaitButTheQueuedTurnStillUsesTheOriginalContext()
    {
        var turns = new ConcurrentQueue<Activity>();
        using var listener = Listen(turns);
        await using var kit = new ActorTestKit(1, 1, Bound);
        var (owner, probe) = kit.SpawnProbe<int, int>(2, value => value);
        ActivityContext parent;
        try
        {
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
            await probe.WaitForFirstEntryAsync(Token);
            using var producer = Producer();
            parent = producer.Context;
            var budget = TimeSpan.FromSeconds(1);
            var reply = owner.Ref.AskAsync(2, budget, Token).AsTask();
            kit.AdvanceTime(budget);
            await Assert.ThrowsAsync<TimeoutException>(() => reply).WaitAsync(Bound, Token);
            Assert.Empty(turns);
        }
        finally
        {
            probe.Release();
        }
        await owner.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.Equal(2, turns.Count);
        AssertTurn(turns.Last(), parent);
    }

    [Fact]
    public async Task CooperativeShutdownEndsTheTurnWithoutAnErrorStatus()
    {
        var turns = new ConcurrentQueue<Activity>();
        using var listener = Listen(turns);
        await using var kit = new ActorTestKit(1, 1, TimeSpan.Zero);
        var (owner, probe) = kit.SpawnProbe<int, int>(1, value => value);
        using var producer = Producer();
        var reply = Ask(owner, 1);
        await probe.WaitForFirstEntryAsync(Token);
        await kit.System.StopAsync(Token).WaitAsync(Bound, Token);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reply);
        AssertTurn(Assert.Single(turns), producer.Context);
        Assert.Equal(0, kit.System.Snapshot.Faults);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UnobservedTurnsDoNotInheritTheProducerActivity(bool declineSample)
    {
        using var producer = Producer();
        var sampled = 0;
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "HostLoom.Actors",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
            {
                sampled++;
                return ActivitySamplingResult.None;
            },
        };
        if (declineSample)
            ActivitySource.AddActivityListener(listener);
        await using var kit = new ActorTestKit(1, 1, Bound);
        var owner = kit.System.Spawn<int, int>(() =>
            new Worker((value, _) => new(Activity.Current is null ? value : -1))
        );
        Assert.Equal(1, await Ask(owner, 1));
        Assert.Same(producer, Activity.Current);
        Assert.Equal(declineSample ? 1 : 0, sampled);
    }

    [Fact]
    public async Task AlternatingSamplesKeepYieldingTurnsAndTheirParentsIsolated()
    {
        var local = new AsyncLocal<int>();
        var sampled = 0;
        var leaked = false;
        var turns = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "HostLoom.Actors",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
            {
                leaked |= Activity.Current is not null || local.Value != 0;
                return ++sampled % 2 == 0
                    ? ActivitySamplingResult.AllDataAndRecorded
                    : ActivitySamplingResult.None;
            },
            ActivityStopped = turns.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        await using var kit = new ActorTestKit(1, 1, Bound);
        var owner = kit.System.Spawn<int, int>(() =>
            new Worker(
                (value, _) =>
                {
                    // Change ambient state synchronously, before returning an incomplete operation.
                    local.Value = value;
                    return FinishAsync(Activity.Current);
                }
            )
        );
        async ValueTask<int> FinishAsync(Activity? turn)
        {
            await Task.Yield();
            Assert.Same(turn, Activity.Current);
            Assert.Equal(local.Value % 2 == 0, turn is not null);
            return local.Value;
        }

        for (var value = 1; value <= 128; value++)
        {
            using var producer = Producer();
            Assert.Equal(value, await Ask(owner, value));
            Assert.Same(producer, Activity.Current);
            Assert.Equal(0, local.Value);
            if (value % 2 == 0)
            {
                AssertTurn(Assert.Single(turns), producer.Context);
                turns.Clear();
            }
            else
                Assert.Empty(turns);
        }
        Assert.False(leaked);
        Assert.Equal(128, sampled);
    }

    [Theory]
    [InlineData("sample", false)]
    [InlineData("start", false)]
    [InlineData("stop", false)]
    [InlineData("sample", true)]
    [InlineData("start", true)]
    [InlineData("stop", true)]
    public async Task ThrowingListenerCannotReplaceAReplyOrTheOriginalFault(
        string stage,
        bool suspend
    )
    {
        var failures = 0;
        void Observe(string callback)
        {
            if (stage == callback)
            {
                failures++;
                throw new InvalidOperationException("Listener failed.");
            }
        }
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "HostLoom.Actors",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
            {
                Observe("sample");
                return ActivitySamplingResult.AllDataAndRecorded;
            },
            ActivityStarted = _ => Observe("start"),
            ActivityStopped = _ => Observe("stop"),
        };
        ActivitySource.AddActivityListener(listener);
        await using var kit = new ActorTestKit(1, 1, Bound);
        var cause = new FormatException("Invalid item");
        int Reply(int value) => value < 0 ? throw cause : value;
        async ValueTask<int> YieldThenReplyAsync(int value)
        {
            await Task.Yield();
            return Reply(value);
        }
        var owner = kit.System.Spawn<int, int>(() =>
            new Worker((value, _) => suspend ? YieldThenReplyAsync(value) : new(Reply(value)))
        );
        using var producer = Producer();
        Assert.Equal(1, await Ask(owner, 1));
        var fault = await Assert.ThrowsAsync<ActorFaultException>(() => Ask(owner, -1));
        Assert.Same(cause, fault.InnerException);
        Assert.Same(fault, await owner.ExpectFaultedAsync(Token));
        Assert.Same(producer, Activity.Current);
        Assert.Equal(2, failures);
        Assert.Equal(1, kit.System.Snapshot.Faults);
    }
}
