using System.Collections.Concurrent;
using System.Text.Json;
using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

public sealed class WorkerMonitorDispatchTests
{
    private const long ReleaseUs = 4_252_000;
    private static readonly TimeSpan Bound = ActorTestKit.WaitBound;
    private static CancellationToken Token => TestContext.Current.CancellationToken;
    private static readonly JsonSerializerOptions Options = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
    };

    private sealed record Change(string Worker, string Snapshot, long SourceUs);

    private sealed record Schedule(long[] TicksUs, Change[] Changes);

    private sealed record Offer(long Tick, Change Change, ActorAdmission Result);

    private sealed class Dispatch
    {
        internal List<Change> Observations { get; } = [];
        internal IEnumerable<string> SecondSnapshots =>
            Observations.Where(c => c.Worker == "w2").Select(c => c.Snapshot);
        internal List<Offer> Offers { get; } = [];
        internal IEnumerable<Offer> Accepted =>
            Offers.Where(o => o.Result == ActorAdmission.Accepted);
        internal IEnumerable<Offer> Refused => Offers.Where(o => o.Result == ActorAdmission.Full);
        internal Change[] SecondBeforeRelease { get; set; } = [];
        internal Change[] SecondCompleted { get; set; } = [];
    }

    private static Task<string> ReadAsync(string name) =>
        File.ReadAllTextAsync(
            Path.Combine(AppContext.BaseDirectory, "worker-monitor", $"hosted-{name}.json"),
            Token
        );

    private static async Task<Schedule> ReadScheduleAsync() =>
        JsonSerializer.Deserialize<Schedule>(await ReadAsync("schedule"), Options)!;

    [Theory]
    [InlineData("scan-2ms", 1_004_000L, 6, "s1,s2,s3,s4")]
    [InlineData("scan-3250ms", ReleaseUs, 4, "s1,s3,s4")]
    [InlineData("yield-3250ms", ReleaseUs, 4, "s3,s4")]
    public async Task RecordedSerialControlsShowWhichVersionsReachedTheSecondWorker(
        string run,
        long firstFinishUs,
        int expectedPolls,
        string expectedSnapshots
    )
    {
        using var trace = JsonDocument.Parse(await ReadAsync(run));
        var polls = trace.RootElement.GetProperty("monitors")[0].GetProperty("polls");
        Assert.Equal(expectedPolls, polls.GetArrayLength());
        var firstPoll = polls[0];
        var firstSend = firstPoll.GetProperty("observations")[0].GetProperty("send");
        var finished =
            firstPoll.GetProperty("start_us").GetInt64()
            + firstSend.GetProperty("finish_us").GetInt64();
        Assert.Equal(firstFinishUs, finished);
        var sent = new List<string>();
        foreach (var poll in polls.EnumerateArray())
        {
            var second = poll.GetProperty("observations")[1];
            Assert.Equal("w2", second.GetProperty("worker").GetString());
            if (second.TryGetProperty("send", out var send))
            {
                Assert.Equal("sent", send.GetProperty("outcome").GetString());
                sent.Add(second.GetProperty("snapshot").GetString()!);
            }
        }
        Assert.Equal(expectedSnapshots.Split(','), sent);
    }

    [Theory]
    [InlineData(3, false)]
    [InlineData(1, true)]
    public async Task IndependentWorkersCompleteIntermediateChangesBeforeTheFirstSendReturns(
        int capacity,
        bool holdSecond
    )
    {
        var schedule = await ReadScheduleAsync();
        var run = await DispatchAsync(schedule, capacity, holdSecond);
        Assert.Equal(["s1", "s2", "s3", "s3", "s4", "s4"], run.SecondSnapshots);
        Assert.Equal(["s1", "s2", "s3"], run.SecondBeforeRelease.Select(c => c.Snapshot));
        Assert.Equal(schedule.Changes, run.Accepted.Select(o => o.Change));
        Assert.Equal(holdSecond ? 6 : 5, run.Offers.Count);
        Assert.Equal(
            holdSecond ? 4_000_000 : 3_000_000,
            Assert.Single(run.Accepted, o => o.Change.Snapshot == "s3").Tick
        );
        if (holdSecond)
            Assert.Equal(
                new Offer(3_000_000, schedule.Changes[3], ActorAdmission.Full),
                Assert.Single(run.Refused)
            );
        else
            Assert.Empty(run.Refused);
    }

    [Theory]
    [InlineData(1, true)]
    [InlineData(2, false)]
    public async Task EarlierReplacementSupersedesOnlyTheRefusedSnapshot(
        int capacity,
        bool superseded
    )
    {
        var schedule = await ReadScheduleAsync();
        // Move only s4, leaving both worker holds and all six scan ticks identical.
        Assert.Equal(new Change("w2", "s4", 4_500_000), schedule.Changes[^1]);
        schedule.Changes[^1] = schedule.Changes[^1] with { SourceUs = 3_500_000 };
        var run = await DispatchAsync(schedule, capacity, holdSecond: true);

        var s3 = schedule.Changes[3];
        var s4 = schedule.Changes[4];
        Assert.Equal(["s1", "s2", "s3", "s4", "s4", "s4"], run.SecondSnapshots);
        Assert.Equal(schedule.Changes, run.Offers.Select(o => o.Change));
        Assert.Equal(new Offer(4_000_000, s4, ActorAdmission.Accepted), run.Accepted.Last());
        if (superseded)
        {
            Assert.Equal(new Offer(3_000_000, s3, ActorAdmission.Full), Assert.Single(run.Refused));
            Assert.Equal([s3], run.Observations.Except(run.Accepted.Select(o => o.Change)));
            Assert.Equal(["s1", "s2", "s4"], run.SecondBeforeRelease.Select(c => c.Snapshot));
        }
        else
        {
            Assert.Empty(run.Refused);
            Assert.Equal(schedule.Changes.Skip(1), run.SecondBeforeRelease);
        }
        Assert.Equal(run.SecondBeforeRelease, run.SecondCompleted);
        Assert.Equal(s4, run.SecondCompleted[^1]);
    }

    private static async Task<Dispatch> DispatchAsync(
        Schedule schedule,
        int capacity,
        bool holdSecond
    )
    {
        var run = new Dispatch();
        await using var kit = new ActorTestKit(2, capacity, Bound);
        var firstFinished = new TaskCompletionSource<Change>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondFinished = new ConcurrentQueue<Change>();
        var s2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var fourthTickState = schedule.Changes.Last(c =>
            c.Worker == "w2" && c.SourceUs <= schedule.TicksUs[3]
        );
        var caughtUp = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var (first, slow) = kit.SpawnProbe<Change, bool>(1, firstFinished.TrySetResult);
        var (second, other) = kit.SpawnProbe<Change, bool>(
            4,
            change =>
            {
                secondFinished.Enqueue(change);
                if (change.Snapshot == "s2")
                    s2.SetResult();
                if (change == fourthTickState)
                    caughtUp.SetResult();
                return true;
            }
        );
        if (!holdSecond)
            other.Release();

        var admitted = new Dictionary<string, string>(StringComparer.Ordinal);
        void AdvanceTo(long microseconds) =>
            kit.AdvanceTime(TimeSpan.FromMicroseconds(microseconds) - kit.Clock.GetElapsedTime(0));

        // One synchronous scan per tick. No handler completion is awaited by the scanner.
        void Scan(long tick)
        {
            AdvanceTo(tick);
            kit.AdvanceTime(TimeSpan.FromMilliseconds(1)); // cleanup
            OfferCurrent("w1", first.Ref);
            OfferCurrent("w2", second.Ref);

            void OfferCurrent(string worker, IActorRef<Change, bool> target)
            {
                kit.AdvanceTime(TimeSpan.FromMilliseconds(1)); // registry read
                var change = schedule.Changes.Last(c => c.Worker == worker && c.SourceUs <= tick);
                run.Observations.Add(change);
                if (admitted.GetValueOrDefault(worker) == change.Snapshot)
                    return;
                var result = target.TryTell(change);
                run.Offers.Add(new Offer(tick, change, result));
                // A refusal leaves the current snapshot eligible at the next scan.
                if (result == ActorAdmission.Accepted)
                    admitted[worker] = change.Snapshot;
            }
        }

        try
        {
            var ticks = schedule.TicksUs;
            Scan(ticks[0]);
            await Task.WhenAll(
                slow.WaitForFirstEntryAsync(Token),
                other.WaitForFirstEntryAsync(Token)
            );
            Scan(ticks[1]);
            Scan(ticks[2]);
            if (holdSecond)
            {
                Assert.Empty(secondFinished);
                Assert.Equal(capacity, kit.System.Snapshot.Queued);
                other.Release();
                await s2.Task.WaitAsync(Bound, Token);
            }
            Scan(ticks[3]);
            await caughtUp.Task.WaitAsync(Bound, Token);
            run.SecondBeforeRelease = secondFinished.ToArray();
            Assert.False(firstFinished.Task.IsCompleted);

            // The serial control's first send spans 1,002 through 4,252 ms.
            AdvanceTo(ReleaseUs);
            slow.Release();
            await firstFinished.Task.WaitAsync(Bound, Token);
            Scan(ticks[4]);
            Scan(ticks[5]);
            await kit.System.StopAsync(Token).WaitAsync(Bound, Token);
        }
        finally
        {
            slow.Release();
            other.Release();
        }

        Assert.Equal(2 * schedule.TicksUs.Length, run.Observations.Count);
        Assert.Equal(schedule.Changes, run.Observations.Distinct());
        run.SecondCompleted = secondFinished.ToArray();
        Assert.Equal(schedule.Changes[0], await firstFinished.Task);
        Assert.Equal(
            run.Accepted.Where(o => o.Change.Worker == "w2").Select(o => o.Change),
            run.SecondCompleted
        );
        Assert.Equal(run.Offers.Count, run.Accepted.Count() + run.Refused.Count());
        Assert.Equal(
            default(ActorSnapshot) with
            {
                Full = run.Refused.Count(),
            },
            kit.System.Snapshot
        );
        return run;
    }
}
