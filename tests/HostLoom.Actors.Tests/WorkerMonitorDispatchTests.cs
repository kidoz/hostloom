using System.Collections.Concurrent;
using System.Text.Json;
using System.Threading.Channels;
using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

public sealed partial class WorkerMonitorDispatchTests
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

    private sealed record Worker(
        Func<Change, ActorAdmission> Offer,
        Task Completion,
        Func<Task> StopAsync
    );

    private static Channel<Change> CreateQueue(int capacity) =>
        Channel.CreateBounded<Change>(
            new BoundedChannelOptions(capacity)
            {
                SingleReader = true,
                FullMode = BoundedChannelFullMode.Wait,
            }
        );

    private static async Task ReadChangesAsync(
        ChannelReader<Change> reader,
        ActorTestProbe<Change, bool> handler
    )
    {
        await foreach (var change in reader.ReadAllAsync(CancellationToken.None))
            await handler.ReceiveAsync(change, CancellationToken.None);
    }

    // Both paths run the same gated handler. Only the queue and its owner differ.
    private sealed class Workers : IAsyncDisposable
    {
        private readonly int _capacity;
        private readonly ActorSystem? _actors;
        private readonly List<(Channel<Change> Queue, Task Consumer)> _channels = [];
        private readonly ConcurrentQueue<Change> _discarded = new();
        private bool _closed;
        private ActorFaultException? _shutdownFault;

        internal Workers(bool useActors, int capacity)
        {
            _capacity = capacity;
            if (useActors)
                _actors = new ActorSystem(2, capacity, Bound, Clock);
        }

        internal TestClock Clock { get; } = new();
        internal long Queued =>
            _actors?.Snapshot.Queued ?? _channels.Sum(c => c.Queue.Reader.Count);

        internal Worker Start(ActorTestProbe<Change, bool> handler)
        {
            if (_actors is not null)
            {
                var owner = _actors.Spawn<Change, bool>(() => handler);
                return new Worker(
                    owner.Ref.TryTell,
                    owner.Completion,
                    () => owner.StopAsync(CancellationToken.None)
                );
            }

            var queue = CreateQueue(_capacity);
            var stopped = false;
            var consumer = ConsumeAsync();
            _channels.Add((queue, consumer));
            return new Worker(
                TryOffer,
                consumer,
                () =>
                {
                    Close();
                    return consumer;
                }
            );

            void Close()
            {
                Volatile.Write(ref stopped, true);
                queue.Writer.TryComplete();
            }

            ActorAdmission TryOffer(Change change) =>
                queue.Writer.TryWrite(change) ? ActorAdmission.Accepted
                : _closed || Volatile.Read(ref stopped) ? ActorAdmission.Stopped
                : ActorAdmission.Full;

            async Task ConsumeAsync()
            {
                try
                {
                    await ReadChangesAsync(queue.Reader, handler);
                }
                catch
                {
                    // Stop new writes before accounting for all accepted but unstarted work.
                    Close();
                    while (queue.Reader.TryRead(out var pending))
                        _discarded.Enqueue(pending);
                    throw;
                }
            }
        }

        internal async Task<Exception> ObserveFailureAsync(Worker worker, Change queued)
        {
            var error = await Assert
                .ThrowsAnyAsync<Exception>(() => worker.Completion)
                .WaitAsync(Bound, Token);
            return AccountForFailure(worker, queued, error);
        }

        internal Exception AccountForFailure(Worker worker, Change queued, Exception error)
        {
            if (_actors is not null)
            {
                Assert.Equal(1, _actors.Snapshot.Faults);
                Assert.Equal(1, _actors.Snapshot.Discarded);
                return Assert.IsType<ActorFaultException>(error).InnerException!;
            }

            // The owner has observed this reader's failure. Shutdown joins remaining workers.
            var failed = Assert.Single(_channels, c => c.Consumer == worker.Completion);
            Assert.True(failed.Queue.Reader.Completion.IsCompletedSuccessfully);
            Assert.Equal(queued, Assert.Single(_discarded));
            _channels.Remove(failed);
            return error;
        }

        internal Task StopAsync()
        {
            if (_actors is not null)
                return _actors.StopAsync(CancellationToken.None);
            _closed = true;
            foreach (var (queue, _) in _channels)
                queue.Writer.TryComplete();
            return Task.WhenAll(_channels.Select(c => c.Consumer));
        }

        internal async Task ObserveShutdownFailureAsync(Task shutdown, Exception cause)
        {
            var error = await Assert
                .ThrowsAnyAsync<Exception>(() => shutdown)
                .WaitAsync(Bound, Token);
            if (_actors is null)
                Assert.Same(cause, error);
            else
            {
                _shutdownFault = Assert.IsType<ActorFaultException>(error);
                Assert.Same(cause, _shutdownFault.InnerException);
            }
        }

        internal void AssertDrained(int full, int stopped = 0, int faults = 0, int discarded = 0)
        {
            if (_actors is not null)
                Assert.Equal(
                    default(ActorSnapshot) with
                    {
                        Full = full,
                        Stopped = stopped,
                        Faults = faults,
                        Discarded = discarded,
                    },
                    _actors.Snapshot
                );
            else
                Assert.All(
                    _channels,
                    c => Assert.True(c.Queue.Reader.Completion.IsCompletedSuccessfully)
                );
            Assert.Equal(0, Queued);
        }

        public async ValueTask DisposeAsync()
        {
            var drain = _actors is null ? StopAsync() : _actors.DisposeAsync().AsTask();
            if (_shutdownFault is null)
                await drain.WaitAsync(Bound, CancellationToken.None);
            else
                // Disposing the system joins the same failed shutdown.
                Assert.Same(
                    _shutdownFault,
                    await Assert
                        .ThrowsAsync<ActorFaultException>(() => drain)
                        .WaitAsync(Bound, CancellationToken.None)
                );
        }
    }

    private sealed class Dispatch(Func<string, Exception, Change>? onDrainFault = null)
    {
        private readonly Dictionary<string, (Worker Target, string Snapshot)> _admitted = new(
            StringComparer.Ordinal
        );
        private readonly Dictionary<string, Task> _draining = new(StringComparer.Ordinal);
        internal HashSet<Change> Uncertain { get; } = [];

        internal void FinishDrains()
        {
            foreach (var (worker, drain) in _draining)
            {
                if (!drain.IsCompleted)
                    continue;
                if (!drain.IsCompletedSuccessfully)
                {
                    var error = drain.Exception is { } failure
                        ? Assert.Single(failure.InnerExceptions)
                        : new TaskCanceledException(drain);
                    if (onDrainFault is null)
                        throw new InvalidOperationException($"Drain failed for {worker}.", error);
                    Uncertain.Add(onDrainFault(worker, error));
                }
                _draining.Remove(worker);
            }
        }

        internal string[] Scan(
            long tick,
            Func<IEnumerable<Change>> readRegistry,
            Func<string, Worker> resolve
        )
        {
            // Only reuse a key if its previous owner finished before this read began.
            FinishDrains();

            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (var change in readRegistry())
            {
                seen.Add(change.Worker);
                if (_draining.ContainsKey(change.Worker) || Uncertain.Contains(change))
                {
                    Observations.Add(change);
                    continue;
                }
                Observe(tick, change, resolve(change.Worker));
            }

            // Only a completed enumeration can establish that a previous worker is absent.
            var removed = _admitted.Keys.Where(worker => !seen.Contains(worker)).ToArray();
            foreach (var worker in removed)
            {
                var previous = _admitted[worker].Target;
                _admitted.Remove(worker);
                if (!previous.Completion.IsCompleted)
                    _draining.Add(worker, previous.StopAsync());
            }
            return removed;
        }

        internal void Observe(long tick, Change change, Worker target)
        {
            Observations.Add(change);
            // A replacement may need the same snapshot its predecessor admitted and discarded.
            if (
                _admitted.TryGetValue(change.Worker, out var last)
                && ReferenceEquals(last.Target, target)
                && last.Snapshot == change.Snapshot
            )
                return;
            var result = target.Offer(change);
            Offers.Add(new Offer(tick, change, result));
            if (result == ActorAdmission.Accepted)
                _admitted[change.Worker] = (target, change.Snapshot);
        }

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
        var run = await CompareDispatchAsync(schedule, capacity, holdSecond);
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
        var run = await CompareDispatchAsync(schedule, capacity, holdSecond: true);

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

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StopClosesAdmissionAndDrainsTheQueuedChange(bool useActors)
    {
        var changes = (await ReadScheduleAsync()).Changes.Where(c => c.Worker == "w2").ToArray();
        await using var workers = new Workers(useActors, capacity: 1);
        var completed = new ConcurrentQueue<Change>();
        var handler = new ActorTestProbe<Change, bool>(
            2,
            Bound,
            change =>
            {
                completed.Enqueue(change);
                return true;
            }
        );
        var offer = workers.Start(handler).Offer;
        Task drain;
        try
        {
            Assert.Equal(ActorAdmission.Accepted, offer(changes[0]));
            await handler.WaitForFirstEntryAsync(Token);
            Assert.Equal(ActorAdmission.Accepted, offer(changes[1]));
            Assert.Equal(ActorAdmission.Full, offer(changes[2]));
            drain = workers.StopAsync();
            Assert.False(drain.IsCompleted);
            Assert.Equal(ActorAdmission.Stopped, offer(changes[2]));
            Assert.Equal(1, workers.Queued);
            Assert.Empty(completed);
        }
        finally
        {
            handler.Release();
        }
        await drain.WaitAsync(Bound, Token);
        Assert.Equal(changes[..2], completed);
        workers.AssertDrained(full: 1, stopped: 1);
    }

    private static async Task<Dispatch> CompareDispatchAsync(
        Schedule schedule,
        int capacity,
        bool holdSecond
    )
    {
        var actors = await DispatchAsync(schedule, capacity, holdSecond, useActors: true);
        var channels = await DispatchAsync(schedule, capacity, holdSecond, useActors: false);
        Assert.Equal(actors.Observations, channels.Observations);
        Assert.Equal(actors.Offers, channels.Offers);
        Assert.Equal(actors.SecondBeforeRelease, channels.SecondBeforeRelease);
        Assert.Equal(actors.SecondCompleted, channels.SecondCompleted);
        return actors;
    }

    private static async Task<Dispatch> DispatchAsync(
        Schedule schedule,
        int capacity,
        bool holdSecond,
        bool useActors
    )
    {
        var run = new Dispatch();
        await using var workers = new Workers(useActors, capacity);
        var firstFinished = new TaskCompletionSource<Change>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondFinished = new ConcurrentQueue<Change>();
        var s2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var fourthTickState = schedule.Changes.Last(c =>
            c.Worker == "w2" && c.SourceUs <= schedule.TicksUs[3]
        );
        var caughtUp = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var slow = new ActorTestProbe<Change, bool>(1, Bound, firstFinished.TrySetResult);
        var other = new ActorTestProbe<Change, bool>(
            4,
            Bound,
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
        var first = workers.Start(slow);
        var second = workers.Start(other);

        void AdvanceTo(long microseconds) =>
            workers.Clock.Advance(
                TimeSpan.FromMicroseconds(microseconds) - workers.Clock.GetElapsedTime(0)
            );

        // One synchronous scan per tick. No handler completion is awaited by the scanner.
        void Scan(long tick)
        {
            AdvanceTo(tick);
            workers.Clock.Advance(TimeSpan.FromMilliseconds(1)); // cleanup
            OfferCurrent("w1", first);
            OfferCurrent("w2", second);

            void OfferCurrent(string worker, Worker target)
            {
                workers.Clock.Advance(TimeSpan.FromMilliseconds(1)); // registry read
                var change = schedule.Changes.Last(c => c.Worker == worker && c.SourceUs <= tick);
                run.Observe(tick, change, target);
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
                Assert.Equal(capacity, workers.Queued);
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
            await workers.StopAsync().WaitAsync(Bound, Token);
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
        workers.AssertDrained(run.Refused.Count());
        return run;
    }
}
