using System.Collections.Concurrent;
using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

public sealed partial class WorkerMonitorDispatchTests
{
    [Theory]
    [InlineData(true, 4_100_000L, "s3", false)]
    [InlineData(false, 4_100_000L, "s3", false)]
    [InlineData(true, 4_900_000L, "s4", false)]
    [InlineData(false, 4_900_000L, "s4", false)]
    [InlineData(true, null, null, false)]
    [InlineData(false, null, null, false)]
    [InlineData(true, 4_100_000L, "s3", true)]
    [InlineData(false, 4_100_000L, "s3", true)]
    [InlineData(true, 4_900_000L, "s4", true)]
    [InlineData(false, 4_900_000L, "s4", true)]
    [InlineData(true, null, null, true)]
    [InlineData(false, null, null, true)]
    public async Task ReturningWorkerWaitsForDrainAndAFreshScan(
        bool useActors,
        long? nextReadUs,
        string? expectedFirst,
        bool fault
    )
    {
        var schedule = await ReadScheduleAsync();
        var changes = schedule.Changes.Where(c => c.Worker == "w2").ToArray();
        var initial = schedule.Changes.Single(c => c.Worker == "w1");
        var update = new Change("w1", "s2", 2_900_000);
        await using var workers = new Workers(useActors, capacity: 2);
        var cause = new InvalidOperationException();
        var effects = new ConcurrentQueue<Change>();
        var completed = new ConcurrentQueue<Change>();
        bool Send(Change change)
        {
            if (fault && change == changes[0])
            {
                // The remote effect happened, but its acknowledgement never arrived.
                effects.Enqueue(change);
                throw cause;
            }
            completed.Enqueue(change);
            return true;
        }

        var original = new ActorTestProbe<Change, bool>(2, Bound, Send);
        var returning = new ActorTestProbe<Change, bool>(2, Bound, Send);
        var old = workers.Start(original);
        var run = new Dispatch(
            (key, error) =>
            {
                Assert.True(fault);
                Assert.Equal("w2", key);
                Assert.Same(cause, workers.AccountForFailure(old, changes[1], error));
                Assert.Equal(0, workers.Queued);
                return Assert.Single(original.Entries);
            }
        );
        Worker? replacement = null;
        var peerProgress = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var peerHandler = new ActorTestProbe<Change, bool>(
            2,
            Bound,
            change =>
            {
                if (change == update)
                    peerProgress.SetResult();
                return true;
            }
        );
        peerHandler.Release();
        var peer = workers.Start(peerHandler);
        var removed = false;

        Worker Resolve(string key)
        {
            if (key == "w1")
                return peer;
            if (!removed)
                return old;
            // Assert at creation, before the new worker can handle even its first turn.
            Assert.True(old.Completion.IsCompleted);
            Assert.Equal(fault, old.Completion.IsFaulted);
            return replacement ??= workers.Start(returning);
        }

        string[] Scan(long timeUs, bool present = true, Change? stale = null)
        {
            workers.Clock.Advance(
                TimeSpan.FromMicroseconds(timeUs) - workers.Clock.GetElapsedTime(0)
            );
            return run.Scan(timeUs, Read, Resolve);

            IEnumerable<Change> Read()
            {
                if (stale is not null)
                    Assert.Equal(stale, Assert.Single(run.Uncertain));
                if (present)
                    yield return stale ?? changes.Last(c => c.SourceUs <= timeUs);
                yield return timeUs >= update.SourceUs ? update : initial;
            }
        }

        Task? shutdown = null;
        try
        {
            var ticks = schedule.TicksUs;
            Assert.Empty(Scan(ticks[0]));
            await Task.WhenAll(
                original.WaitForFirstEntryAsync(Token),
                peerHandler.WaitForFirstEntryAsync(Token)
            );
            Assert.Empty(Scan(ticks[1]));
            Assert.Equal(1, workers.Queued);
            Assert.Equal(["w2"], Scan(2_200_000, present: false));
            removed = true;
            Assert.False(old.Completion.IsCompleted);
            Assert.Equal(ActorAdmission.Stopped, old.Offer(changes[2]));

            // w2 is yielded first. Its drain must not stall the peer behind it.
            Assert.Empty(Scan(ticks[2]));
            await peerProgress.Task.WaitAsync(Bound, Token);
            Assert.Empty(Scan(ticks[3]));
            Assert.Equal(["s1", "s2", "s3", "s3"], run.SecondSnapshots);
            Assert.Equal(4, run.Offers.Count);
            Assert.Null(replacement);
            Assert.Empty(completed);
            Assert.Equal(1, workers.Queued);
            if (nextReadUs is null)
            {
                shutdown = workers.StopAsync();
                Assert.False(shutdown.IsCompleted);
                Assert.Equal(ActorAdmission.Stopped, old.Offer(changes[3]));
            }

            original.Release();
            if (fault)
            {
                await Assert
                    .ThrowsAnyAsync<Exception>(() => old.Completion)
                    .WaitAsync(Bound, Token);
                Assert.Empty(completed);
                if (nextReadUs is null)
                    run.FinishDrains();
                else
                {
                    // A stale registry read must not retry the uncertain send.
                    Assert.Empty(Scan(4_050_000, stale: changes[0] with { }));
                    Assert.Equal(4, run.Offers.Count);
                }
                Assert.Equal(changes[0], Assert.Single(run.Uncertain));
            }
            else
            {
                await old.Completion.WaitAsync(Bound, Token);
                Assert.Equal(changes[..2], completed);
            }
            Assert.Null(replacement);

            if (nextReadUs is long read)
            {
                Assert.Empty(Scan(read));
                Assert.NotNull(replacement);
                Assert.NotSame(old, replacement);
                Assert.Equal(expectedFirst, run.Offers[^1].Change.Snapshot);
                Assert.Equal(read, run.Offers[^1].Tick);
                await returning.WaitForFirstEntryAsync(Token);
                Assert.Equal(ActorAdmission.Stopped, old.Offer(changes[3]));
                Assert.Empty(Scan(ticks[4]));
                Assert.Empty(Scan(ticks[5]));
                Assert.Equal(expectedFirst == "s3" ? 1 : 0, workers.Queued);
                shutdown = workers.StopAsync();
                Assert.False(shutdown.IsCompleted);
            }
        }
        finally
        {
            original.Release();
            returning.Release();
        }

        Assert.NotNull(shutdown);
        if (fault && nextReadUs is null)
            await workers.ObserveShutdownFailureAsync(shutdown, cause);
        else
            await shutdown.WaitAsync(Bound, Token);
        Change[] expected = expectedFirst is null
            ? []
            : changes.SkipWhile(c => c.Snapshot != expectedFirst).ToArray();
        Assert.Equal(fault ? changes[..1] : changes[..2], original.Entries);
        Assert.Equal(expected, returning.Entries);
        Assert.Equal(fault ? expected : [changes[0], changes[1], .. expected], completed);
        Assert.Equal(fault ? changes[..1] : [], effects);
        Assert.Equal([initial, update], peerHandler.Entries);
        Assert.Equal(
            [changes[0], initial, changes[1], update, .. expected],
            run.Offers.Select(o => o.Change)
        );
        Assert.All(run.Offers, offer => Assert.Equal(ActorAdmission.Accepted, offer.Result));
        workers.AssertDrained(full: 0, stopped: 2, faults: fault ? 1 : 0, discarded: fault ? 1 : 0);
    }
}
