using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

public sealed partial class WorkerMonitorDispatchTests
{
    [Theory]
    [InlineData(true, 2_100_000L, "s2")]
    [InlineData(false, 2_100_000L, "s2")]
    [InlineData(true, 2_900_000L, "s3")]
    [InlineData(false, 2_900_000L, "s3")]
    public async Task ReplacementReadsCurrentStateEvenIfTheFailedWorkerAdmittedIt(
        bool useActors,
        long recoveryUs,
        string expectedFirst
    )
    {
        var schedule = await ReadScheduleAsync();
        var changes = schedule.Changes.Where(c => c.Worker == "w2").ToArray();
        var expected = changes.SkipWhile(c => c.Snapshot != expectedFirst).ToArray();
        var peerState = schedule.Changes.Single(c => c.Worker == "w1");
        await using var workers = new Workers(useActors, capacity: 2);
        var run = new Dispatch();
        var cause = new InvalidOperationException();
        var effects = new List<Change>();
        var failed = new ActorTestProbe<Change, bool>(
            2,
            Bound,
            change =>
            {
                // The external effect occurred before the handler could report success.
                effects.Add(change);
                throw cause;
            }
        );
        var old = workers.Start(failed);
        var peerFinished = new TaskCompletionSource<Change>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var peerHandler = new ActorTestProbe<Change, bool>(1, Bound, peerFinished.TrySetResult);
        var peer = workers.Start(peerHandler);

        void Scan(long timeUs, Worker target)
        {
            workers.Clock.Advance(
                TimeSpan.FromMicroseconds(timeUs) - workers.Clock.GetElapsedTime(0)
            );
            run.Observe(timeUs, peerState, peer);
            run.Observe(timeUs, changes.Last(c => c.SourceUs <= timeUs), target);
        }

        try
        {
            Scan(schedule.TicksUs[0], old);
            await Task.WhenAll(
                failed.WaitForFirstEntryAsync(Token),
                peerHandler.WaitForFirstEntryAsync(Token)
            );
            Scan(schedule.TicksUs[1], old);
            Assert.Equal(1, workers.Queued);
            Assert.Equal(changes[1], run.Accepted.Last().Change);
            failed.Release();
            Assert.Same(cause, await workers.ObserveFailureAsync(old, changes[1]));
            Assert.Equal(ActorAdmission.Stopped, old.Offer(changes[1]));
        }
        finally
        {
            failed.Release();
            peerHandler.Release();
        }
        Assert.Equal(peerState, await peerFinished.Task.WaitAsync(Bound, Token));
        Assert.Equal([changes[0]], effects);
        Assert.Equal([changes[0]], failed.Entries);

        // Only the owner replaces the failed worker, after observing its terminal fault.
        var completed = new List<Change>();
        var handler = new ActorTestProbe<Change, bool>(
            4,
            Bound,
            change =>
            {
                effects.Add(change);
                completed.Add(change);
                return true;
            }
        );
        var replacement = workers.Start(handler);
        Task drain;
        try
        {
            // The registry advances to s3 at 2,500 ms. Read it again before resuming polling.
            Scan(recoveryUs, replacement);
            Assert.Equal(
                new Offer(recoveryUs, expected[0], ActorAdmission.Accepted),
                run.Offers[^1]
            );
            await handler.WaitForFirstEntryAsync(Token);
            Assert.Equal(ActorAdmission.Stopped, old.Offer(changes[^1]));
            foreach (var tick in schedule.TicksUs.Skip(2))
                Scan(tick, replacement);

            Assert.Empty(completed);
            Assert.Equal(expected.Length - 1, workers.Queued);
            drain = workers.StopAsync();
            Assert.False(drain.IsCompleted);
        }
        finally
        {
            handler.Release();
        }
        await drain.WaitAsync(Bound, Token);

        Assert.Equal(expected, handler.Entries);
        Assert.Equal(expected, completed);
        Assert.Equal([changes[0], .. expected], effects);
        Assert.Equal([peerState], peerHandler.Entries);
        Assert.Equal(
            [peerState, changes[0], changes[1], .. expected],
            run.Offers.Select(o => o.Change)
        );
        Assert.All(run.Offers, offer => Assert.Equal(ActorAdmission.Accepted, offer.Result));
        Assert.True(replacement.Completion.IsCompletedSuccessfully);
        Assert.True(peer.Completion.IsCompletedSuccessfully);
        workers.AssertDrained(full: 0, stopped: 2, faults: 1, discarded: 1);
    }
}
