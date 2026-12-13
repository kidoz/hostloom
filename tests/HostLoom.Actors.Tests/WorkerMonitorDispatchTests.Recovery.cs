using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

public sealed partial class WorkerMonitorDispatchTests
{
    [Theory]
    [InlineData(true, 2_100_000L, "s2", false)]
    [InlineData(false, 2_100_000L, "s2", false)]
    [InlineData(true, 2_900_000L, "s3", false)]
    [InlineData(false, 2_900_000L, "s3", false)]
    [InlineData(true, 2_400_000L, "s2", true)]
    [InlineData(false, 2_400_000L, "s2", true)]
    public async Task ReplacementReadsCurrentStateEvenIfTheFailedWorkerAdmittedIt(
        bool useActors,
        long recoveryUs,
        string expectedFirst,
        bool disappears
    )
    {
        var schedule = await ReadScheduleAsync();
        var changes = schedule.Changes.Where(c => c.Worker == "w2").ToArray();
        var discarded = changes[1];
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
        Worker? current = old;
        Worker Resolve(string worker) =>
            worker switch
            {
                "w1" => peer,
                "w2" => current ??= workers.Start(handler),
                _ => throw new InvalidOperationException(),
            };

        string[] Scan(long timeUs, IEnumerable<Change>? registry = null)
        {
            workers.Clock.Advance(
                TimeSpan.FromMicroseconds(timeUs) - workers.Clock.GetElapsedTime(0)
            );
            return run.Scan(
                timeUs,
                () => registry ?? [peerState, changes.Last(c => c.SourceUs <= timeUs)],
                Resolve
            );
        }

        try
        {
            Assert.Empty(Scan(schedule.TicksUs[0]));
            await Task.WhenAll(
                failed.WaitForFirstEntryAsync(Token),
                peerHandler.WaitForFirstEntryAsync(Token)
            );
            Assert.Empty(Scan(schedule.TicksUs[1]));
            Assert.Equal(1, workers.Queued);
            Assert.Equal(discarded, run.Accepted.Last().Change);
            failed.Release();
            Assert.Same(cause, await workers.ObserveFailureAsync(old, discarded));
            current = null;
            Assert.Equal(ActorAdmission.Stopped, old.Offer(discarded));
        }
        finally
        {
            failed.Release();
            peerHandler.Release();
        }
        Assert.Equal(peerState, await peerFinished.Task.WaitAsync(Bound, Token));
        Assert.Equal([changes[0]], effects);
        Assert.Equal([changes[0]], failed.Entries);

        if (disappears)
        {
            IEnumerable<Change> InterruptedScan()
            {
                yield return peerState;
                throw new IOException();
            }

            Assert.Throws<IOException>(() => Scan(2_100_000, InterruptedScan()));
            // The interrupted scan retained w2. Only the next full scan removes it.
            Assert.Equal(["w2"], Scan(2_200_000, [peerState]));
            Assert.Empty(Scan(2_300_000, [peerState]));
            Assert.Null(current);
            Assert.Equal([peerState, changes[0], discarded], run.Offers.Select(o => o.Change));
            // Reuse the snapshot token with a fresh source time on return.
            changes[1] = discarded with
            {
                SourceUs = recoveryUs,
            };
        }

        var expected = changes.SkipWhile(c => c.Snapshot != expectedFirst).ToArray();
        Task drain;
        try
        {
            // The registry advances to s3 at 2,500 ms. Read it again before resuming polling.
            Assert.Empty(Scan(recoveryUs));
            Assert.NotNull(current);
            Assert.NotSame(old, current);
            Assert.Equal(
                new Offer(recoveryUs, expected[0], ActorAdmission.Accepted),
                run.Offers[^1]
            );
            await handler.WaitForFirstEntryAsync(Token);
            Assert.Equal(ActorAdmission.Stopped, old.Offer(changes[^1]));
            if (disappears)
            {
                var offers = run.Offers.Count;
                Assert.Empty(Scan(2_450_000));
                Assert.Equal(offers, run.Offers.Count);
            }
            foreach (var tick in schedule.TicksUs.Skip(2))
                Assert.Empty(Scan(tick));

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
            [peerState, changes[0], discarded, .. expected],
            run.Offers.Select(o => o.Change)
        );
        Assert.All(run.Offers, offer => Assert.Equal(ActorAdmission.Accepted, offer.Result));
        Assert.True(current.Completion.IsCompletedSuccessfully);
        Assert.True(peer.Completion.IsCompletedSuccessfully);
        workers.AssertDrained(full: 0, stopped: 2, faults: 1, discarded: 1);
    }
}
