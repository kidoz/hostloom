using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

public sealed partial class WorkerMonitorDispatchTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task HandledSendFailureSuppressesTheSameSnapshotAndAllowsANewerChange(
        bool useActors
    )
    {
        var schedule = await ReadScheduleAsync();
        var changes = schedule.Changes.Where(c => c.Worker == "w2").ToArray();
        var run = new Dispatch();
        var delivered = new List<Change>();
        var failed = new TaskCompletionSource<Change>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        await using var workers = new Workers(useActors, capacity: 2);
        var handler = new ActorTestProbe<Change, bool>(
            4,
            Bound,
            change =>
            {
                try
                {
                    if (change == changes[2])
                        throw new IOException();
                    delivered.Add(change);
                    return true;
                }
                catch (IOException)
                {
                    failed.SetResult(change);
                    return false;
                }
            }
        );
        var worker = workers.Start(handler);
        void Scan(int index)
        {
            var tick = schedule.TicksUs[index];
            run.Observe(tick, changes.Last(c => c.SourceUs <= tick), worker.Offer);
        }

        try
        {
            Scan(0);
            await handler.WaitForFirstEntryAsync(Token);
            Scan(1);
            Scan(2);
        }
        finally
        {
            handler.Release();
        }
        Assert.Equal(changes[2], await failed.Task.WaitAsync(Bound, Token));
        Scan(3); // Still s3, now known to have failed.
        Scan(4);
        Scan(5);
        await workers.StopAsync().WaitAsync(Bound, Token);

        Assert.True(worker.Completion.IsCompletedSuccessfully);
        Assert.Equal(["s1", "s2", "s3", "s3", "s4", "s4"], run.SecondSnapshots);
        Assert.Equal(changes, run.Accepted.Select(o => o.Change));
        Assert.Empty(run.Refused);
        Assert.Equal(changes, handler.Entries);
        Assert.Equal([changes[0], changes[1], changes[3]], delivered);
        workers.AssertDrained(full: 0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task UnexpectedFaultClosesOnlyTheFailedWorkerAndDiscardsItsQueue(bool useActors)
    {
        var schedule = await ReadScheduleAsync();
        var changes = schedule.Changes.Where(c => c.Worker == "w2").ToArray();
        await using var workers = new Workers(useActors, capacity: 2);
        var cause = new InvalidOperationException();
        var handler = new ActorTestProbe<Change, bool>(2, Bound, _ => throw cause);
        var worker = workers.Start(handler);
        var completed = new TaskCompletionSource<Change>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var peerHandler = new ActorTestProbe<Change, bool>(1, Bound, completed.TrySetResult);
        peerHandler.Release();
        var peer = workers.Start(peerHandler);

        try
        {
            Assert.Equal(ActorAdmission.Accepted, worker.Offer(changes[0]));
            await handler.WaitForFirstEntryAsync(Token);
            Assert.Equal(ActorAdmission.Accepted, worker.Offer(changes[1]));
            Assert.Equal(1, workers.Queued);
            Assert.False(worker.Completion.IsCompleted);
        }
        finally
        {
            handler.Release();
        }

        Assert.Same(cause, await workers.ObserveFailureAsync(worker, changes[1]));
        Assert.Equal(0, workers.Queued);
        Assert.Equal(ActorAdmission.Stopped, worker.Offer(changes[2]));
        Assert.Equal([changes[0]], handler.Entries);
        var other = schedule.Changes.Single(c => c.Worker == "w1");
        Assert.Equal(ActorAdmission.Accepted, peer.Offer(other));
        Assert.Equal(other, await completed.Task.WaitAsync(Bound, Token));
        await workers.StopAsync().WaitAsync(Bound, Token);
        Assert.True(peer.Completion.IsCompletedSuccessfully);
        workers.AssertDrained(full: 0, stopped: 1, faults: 1, discarded: 1);
    }

    [Fact]
    public async Task ChannelWithoutOwnerCleanupAcceptsWritesAfterItsReaderFaults()
    {
        var changes = (await ReadScheduleAsync()).Changes.Where(c => c.Worker == "w2").ToArray();
        var queue = CreateQueue(2);
        var cause = new InvalidOperationException();
        var handler = new ActorTestProbe<Change, bool>(2, Bound, _ => throw cause);
        var consumer = ReadChangesAsync(queue.Reader, handler);
        try
        {
            Assert.True(queue.Writer.TryWrite(changes[0]));
            await handler.WaitForFirstEntryAsync(Token);
            Assert.True(queue.Writer.TryWrite(changes[1]));
            handler.Release();
            Assert.Same(
                cause,
                await Assert
                    .ThrowsAsync<InvalidOperationException>(() => consumer)
                    .WaitAsync(Bound, Token)
            );

            // The consumer task has exited. The channel still has one free place.
            Assert.True(queue.Writer.TryWrite(changes[2]));
            Assert.Equal([changes[0]], handler.Entries);
        }
        finally
        {
            handler.Release();
            queue.Writer.TryComplete();
        }
        var stranded = new List<Change>();
        await foreach (var change in queue.Reader.ReadAllAsync(Token))
            stranded.Add(change);
        Assert.Equal(changes[1..3], stranded);
    }
}
