using HostLoom.Actors;
using Xunit;

namespace HostLoom.Tests;

public sealed class ActorTestKitTests
{
    private static readonly TimeSpan Bound = ActorTestKit.WaitBound;
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    [Fact]
    public async Task AdvancingOneSystemExpiresOnlyItsAskAndLeavesBothTurnsHeld()
    {
        await using var first = new ActorTestKit(1, 1, Bound);
        await using var second = new ActorTestKit(1, 1, Bound);
        var (a, left) = first.SpawnProbe<int, int>(1, x => x);
        var (b, right) = second.SpawnProbe<int, int>(1, x => x);
        var budget = TimeSpan.FromDays(1);
        var expires = a.Ref.AskAsync(1, budget, Token).AsTask();
        var live = b.Ref.AskAsync(2, budget, Token).AsTask();
        try
        {
            await Task.WhenAll(
                left.WaitForFirstEntryAsync(Token),
                right.WaitForFirstEntryAsync(Token)
            );
            first.AdvanceTime(budget);
            await Assert.ThrowsAsync<TimeoutException>(() => expires).WaitAsync(Bound, Token);
            Assert.False(live.IsCompleted);
            Assert.Equal(1, first.System.Snapshot.Executing);
            Assert.Equal(1, second.System.Snapshot.Executing);
            Assert.Equal(0, first.Clock.PendingTimers);
            Assert.Equal(1, second.Clock.PendingTimers);
        }
        finally
        {
            left.Release();
            right.Release();
        }
        Assert.Equal(2, await live.WaitAsync(Bound, Token));
        await Task.WhenAll(a.StopAsync(Token), b.StopAsync(Token)).WaitAsync(Bound, Token);
        Assert.Equal(0, second.Clock.PendingTimers);
    }

    [Fact]
    public async Task EntryObserversShareDeliveryAndCancelIndependently()
    {
        await using var kit = new ActorTestKit(1, 2, Bound);
        var (owner, probe) = kit.SpawnProbe<string, int>(3, s => s.Length);
        using var cancel = new CancellationTokenSource();
        var abandoned = probe.WaitForEntryAsync(1, cancel.Token);
        var second = probe.WaitForEntryAsync(1, Token);
        var third = probe.WaitForEntryAsync(2, Token);
        try
        {
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell("books"));
            await probe.WaitForFirstEntryAsync(Token);
            Assert.Equal("books", await probe.WaitForEntryAsync(0, Token));
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell("music"));
            Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell("office"));
            await cancel.CancelAsync();
            var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => abandoned);
            Assert.Equal(cancel.Token, error.CancellationToken);
            Assert.False(second.IsCompleted);
            Assert.False(third.IsCompleted);
        }
        finally
        {
            probe.Release();
        }
        Assert.Equal("music", await second);
        Assert.Equal("office", await third);
        Assert.Equal("music", await probe.WaitForEntryAsync(1, Token));
        await owner.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.Equal(["books", "music", "office"], probe.Entries);
    }

    [Fact]
    public async Task InvalidExpectationsFailBeforeSendingOrWaiting()
    {
        await using var kit = new ActorTestKit(1, 1, Bound);
        var (owner, probe) = kit.SpawnProbe<int, int>(1, x => x);
        probe.Release();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            probe.WaitForEntryAsync(-1, Token)
        );
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            probe.WaitForEntryAsync(1, Token)
        );
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            owner.Ref.ExpectTellRefused(1, ActorAdmission.Accepted)
        );
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            owner.Ref.ExpectAskRefusedAsync(2, ActorAdmission.Accepted, Token)
        );
        await owner.StopAsync(Token).WaitAsync(Bound, Token);
        Assert.Empty(probe.Entries);
    }

    private sealed class CleanupWorker(Func<ValueTask> cleanup) : IActor<int, int>, IAsyncDisposable
    {
        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping) =>
            ValueTask.FromResult(message);

        public ValueTask DisposeAsync() => cleanup();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TerminationIsPassiveAndWaitsForCleanupAndRelease(bool fail)
    {
        await using var kit = new ActorTestKit(1, 1, Bound);
        var entered = Signal();
        var release = Signal();
        var cleaned = false;
        var failure = new TimeoutException("Cleanup failed.");
        var owner = kit.System.Spawn<int, int>(() =>
            new CleanupWorker(async () =>
            {
                entered.SetResult();
                await release.Task.WaitAsync(Bound, Token);
                cleaned = true;
                if (fail)
                    throw failure;
            })
        );

        using var cancel = new CancellationTokenSource();
        var abandoned = owner.ExpectTerminatedAsync(cancel.Token);
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => abandoned);
        Assert.True(owner.IsAdmissionOpen);
        async Task ObserveTerminationAsync()
        {
            if (fail)
                Assert.Same(failure, await owner.ExpectFaultedAsync(Token));
            else
                await owner.ExpectTerminatedAsync(Token);
        }

        var terminated = ObserveTerminationAsync();
        Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(1));
        var stop = owner.StopAsync(Token);
        try
        {
            await entered.Task.WaitAsync(Bound, Token);
            Assert.False(cleaned);
            Assert.False(terminated.IsCompleted);
            Assert.Equal(1, kit.System.Snapshot.Actors);
            owner.Ref.ExpectTellRefused(2, ActorAdmission.Stopped);
            await owner.Ref.ExpectAskRefusedAsync(3, ActorAdmission.Stopped, Token);
        }
        finally
        {
            release.TrySetResult();
        }
        await terminated;
        Assert.True(cleaned);
        Assert.Equal(0, kit.System.Snapshot.Actors);
        if (fail)
            Assert.Same(
                failure,
                await Assert.ThrowsAsync<TimeoutException>(() => stop).WaitAsync(Bound, Token)
            );
        else
            await stop.WaitAsync(Bound, Token);
    }
}
