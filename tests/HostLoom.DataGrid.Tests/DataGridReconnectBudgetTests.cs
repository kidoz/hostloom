using HostLoom.DataGrid.Client;
using Xunit;

namespace HostLoom.Tests;

public sealed class DataGridReconnectBudgetTests
{
    [Fact(Timeout = 15000)]
    public async Task Refill_serves_waiting_attempts_before_new_arrivals()
    {
        var clock = new TestClock();
        using var budget = new DataGridReconnectBudget(clock);
        var token = TestContext.Current.CancellationToken;
        await budget.WaitAsync(token);
        await budget.WaitAsync(token);
        var pending = Enumerable.Range(0, 8).Select(_ => budget.WaitAsync(token)).ToList();
        var interval = TimeSpan.FromMilliseconds(500);
        for (var index = 0; index < 8; index++)
        {
            await TestWait.WaitUntilAsync(() => clock.PendingTimers == 1);
            clock.Advance(interval);
            await pending[index].WaitAsync(token);
            Assert.All(pending.Skip(index + 1), call => Assert.False(call.IsCompleted));
        }
        Assert.Equal(0, clock.PendingTimers);
    }

    [Theory(Timeout = 15000)]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Cancellation_at_the_head_or_in_the_queue_does_not_spend_credit(bool head)
    {
        var clock = new TestClock();
        using var budget = new DataGridReconnectBudget(clock);
        var token = TestContext.Current.CancellationToken;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
        await budget.WaitAsync(token);
        await budget.WaitAsync(token);
        var first = budget.WaitAsync(head ? stop.Token : token);
        var second = budget.WaitAsync(head ? token : stop.Token);
        clock.Advance(TimeSpan.FromMilliseconds(250));
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => head ? first : second);
        var survivor = head ? second : first;
        await TestWait.WaitUntilAsync(() =>
            clock.PendingTimersDueAt(DateTimeOffset.UnixEpoch.AddMilliseconds(500)) == 1
        );
        Assert.False(survivor.IsCompleted);
        clock.Advance(TimeSpan.FromMilliseconds(250));
        await survivor.WaitAsync(token);
        Assert.Equal(0, clock.PendingTimers);
    }
}
