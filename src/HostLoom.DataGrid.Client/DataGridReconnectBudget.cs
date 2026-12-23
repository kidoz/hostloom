namespace HostLoom.DataGrid.Client;

// The client's eight call slots bound this queue. Only the head waits on a
// refill timer, so a newer attempt cannot repeatedly steal the next token.
internal sealed class DataGridReconnectBudget(TimeProvider clock) : IDisposable
{
    private static readonly TimeSpan Interval = TimeSpan.FromMilliseconds(500);
    private readonly SemaphoreSlim _turn = new(1, 1);
    private long _last = clock.GetTimestamp();
    private TimeSpan _credit = Interval * 2;

    internal async Task WaitAsync(CancellationToken token)
    {
        await _turn.WaitAsync(token).ConfigureAwait(false);
        try
        {
            while (true)
            {
                token.ThrowIfCancellationRequested();
                var now = clock.GetTimestamp();
                var elapsed = clock.GetElapsedTime(_last, now);
                _last = now;
                var room = Interval * 2 - _credit;
                _credit += elapsed < room ? elapsed : room;
                if (_credit >= Interval)
                {
                    _credit -= Interval;
                    return;
                }
                // A fractional millisecond would otherwise round down to a zero delay.
                var delay = Interval - _credit;
                await Task.Delay(
                        delay < TimeSpan.FromMilliseconds(1) ? TimeSpan.FromMilliseconds(1) : delay,
                        clock,
                        token
                    )
                    .ConfigureAwait(false);
            }
        }
        finally
        {
            _turn.Release();
        }
    }

    public void Dispose() => _turn.Dispose();
}
