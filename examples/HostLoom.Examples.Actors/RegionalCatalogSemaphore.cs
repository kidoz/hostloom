namespace HostLoom.Examples.Actors;

// A caller can abandon its reply while its admitted turn still owns the worker.
internal sealed class RegionalCatalogSemaphore : IAsyncDisposable
{
    private readonly Lock _admission = new();
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly TaskCompletionSource _drained = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private readonly RegionalCatalog _worker;
    private int _turns;
    private bool _closed;

    internal RegionalCatalogSemaphore(
        RegionalCatalog worker,
        TimeSpan timeout,
        TimeProvider clock,
        Action<Task>? observeTurn = null
    )
    {
        _worker = worker;
        Client = new(
            (request, budget) =>
            {
                lock (_admission)
                {
                    if (_closed)
                        return ValueTask.FromResult(new CatalogReply(CatalogStatus.Unavailable));
                    _turns++;
                }
                var turn = RunTurnAsync(request);
                observeTurn?.Invoke(turn);
                return new(turn.WaitAsync(budget, clock));
            },
            timeout,
            clock
        );
    }

    internal RegionalCatalogClient Client { get; }

    private async Task<CatalogReply> RunTurnAsync(CatalogRequest request)
    {
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            return await _worker
                .ReceiveAsync(request, CancellationToken.None)
                .ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
            lock (_admission)
            {
                _turns--;
                if (_closed && _turns == 0)
                    Finish();
            }
        }
    }

    public ValueTask DisposeAsync()
    {
        lock (_admission)
        {
            if (!_closed)
            {
                _closed = true;
                if (_turns == 0)
                    Finish();
            }
            return new(_drained.Task);
        }
    }

    private void Finish()
    {
        _gate.Dispose();
        _drained.SetResult();
    }
}
