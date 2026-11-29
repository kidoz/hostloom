using HostLoom.Actors;

namespace HostLoom.Examples.Actors;

internal enum CatalogBackend
{
    Unavailable,
    Actor,
    Semaphore,
}

internal sealed class RegionalCatalogOwner(
    ActorSystem system,
    string region,
    Func<string, CancellationToken, ValueTask<int>> currentVersion,
    LoadCatalog load,
    TimeSpan operationTimeout,
    TimeProvider clock
)
{
    private sealed record Route(
        RegionalCatalogClient Client,
        ActorHandle<CatalogRequest, CatalogReply>? Actor,
        CancellationToken Stopping
    )
    {
        internal bool IsOpen =>
            !Stopping.IsCancellationRequested && (Actor?.IsAdmissionOpen ?? true);
    }

    private Route? _route;
    private int _running;

    internal CatalogBackend ServingBackend =>
        Volatile.Read(ref _route) switch
        {
            { IsOpen: true, Actor: null } => CatalogBackend.Semaphore,
            { IsOpen: true } => CatalogBackend.Actor,
            _ => CatalogBackend.Unavailable,
        };

    internal ValueTask<CatalogReply> SendAsync(CatalogRequest request, TimeSpan timeout) =>
        Volatile.Read(ref _route) is { IsOpen: true } route
            ? route.Client.SendAsync(request, timeout)
            : ValueTask.FromResult(new CatalogReply(CatalogStatus.Unavailable));

    private void ClaimRegion()
    {
        if (Interlocked.CompareExchange(ref _running, 1, 0) != 0)
            throw new InvalidOperationException("This region already has an owner running.");
    }

    // A failed rebuild ends this run. The host can explicitly retry once the source is healthy.
    internal async Task RunAsync(
        Action<ActorHandle<CatalogRequest, CatalogReply>> ready,
        CancellationToken stopping
    )
    {
        ClaimRegion();
        try
        {
            while (!stopping.IsCancellationRequested)
            {
                var handle = await system
                    .SpawnAsync<CatalogRequest, CatalogReply>(async () =>
                        await RestoreAsync(stopping).ConfigureAwait(false)
                    )
                    .ConfigureAwait(false);

                using var registration = stopping.Register(() =>
                    _ = handle.StopAsync(CancellationToken.None)
                );
                try
                {
                    if (!stopping.IsCancellationRequested)
                    {
                        Volatile.Write(
                            ref _route,
                            new(
                                RegionalCatalogClient.FromReference(
                                    handle.Ref,
                                    operationTimeout,
                                    clock
                                ),
                                handle,
                                stopping
                            )
                        );
                        ready(handle);
                    }
                    try
                    {
                        await handle.Completion.ConfigureAwait(false);
                        return;
                    }
                    catch (ActorFaultException)
                    {
                        // Completion releases the old population slot before the next rebuild.
                    }
                }
                finally
                {
                    Volatile.Write(ref _route, null);
                    if (!handle.Completion.IsCompleted)
                        await handle.StopAsync(CancellationToken.None).ConfigureAwait(false);
                }
            }
        }
        finally
        {
            Volatile.Write(ref _running, 0);
        }
    }

    // The same claim covers construction, service and the final admitted turn for either backend.
    internal async Task RunBaselineAsync(Action ready, CancellationToken stopping)
    {
        ClaimRegion();
        try
        {
            var worker = await RestoreAsync(stopping).ConfigureAwait(false);
            var baseline = new RegionalCatalogSemaphore(worker, operationTimeout, clock);
            await using var owned = baseline.ConfigureAwait(false);
            var stop = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var registration = stopping.Register(() => stop.TrySetResult());
            stopping.ThrowIfCancellationRequested();
            Volatile.Write(ref _route, new(baseline.Client, null, stopping));
            try
            {
                ready();
                await stop.Task.ConfigureAwait(false);
            }
            finally
            {
                Volatile.Write(ref _route, null);
            }
        }
        finally
        {
            Volatile.Write(ref _running, 0);
        }
    }

    private async ValueTask<RegionalCatalog> RestoreAsync(CancellationToken stopping)
    {
        var version = await currentVersion(region, stopping).ConfigureAwait(false);
        if (version < 1)
            throw new InvalidDataException("The catalog version must be positive.");
        var items = await load(region, version, stopping).ConfigureAwait(false);
        stopping.ThrowIfCancellationRequested();
        return new RegionalCatalog(new CatalogSnapshot(region, version, items), load);
    }
}
