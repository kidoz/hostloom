using HostLoom.Actors;
using HostLoom.Examples.Actors;

namespace HostLoom.Benchmarks;

// The experiment owns a fixed set of regions. It joins outstanding work before disposing the gates.
internal sealed class CatalogRefreshWorkers : IAsyncDisposable
{
    private readonly ActorSystem? _system;
    private readonly List<RegionalCatalogSemaphore> _baselines = [];
    private readonly Dictionary<string, RegionalCatalogClient> _clients = new(
        StringComparer.Ordinal
    );

    internal CatalogRefreshWorkers(
        string[] regions,
        bool actors,
        LoadCatalog source,
        TimeSpan timeout,
        TimeProvider clock,
        int mailboxCapacity = 32,
        Action<Task>? observeSemaphoreTurn = null
    )
    {
        if (actors)
            _system = new ActorSystem(regions.Length, mailboxCapacity, timeout, clock);
        foreach (var region in regions)
        {
            if (_system is not null)
            {
                _clients.Add(
                    region,
                    RegionalCatalogClient.Spawn(_system, region, source, timeout, clock)
                );
            }
            else
            {
                var baseline = new RegionalCatalogSemaphore(
                    new RegionalCatalog(region, source),
                    timeout,
                    clock,
                    observeSemaphoreTurn
                );
                _baselines.Add(baseline);
                _clients.Add(region, baseline.Client);
            }
        }
    }

    internal RegionalCatalogClient this[string region] => _clients[region];

    public async ValueTask DisposeAsync()
    {
        if (_system is not null)
            await _system.DisposeAsync().ConfigureAwait(false);
        foreach (var baseline in _baselines)
            await baseline.DisposeAsync().ConfigureAwait(false);
    }
}
