using HostLoom.Actors;
using HostLoom.Actors.DependencyInjection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var budget = TimeSpan.FromSeconds(10);
using var deadline = new CancellationTokenSource(budget);
var token = deadline.Token;
var cleanup = new CleanupProbe(token);
var builder = Host.CreateApplicationBuilder(args);

// Unhealthy readiness before startup and during shutdown is expected.
builder.Logging.ClearProviders();
builder.Services.AddSingleton(cleanup).AddScoped<CatalogCounter>();
builder.Services.AddLocalActorSystem(1, 1, budget).AddLocalActor<int, int, CatalogActor>();
builder.Services.AddHealthChecks().AddLocalActorReadiness();

int total;
using (var host = builder.Build())
{
    var health = host.Services.GetRequiredService<HealthCheckService>();
    var sender = host.Services.GetRequiredService<IActorRef<int, int>>();
    await VerifyAsync(health, "notStarted", HealthStatus.Unhealthy, token).ConfigureAwait(false);
    Task stopped;
    try
    {
        await host.StartAsync(token).ConfigureAwait(false);
        await VerifyAsync(health, "ready", HealthStatus.Healthy, token).ConfigureAwait(false);
        var first = await sender.AskAsync(3, budget, token).ConfigureAwait(false);
        total = await sender.AskAsync(4, budget, token).ConfigureAwait(false);
        if (first != 3 || total != 7 || cleanup.Started.Task.IsCompleted)
            throw new InvalidOperationException("The scoped counter did not survive both asks.");

        // Keep the scope alive long enough to inspect shutdown without a timing race.
        stopped = host.StopAsync(token);
        await cleanup.Started.Task.WaitAsync(token).ConfigureAwait(false);
        if (sender.TryTell(4) != ActorAdmission.Stopped)
            throw new InvalidOperationException("The actor accepted work during cleanup.");
        await VerifyAsync(health, "stopping", HealthStatus.Unhealthy, token).ConfigureAwait(false);
        if (stopped.IsCompleted)
            throw new InvalidOperationException("Host shutdown skipped pending scope cleanup.");
    }
    finally
    {
        cleanup.Release.TrySetResult();
    }

    await stopped.ConfigureAwait(false);
    if (cleanup.Disposals != 1 || sender.TryTell(5) != ActorAdmission.Stopped)
        throw new InvalidOperationException("Host shutdown left the actor or its scope active.");
    await VerifyAsync(health, "stopped", HealthStatus.Unhealthy, token).ConfigureAwait(false);
}

if (cleanup.Disposals != 1)
    throw new InvalidOperationException("Host disposal repeated scope cleanup.");
Console.WriteLine(
    $"Hosted actor verified. The scoped counter reached {total} and was disposed once."
);

static async Task VerifyAsync(
    HealthCheckService health,
    string state,
    HealthStatus expected,
    CancellationToken token
)
{
    var report = await health
        .CheckHealthAsync(r => r.Tags.Contains("ready"), token)
        .ConfigureAwait(false);
    var entry = report.Entries["hostloom-actors-ready"];
    if (entry.Status != expected || entry.Data["registered"] is not 1 || entry.Data[state] is not 1)
        throw new InvalidOperationException($"Expected one hosted actor in state {state}.");
}

sealed class CatalogActor(CatalogCounter counter) : IActor<int, int>
{
    public ValueTask<int> ReceiveAsync(int observed, CancellationToken stopping) =>
        ValueTask.FromResult(counter.Add(observed));
}

sealed class CatalogCounter(CleanupProbe cleanup) : IAsyncDisposable
{
    private int _items;

    public int Add(int observed) => _items += observed;

    public ValueTask DisposeAsync() => cleanup.ObserveAsync();
}

sealed class CleanupProbe(CancellationToken token)
{
    private int _disposals;

    public TaskCompletionSource Started { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource Release { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public int Disposals => Volatile.Read(ref _disposals);

    public async ValueTask ObserveAsync()
    {
        Started.TrySetResult();
        await Release.Task.WaitAsync(token).ConfigureAwait(false);
        Interlocked.Increment(ref _disposals);
    }
}
