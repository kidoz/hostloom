using BenchmarkDotNet.Running;

namespace HostLoom.Benchmarks;

internal static class Program
{
    public static async Task Main(string[] args)
    {
        if (args is ["--rate-limit-churn"])
        {
            await RateLimitChurn.RunAsync().ConfigureAwait(false);
            return;
        }
        if (args is ["--actor-overload"])
        {
            await ActorOverload.RunAsync().ConfigureAwait(false);
            return;
        }
        if (args is ["--actor-tell"])
        {
            await ActorTell.RunAsync().ConfigureAwait(false);
            return;
        }
        if (args is ["--actor-ask"])
        {
            await ActorAsk.RunAsync().ConfigureAwait(false);
            return;
        }
        if (args is ["--actor-startup", ..])
        {
            await ActorStartup.RunAsync(args).ConfigureAwait(false);
            return;
        }
        if (args is ["--actor-catalog"])
        {
            await ActorCatalogComparison.RunAsync().ConfigureAwait(false);
            return;
        }
        if (args is ["--actor-tracing"])
        {
            await ActorCatalogComparison.RunTracingAsync().ConfigureAwait(false);
            return;
        }
        if (args is ["--actor-trace-storage"])
        {
            await ActorTraceStorage.RunAsync().ConfigureAwait(false);
            return;
        }
        if (args is ["--actor-inbox"])
        {
            await ActorInboxPilot.RunAsync().ConfigureAwait(false);
            return;
        }
        if (args is ["--catalog-refresh"])
        {
            await CatalogRefreshPilot.RunAsync().ConfigureAwait(false);
            return;
        }
        if (args.Length > 0 && args[0] == "--catalog-replay")
        {
            await CatalogCapacityReplay.RunAsync(args).ConfigureAwait(false);
            return;
        }
        BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
    }
}
