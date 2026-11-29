using System.Collections.Immutable;
using System.Globalization;
using HostLoom.Actors;

namespace HostLoom.Examples.Actors;

internal static class CatalogRecoveryExample
{
    internal static async Task<int> RunAsync(string directory)
    {
        async ValueTask<int> CurrentAsync(string region, CancellationToken token)
        {
            var text = await File.ReadAllTextAsync(
                    Path.Combine(directory, $"{region}.current"),
                    token
                )
                .ConfigureAwait(false);
            return int.Parse(text.Trim(), CultureInfo.InvariantCulture);
        }

        async ValueTask<ImmutableArray<string>> LoadAsync(
            string region,
            int version,
            CancellationToken token
        )
        {
            var name = FormattableString.Invariant($"{region}-{version}.txt");
            return
            [
                .. await File.ReadAllLinesAsync(Path.Combine(directory, name), token)
                    .ConfigureAwait(false),
            ];
        }

        var budget = TimeSpan.FromSeconds(5);
        var system = new ActorSystem(1, 16, budget);
        await using var owned = system.ConfigureAwait(false);
        using var actorStopping = new CancellationTokenSource();
        using var stopping = new CancellationTokenSource();
        var owner = new RegionalCatalogOwner(
            system,
            "eu",
            CurrentAsync,
            LoadAsync,
            budget,
            TimeProvider.System
        );
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lifetime = owner.RunAsync(_ => ready.TrySetResult(), actorStopping.Token);
        async Task PrintAsync(CatalogRequest request)
        {
            try
            {
                var reply = await owner.SendAsync(request, budget).ConfigureAwait(false);
                if (reply is { Status: CatalogStatus.Published, Snapshot: { } snapshot })
                    Console.WriteLine(
                        FormattableString.Invariant(
                            $"{snapshot.Region} {snapshot.Version} {string.Join(", ", snapshot.Items)}"
                        )
                    );
                else
                    Console.WriteLine(reply.Status);
            }
            catch (Exception error) when (error is ActorFaultException or TimeoutException)
            {
                Console.WriteLine(error.Message);
            }
        }

        try
        {
            if (await Task.WhenAny(ready.Task, lifetime).ConfigureAwait(false) == lifetime)
                return 1;
            await PrintAsync(CatalogRequest.Read).ConfigureAwait(false);
            while (await Console.In.ReadLineAsync().ConfigureAwait(false) is { } command)
            {
                switch (command)
                {
                    case "ready":
                        Console.WriteLine(owner.ServingBackend);
                        break;
                    case "metrics":
                        RegionalCatalogMetrics.Write(Console.Out);
                        break;
                    case "rollback":
                        if (owner.ServingBackend != CatalogBackend.Semaphore)
                        {
                            await actorStopping.CancelAsync().ConfigureAwait(false);
                            await JoinForRollbackAsync(lifetime, budget).ConfigureAwait(false);
                            ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
                            lifetime = owner.RunBaselineAsync(
                                () => ready.TrySetResult(),
                                stopping.Token
                            );
                            await Task.WhenAny(ready.Task, lifetime).ConfigureAwait(false);
                            if (lifetime.IsFaulted)
                            {
                                await Console
                                    .Error.WriteLineAsync(
                                        lifetime.Exception.GetBaseException().Message
                                    )
                                    .ConfigureAwait(false);
                                lifetime = Task.CompletedTask;
                            }
                        }
                        await PrintAsync(CatalogRequest.Read).ConfigureAwait(false);
                        break;
                    case "read":
                        await PrintAsync(CatalogRequest.Read).ConfigureAwait(false);
                        break;
                    case "refresh":
                        if (owner.ServingBackend == CatalogBackend.Unavailable)
                        {
                            Console.WriteLine(CatalogStatus.Unavailable);
                            break;
                        }
                        var version = await CurrentAsync("eu", stopping.Token)
                            .ConfigureAwait(false);
                        await PrintAsync(CatalogRequest.Refresh(version)).ConfigureAwait(false);
                        break;
                    default:
                        return 1;
                }
            }
            return 0;
        }
        finally
        {
            await actorStopping.CancelAsync().ConfigureAwait(false);
            await stopping.CancelAsync().ConfigureAwait(false);
            await lifetime.ConfigureAwait(false);
        }
    }

    private static async Task JoinForRollbackAsync(Task previous, TimeSpan budget)
    {
        // A terminated owner may have reported a source failure. Its claim is already released.
        await previous.WaitAsync(budget).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (!previous.IsCompleted)
        {
            await Console
                .Error.WriteLineAsync(
                    FormattableString.Invariant(
                        $"Catalog drain exceeded {budget.TotalSeconds} seconds. Waiting for cleanup."
                    )
                )
                .ConfigureAwait(false);
            await previous.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
        if (previous.IsFaulted)
            await Console
                .Error.WriteLineAsync(previous.Exception.GetBaseException().Message)
                .ConfigureAwait(false);
    }
}
