using HostLoom.Caching;
using HostLoom.DataGrid;
using HostLoom.DataGrid.Caching;
using HostLoom.DataGrid.Client;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace HostLoom.Tests;

public sealed class DataGridCachePressureTlsTests
{
    private static readonly int[] FallbackValues = [100, 100, 101, 101];

    [Fact(Timeout = 55000)]
    public async Task NamedProfilesShareCallBudgetAndRecoverAfterPollFailure()
    {
        Assert.SkipUnless(
            OperatingSystem.IsLinux(),
            "DataGrid cache pressure requires Linux TLS 1.3."
        );
        var token = TestContext.Current.CancellationToken;
        await using var fixture = new DataGridClientTlsTests.ClientCluster(
            memberCount: 1,
            allowChangeObservation: true
        );
        var leader = await fixture.Cluster.Leader(token);
        var history = new DataGridClientHistory();
        await using var client = fixture.Client(leader, history);
        var catalogClock = new DataGridCacheRecoveryTlsTests.PollClock();
        var inventoryClock = new DataGridCacheRecoveryTlsTests.PollClock();
        var catalogStore = new DataGridCacheStore(client, DataGridPeerFixture.Map, catalogClock);
        var inventoryStore = new DataGridCacheStore(
            client,
            DataGridPeerFixture.Map,
            inventoryClock
        );
        var services = new ServiceCollection();
        DataGridCacheConformanceTlsTests.AddProfile(
            services,
            catalogStore,
            "catalog",
            "catalog",
            local: true
        );
        DataGridCacheConformanceTlsTests.AddProfile(
            services,
            inventoryStore,
            "inventory",
            "inventory",
            local: true
        );
        await using var provider = services.BuildServiceProvider();
        var catalog = provider.GetRequiredKeyedService<ICache>("catalog");
        var inventory = provider.GetRequiredKeyedService<ICache>("inventory");
        await catalogClock.WaitUntilParkedAsync(token);
        await inventoryClock.WaitUntilParkedAsync(token);
        var entry = new CacheEntryOptions(TimeSpan.FromMinutes(5))
        {
            OnUnavailable = UnavailableBehavior.Throw,
        };
        await catalog.SetAsync("eu", 10, entry, token);
        await inventory.SetAsync("eu", 20, entry, token);
        await ExpectAsync(catalog, 10, CacheTier.L2, token);
        await ExpectAsync(inventory, 20, CacheTier.L2, token);
        await ExpectAsync(catalog, 10, CacheTier.L1, token);
        await ExpectAsync(inventory, 20, CacheTier.L1, token);

        var delayedPoll = PendingSignal();
        var refusedPoll = PendingSignal();
        var resumeDelayed = PendingSignal();
        var resumeCalls = PendingSignal();
        var polls = 0;
        var pressureStart = history.GetOperations().Count;
        fixture.Override = async (node, request, cancellation) =>
        {
            if (request.Kind == DataGridMessageKind.PollChanges)
            {
                if (Interlocked.Increment(ref polls) == 1)
                {
                    delayedPoll.TrySetResult();
                    await resumeDelayed.Task.WaitAsync(cancellation);
                }
                else
                {
                    refusedPoll.TrySetResult();
                    await resumeCalls.Task.WaitAsync(cancellation);
                    return Denied();
                }
            }
            await resumeCalls.Task.WaitAsync(cancellation);
            return await node.ExecuteAsync(DataGridPeerFixture.Principal, request, cancellation);
        };
        try
        {
            catalogClock.AdvanceToNextPoll();
            await delayedPoll.Task.WaitAsync(token);
            inventoryClock.AdvanceToNextPoll();
            await refusedPoll.Task.WaitAsync(token);
            var reads = new[]
            {
                catalog.TryGetAsync<int>("ap", token).AsTask(),
                catalog.TryGetAsync<int>("ca", token).AsTask(),
                inventory.TryGetAsync<int>("ap", token).AsTask(),
                inventory.TryGetAsync<int>("ca", token).AsTask(),
            };
            var writes = new[]
            {
                catalog.SetIfAbsentAsync("us", 11, entry, token).AsTask(),
                inventory.SetIfAbsentAsync("us", 21, entry, token).AsTask(),
            };
            var inFlight = history.GetOperations().Skip(pressureStart).ToArray();
            Assert.Equal(8, inFlight.Length);
            Assert.All(inFlight, item => Assert.Null(item.Outcome));
            Assert.Equal(
                CacheLookup.Miss<int>(degraded: true),
                await catalog.TryGetAsync<int>("gb", token)
            );
            var overflow = Assert.IsType<DataGridClientOutcome>(
                history.GetOperations()[^1].Outcome
            );
            Assert.Equal(DataGridClientFailureCode.CapacityExceeded, overflow.Reply.Failure!.Code);
            Assert.False(overflow.MayHaveBeenAdmitted);
            Assert.Empty(overflow.Attempts);

            resumeCalls.TrySetResult();
            Assert.All(
                await Task.WhenAll(reads).WaitAsync(token),
                read => Assert.Equal(CacheLookup.Miss<int>(), read)
            );
            Assert.All(
                await Task.WhenAll(writes).WaitAsync(token),
                written => Assert.True(written)
            );
            await catalogClock.WaitUntilParkedAsync(token);
            await inventoryClock.WaitUntilParkedAsync(token);
        }
        finally
        {
            resumeCalls.TrySetResult();
            resumeDelayed.TrySetResult();
            fixture.Override = null;
        }

        var pressure = history.GetOperations().Skip(pressureStart).Take(8).ToArray();
        var timeout = Assert.IsType<DataGridClientOutcome>(pressure[0].Outcome);
        Assert.Equal(DataGridClientFailureCode.QuorumUnavailable, timeout.Reply.Failure!.Code);
        Assert.True(timeout.MayHaveBeenAdmitted);
        Assert.Null(Assert.Single(timeout.Attempts).Reply);
        var denied = Assert.IsType<DataGridClientOutcome>(pressure[1].Outcome);
        Assert.Equal(DataGridClientFailureCode.Unauthorized, denied.Reply.Failure!.Code);
        Assert.False(denied.MayHaveBeenAdmitted);
        Assert.NotNull(Assert.Single(denied.Attempts).Reply);
        Assert.All(pressure.Skip(2), item => Assert.Single(item.Outcome!.Attempts));

        // A live read can still serve each profile while its poll worker is suspended.
        for (var read = 0; read < 2; read++)
        {
            await ExpectAsync(catalog, 10, CacheTier.L2, token);
            await ExpectAsync(inventory, 20, CacheTier.L2, token);
        }

        fixture.Override = static (_, _, _) => Task.FromResult(Denied());
        var fallbackStart = history.GetOperations().Count;
        await AssertBoundedFallbackAsync(catalog, inventory, entry, token);
        var fallback = history.GetOperations().Skip(fallbackStart).ToArray();
        Assert.Equal(16, fallback.Length);
        Assert.Equal(8, fallback.Count(item => item.Request.Kind == DataGridMessageKind.Read));
        Assert.Equal(
            4,
            fallback.Count(item => item.Request.Mutation?.Kind == DataGridMutationKind.PutIfAbsent)
        );
        Assert.Equal(
            4,
            fallback.Count(item => item.Request.Mutation?.Kind == DataGridMutationKind.Put)
        );
        Assert.All(
            fallback,
            item =>
            {
                Assert.Equal(
                    DataGridClientFailureCode.Unauthorized,
                    item.Outcome!.Reply.Failure!.Code
                );
                Assert.Single(item.Outcome.Attempts);
            }
        );
        fixture.Override = null;

        var recoveryStart = history.GetOperations().Count;
        catalogClock.AdvanceToNextPoll();
        inventoryClock.AdvanceToNextPoll();
        await catalogClock.WaitUntilParkedAsync(token);
        await inventoryClock.WaitUntilParkedAsync(token);
        var recovered = history.GetOperations().Skip(recoveryStart).ToArray();
        Assert.Equal(2, recovered.Length);
        Assert.All(
            recovered,
            item =>
            {
                Assert.Equal(DataGridMessageKind.PollChanges, item.Request.Kind);
                Assert.Null(item.Request.ChangeCursor);
                Assert.NotNull(item.Outcome!.Reply.ChangePage);
            }
        );
        await ExpectAsync(catalog, 10, CacheTier.L2, token);
        await ExpectAsync(inventory, 20, CacheTier.L2, token);
        await ExpectAsync(catalog, 10, CacheTier.L1, token);
        await ExpectAsync(inventory, 20, CacheTier.L1, token);
        Assert.Equal(CacheLookup.Miss<int>(), await catalog.TryGetAsync<int>("gb", token));
        Assert.Equal(CacheLookup.Miss<int>(), await inventory.TryGetAsync<int>("gb", token));

        var activePoll = PendingSignal();
        var releasePoll = PendingSignal();
        fixture.Override = async (node, request, cancellation) =>
        {
            if (request.Kind == DataGridMessageKind.PollChanges)
            {
                activePoll.TrySetResult();
                await releasePoll.Task.WaitAsync(cancellation);
            }
            return await node.ExecuteAsync(DataGridPeerFixture.Principal, request, cancellation);
        };
        var stopping = history.GetOperations().Count;
        try
        {
            catalogClock.AdvanceToNextPoll();
            await activePoll.Task.WaitAsync(token);
            await provider.DisposeAsync().AsTask().WaitAsync(token);
        }
        finally
        {
            releasePoll.TrySetResult();
            fixture.Override = null;
        }
        var ended = Assert.IsType<DataGridClientOutcome>(
            Assert.Single(history.GetOperations().Skip(stopping)).Outcome
        );
        Assert.Equal(DataGridClientFailureCode.QuorumUnavailable, ended.Reply.Failure!.Code);
        Assert.Single(ended.Attempts);
        catalogClock.DiscardParkedPoll();
        inventoryClock.DiscardParkedPoll();
        await using var resumedCatalog = catalogStore.SubscribeCommitted(_ => { });
        await using var resumedInventory = inventoryStore.SubscribeCommitted(_ => { });
        await catalogClock.WaitUntilParkedAsync(token);
        await inventoryClock.WaitUntilParkedAsync(token);
        Assert.NotNull(await catalogStore.GetAsync("catalog:cache:data-v2::eu", token));
        fixture.AssertHealthy();
    }

    private static async Task AssertBoundedFallbackAsync(
        ICache catalog,
        ICache inventory,
        CacheEntryOptions entry,
        CancellationToken token
    )
    {
        var started = PendingSignal();
        var release = PendingSignal();
        var active = new int[2];
        var calls = new int[2];
        var firstFactories = 0;
        var values = new[]
        {
            catalog
                .GetOrCreateAsync("gb", cancellation => ProduceAsync(0, cancellation), entry, token)
                .AsTask(),
            catalog
                .GetOrCreateAsync("gb", cancellation => ProduceAsync(0, cancellation), entry, token)
                .AsTask(),
            inventory
                .GetOrCreateAsync("gb", cancellation => ProduceAsync(1, cancellation), entry, token)
                .AsTask(),
            inventory
                .GetOrCreateAsync("gb", cancellation => ProduceAsync(1, cancellation), entry, token)
                .AsTask(),
        };
        try
        {
            await started.Task.WaitAsync(token);
            Assert.Equal((1, 1), (calls[0], calls[1]));
            release.TrySetResult();
            Assert.Equal(FallbackValues, await Task.WhenAll(values).WaitAsync(token));
            Assert.Equal((2, 2), (calls[0], calls[1]));
        }
        finally
        {
            release.TrySetResult();
        }

        async ValueTask<int> ProduceAsync(int profile, CancellationToken cancellation)
        {
            Assert.Equal(1, Interlocked.Increment(ref active[profile]));
            if (
                Interlocked.Increment(ref calls[profile]) == 1
                && Interlocked.Increment(ref firstFactories) == 2
            )
                started.TrySetResult();
            try
            {
                await release.Task.WaitAsync(cancellation);
                return 100 + profile;
            }
            finally
            {
                Interlocked.Decrement(ref active[profile]);
            }
        }
    }

    private static async Task ExpectAsync(
        ICache cache,
        int value,
        CacheTier tier,
        CancellationToken token
    ) => Assert.Equal(CacheLookup.Hit(value, tier), await cache.TryGetAsync<int>("eu", token));

    private static TaskCompletionSource PendingSignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static DataGridClientReply Denied() =>
        DataGridClientReply.Failed(new(DataGridClientFailureCode.Unauthorized, false));
}
