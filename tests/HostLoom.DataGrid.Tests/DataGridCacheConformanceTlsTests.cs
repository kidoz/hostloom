using System.Text.Json.Serialization;
using HostLoom.Caching;
using HostLoom.Caching.DependencyInjection;
using HostLoom.Caching.Testing;
using HostLoom.Conformance;
using HostLoom.DataGrid;
using HostLoom.DataGrid.Caching;
using HostLoom.DataGrid.Client;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace HostLoom.Tests;

public sealed class DataGridCacheConformanceTlsTests
{
    private const string Profile = "catalog";
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(5);

    [Theory(Timeout = 40000)]
    [InlineData(
        false,
        nameof(CacheConformance.ValueTypes_CachedZeroFalseAndDefaultStruct_AreFound)
    )]
    [InlineData(true, nameof(CacheConformance.ValueTypes_CachedZeroFalseAndDefaultStruct_AreFound))]
    [InlineData(false, nameof(CacheConformance.NullOrNonPositiveExpiration_IsNotStored))]
    [InlineData(true, nameof(CacheConformance.NullOrNonPositiveExpiration_IsNotStored))]
    [InlineData(false, nameof(CacheConformance.FactoryException_PropagatesAndStoresNothing))]
    [InlineData(true, nameof(CacheConformance.FactoryException_PropagatesAndStoresNothing))]
    [InlineData(false, nameof(CacheConformance.StoreUnavailable_SetIfAbsentObeysOnUnavailable))]
    [InlineData(true, nameof(CacheConformance.StoreUnavailable_SetIfAbsentObeysOnUnavailable))]
    public async Task BaseSharedScenariosUseTheSameStoreThroughBothCompositions(
        bool named,
        string scenario
    )
    {
        RequireLinux();
        var token = TestContext.Current.CancellationToken;
        await using var cluster = new DataGridClientTlsTests.ClientCluster(memberCount: 1);
        var leader = await cluster.Cluster.Leader(token);
        await using var client = cluster.Client(leader);
        var store = new FaultingCacheStore(new DataGridCacheStore(client, DataGridPeerFixture.Map));
        var owned = new List<IAsyncDisposable>();
        try
        {
            await CacheConformance.Scenarios[scenario](
                new()
                {
                    Namespace = Profile,
                    Clock = new RealConformanceClock(),
                    Faults = store,
                    CreateCache = () => CreateCache(store, named, local: false, owned),
                }
            );
            cluster.AssertHealthy();
        }
        finally
        {
            foreach (var cache in owned)
                await cache.DisposeAsync();
        }
    }

    [Theory(Timeout = 40000)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SourceGeneratedPayloadsRoundTripAndIncompatibleEntriesRemainMisses(bool named)
    {
        RequireLinux();
        var token = TestContext.Current.CancellationToken;
        await using var cluster = new DataGridClientTlsTests.ClientCluster(
            memberCount: 1,
            allowChangeObservation: true
        );
        var leader = await cluster.Cluster.Leader(token);
        await using var producer = cluster.Client(leader, otherWriter: true);
        await using var consumer = cluster.Client(leader);
        var writerStore = new DataGridCacheStore(producer, DataGridPeerFixture.Map);
        var clock = new DataGridCacheRecoveryTlsTests.PollClock();
        var readerStore = new DataGridCacheStore(consumer, DataGridPeerFixture.Map, clock);
        var owned = new List<IAsyncDisposable>();
        try
        {
            var writer = CreateCache(writerStore, named, local: false, owned);
            var reader = CreateCache(readerStore, named, local: true, owned);
            await clock.WaitUntilParkedAsync(token);
            var catalog = new GridCatalogSnapshot("eu", new(5, 7), 0, false);
            var entry = new CacheEntryOptions(Lifetime) { NullExpiration = Lifetime };
            await writer.SetAsync("snapshot", catalog, entry, token);
            Assert.Null(
                await writer.GetOrCreateAsync<GridCatalogSnapshot?>(
                    "missing",
                    _ => ValueTask.FromResult<GridCatalogSnapshot?>(null),
                    entry,
                    token
                )
            );

            var wire = (
                await writerStore.GetAsync(DataKey(Profile, "snapshot"), token)
            )!.Value.Payload.ToArray();
            var foreign = (byte[])wire.Clone();
            // Replace only the envelope version nibble, preserving the valid source-generated body.
            foreign[0] = (byte)((foreign[0] & 0x0f) | 0x20);
            byte[] malformed = [wire[0], (byte)'['];
            await writerStore.SetManyAsync(
                [
                    new(DataKey(Profile, "foreign"), foreign),
                    new(DataKey(Profile, "malformed"), malformed),
                ],
                Lifetime,
                token
            );

            Assert.Equal(CacheLookup.Miss<int>(), await reader.TryGetAsync<int>("snapshot", token));
            Assert.Equal(
                CacheLookup.Hit(catalog, CacheTier.L2),
                await reader.TryGetAsync<GridCatalogSnapshot>("snapshot", token)
            );
            Assert.Equal(
                CacheLookup.Hit(catalog, CacheTier.L1),
                await reader.TryGetAsync<GridCatalogSnapshot>("snapshot", token)
            );
            Assert.Equal(
                CacheLookup.Hit<GridCatalogSnapshot>(null, CacheTier.L2),
                await reader.TryGetAsync<GridCatalogSnapshot>("missing", token)
            );
            Assert.Equal(
                CacheLookup.Hit<GridCatalogSnapshot>(null, CacheTier.L1),
                await reader.TryGetAsync<GridCatalogSnapshot>("missing", token)
            );

            foreach (var (key, bytes) in new[] { ("foreign", foreign), ("malformed", malformed) })
            {
                Assert.Equal(
                    CacheLookup.Miss<GridCatalogSnapshot>(),
                    await reader.TryGetAsync<GridCatalogSnapshot>(key, token)
                );
                Assert.Equal(
                    bytes,
                    (
                        await writerStore.GetAsync(DataKey(Profile, key), token)
                    )!.Value.Payload.ToArray()
                );
                var rebuilt = await reader.GetOrCreateAsync(
                    key,
                    _ => ValueTask.FromResult(catalog),
                    entry,
                    token
                );
                Assert.Equal(catalog, rebuilt);
                Assert.Equal(
                    CacheLookup.Hit(catalog, CacheTier.L2),
                    await writer.TryGetAsync<GridCatalogSnapshot>(key, token)
                );
            }
            cluster.AssertHealthy();
        }
        finally
        {
            foreach (var cache in owned)
                await cache.DisposeAsync();
        }
    }

    [Theory(Timeout = 40000)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NamedProfilesIsolateValuesAndInvalidationOnTheSameMap(bool shareNamespace)
    {
        RequireLinux();
        var token = TestContext.Current.CancellationToken;
        await using var cluster = new DataGridClientTlsTests.ClientCluster(
            memberCount: 1,
            allowChangeObservation: true
        );
        var leader = await cluster.Cluster.Leader(token);
        var history = new DataGridClientHistory();
        var firstClock = new DataGridCacheRecoveryTlsTests.PollClock();
        var secondClock = new DataGridCacheRecoveryTlsTests.PollClock();
        await using var firstClient = cluster.Client(leader);
        await using var secondClient = cluster.Client(leader, history);
        var firstStore = new DataGridCacheStore(firstClient, DataGridPeerFixture.Map, firstClock);
        var secondStore = new DataGridCacheStore(
            secondClient,
            DataGridPeerFixture.Map,
            secondClock
        );
        var services = new ServiceCollection();
        const string secondProfile = "inventory";
        var secondNamespace = shareNamespace ? Profile : secondProfile;
        var secondVersion = shareNamespace ? "v2" : "v1";
        AddProfile(services, firstStore, Profile, Profile, local: true, "v1");
        AddProfile(
            services,
            secondStore,
            secondProfile,
            secondNamespace,
            local: true,
            secondVersion
        );
        await using var provider = services.BuildServiceProvider();
        Assert.Null(provider.GetService<ICache>());
        var first = provider.GetRequiredKeyedService<ICache>(Profile);
        var second = provider.GetRequiredKeyedService<ICache>(secondProfile);
        await firstClock.WaitUntilParkedAsync(token);
        await secondClock.WaitUntilParkedAsync(token);
        var entry = new CacheEntryOptions(Lifetime);
        await first.SetAsync("eu", 12, entry, token);
        Assert.Equal(CacheLookup.Miss<int>(), await second.TryGetAsync<int>("eu", token));
        await second.SetAsync("eu", 34, entry, token);
        secondClock.AdvanceToNextPoll();
        await secondClock.WaitUntilParkedAsync(token);
        Assert.Equal(CacheLookup.Hit(12, CacheTier.L2), await first.TryGetAsync<int>("eu", token));
        Assert.Equal(CacheLookup.Hit(34, CacheTier.L2), await second.TryGetAsync<int>("eu", token));
        Assert.Equal(CacheLookup.Hit(34, CacheTier.L1), await second.TryGetAsync<int>("eu", token));

        await first.RemoveAsync("eu", UnavailableBehavior.Throw, token);
        secondClock.AdvanceToNextPoll();
        await secondClock.WaitUntilParkedAsync(token);
        var page = history
            .GetOperations()
            .Last(item => item.Request.Kind == DataGridMessageKind.PollChanges)
            .Outcome!.Reply.ChangePage!;
        Assert.False(page.Gap);
        Assert.Equal(
            DataGridKey.FromUtf8(DataKey(Profile, "eu", "v1")),
            Assert.Single(page.Changes).Key
        );
        Assert.Equal(CacheLookup.Miss<int>(), await first.TryGetAsync<int>("eu", token));
        Assert.Equal(CacheLookup.Hit(34, CacheTier.L1), await second.TryGetAsync<int>("eu", token));
        Assert.NotNull(
            await secondStore.GetAsync(DataKey(secondNamespace, "eu", secondVersion), token)
        );
        cluster.AssertHealthy();
    }

    [Fact(Timeout = 40000)]
    public async Task MixedPayloadVersionsIsolateReadsRemovalsAndCommittedInvalidation()
    {
        RequireLinux();
        var token = TestContext.Current.CancellationToken;
        await using var cluster = new DataGridClientTlsTests.ClientCluster(
            memberCount: 1,
            allowChangeObservation: true
        );
        var leader = await cluster.Cluster.Leader(token);
        await using var producer = cluster.Client(leader, otherWriter: true);
        await using var versionedClient = cluster.Client(leader);
        await using var unversionedClient = cluster.Client(leader);
        var producerStore = new DataGridCacheStore(producer, DataGridPeerFixture.Map);
        await using var versionedWriter = CreateDirectCache(producerStore, local: false, "v1");
        await using var unversionedWriter = CreateDirectCache(producerStore, local: false);

        const string versionedKey = "eu";
        var unversionedKey = CacheKey.Versioned(versionedKey, "1");
        const string legacyKey = "catalog:cache:data:eu:v1";
        var entry = new CacheEntryOptions(Lifetime);
        var legacyStore = new InMemoryDistributedCacheStore();
        await using var legacy = CreateDirectCache(legacyStore, local: false, "v1");
        await legacy.SetAsync(versionedKey, 99, entry, token);
        var legacyPayload = Assert
            .IsType<CacheStoreEntry>(await legacyStore.GetAsync(legacyKey, token))
            .Payload;
        await producerStore.SetAsync(legacyKey, legacyPayload, Lifetime, cancellationToken: token);

        var versionedClock = new DataGridCacheRecoveryTlsTests.PollClock();
        var unversionedClock = new DataGridCacheRecoveryTlsTests.PollClock();
        const string unversionedProfile = "inventory";
        var services = new ServiceCollection();
        AddProfile(
            services,
            new DataGridCacheStore(versionedClient, DataGridPeerFixture.Map, versionedClock),
            Profile,
            Profile,
            local: true,
            "v1"
        );
        AddProfile(
            services,
            new DataGridCacheStore(unversionedClient, DataGridPeerFixture.Map, unversionedClock),
            unversionedProfile,
            Profile,
            local: true
        );
        await using var provider = services.BuildServiceProvider();
        var versioned = provider.GetRequiredKeyedService<ICache>(Profile);
        var unversioned = provider.GetRequiredKeyedService<ICache>(unversionedProfile);
        await versionedClock.WaitUntilParkedAsync(token);
        await unversionedClock.WaitUntilParkedAsync(token);
        Assert.Equal(
            CacheLookup.Miss<int>(),
            await versioned.TryGetAsync<int>(versionedKey, token)
        );
        Assert.Equal(
            CacheLookup.Miss<int>(),
            await unversioned.TryGetAsync<int>(unversionedKey, token)
        );

        await versionedWriter.SetAsync(versionedKey, 12, entry, token);
        Assert.Equal(
            CacheLookup.Miss<int>(),
            await unversioned.TryGetAsync<int>(unversionedKey, token)
        );
        Assert.True(await unversionedWriter.SetIfAbsentAsync(unversionedKey, 34, entry, token));
        await PollBothAsync();
        Assert.Equal(
            CacheLookup.Hit(12, CacheTier.L2),
            await versioned.TryGetAsync<int>(versionedKey, token)
        );
        Assert.Equal(
            CacheLookup.Hit(34, CacheTier.L2),
            await unversioned.TryGetAsync<int>(unversionedKey, token)
        );

        await producerStore.SetAsync(legacyKey, legacyPayload, Lifetime, cancellationToken: token);
        await PollBothAsync();
        Assert.Equal(
            CacheLookup.Hit(12, CacheTier.L1),
            await versioned.TryGetAsync<int>(versionedKey, token)
        );
        Assert.Equal(
            CacheLookup.Hit(34, CacheTier.L1),
            await unversioned.TryGetAsync<int>(unversionedKey, token)
        );

        await unversionedWriter.RemoveAsync(unversionedKey, UnavailableBehavior.Throw, token);
        await PollBothAsync();
        Assert.Equal(
            CacheLookup.Miss<int>(),
            await unversioned.TryGetAsync<int>(unversionedKey, token)
        );
        Assert.Equal(
            CacheLookup.Hit(12, CacheTier.L1),
            await versioned.TryGetAsync<int>(versionedKey, token)
        );
        Assert.Equal(
            CacheLookup.Hit(12, CacheTier.L2),
            await versionedWriter.TryGetAsync<int>(versionedKey, token)
        );

        await unversionedWriter.SetAsync(unversionedKey, 35, entry, token);
        await PollBothAsync();
        Assert.Equal(
            CacheLookup.Hit(35, CacheTier.L2),
            await unversioned.TryGetAsync<int>(unversionedKey, token)
        );
        await versionedWriter.RemoveAsync(versionedKey, UnavailableBehavior.Throw, token);
        await PollBothAsync();
        Assert.Equal(
            CacheLookup.Miss<int>(),
            await versioned.TryGetAsync<int>(versionedKey, token)
        );
        Assert.Equal(
            CacheLookup.Hit(35, CacheTier.L1),
            await unversioned.TryGetAsync<int>(unversionedKey, token)
        );
        Assert.Equal(
            CacheLookup.Hit(35, CacheTier.L2),
            await unversionedWriter.TryGetAsync<int>(unversionedKey, token)
        );
        Assert.NotNull(await producerStore.GetAsync(legacyKey, token));
        cluster.AssertHealthy();

        async Task PollBothAsync()
        {
            versionedClock.AdvanceToNextPoll();
            unversionedClock.AdvanceToNextPoll();
            await versionedClock.WaitUntilParkedAsync(token);
            await unversionedClock.WaitUntilParkedAsync(token);
        }
    }

    private static ICache CreateCache<TStore>(
        TStore store,
        bool named,
        bool local,
        List<IAsyncDisposable> owned
    )
        where TStore : class, IDistributedCacheStore
    {
        if (named)
        {
            var services = new ServiceCollection();
            AddProfile(services, store, Profile, Profile, local);
            var provider = services.BuildServiceProvider();
            owned.Add(provider);
            return provider.GetRequiredKeyedService<ICache>(Profile);
        }
        var cache = CreateDirectCache(store, local);
        owned.Add(cache);
        return cache;
    }

    private static TieredCache CreateDirectCache(
        IDistributedCacheStore store,
        bool local,
        string? version = null
    )
    {
        var options = new CachingOptions { Namespace = Profile, PayloadVersion = version };
        options.L1.Enabled = local;
        return new TieredCache(
            options,
            store,
            new SystemTextJsonCacheValueSerializer(GridCacheJsonContext.Default.Options)
        );
    }

    internal static void AddProfile<TStore>(
        ServiceCollection services,
        TStore store,
        string profile,
        string cacheNamespace,
        bool local,
        string? version = null
    )
        where TStore : class, IDistributedCacheStore
    {
        services.AddKeyedSingleton(profile, store);
        services
            .AddHostLoomCaching(
                profile,
                options =>
                {
                    options.Namespace = cacheNamespace;
                    options.PayloadVersion = version;
                    options.L1.Enabled = local;
                }
            )
            .UseStore<TStore>("DataGrid")
            .UseSystemTextJson(GridCacheJsonContext.Default.Options);
    }

    private static string DataKey(string cacheNamespace, string key, string? version = null) =>
        $"{cacheNamespace}:cache:data-v2:{version}:{key}";

    private static void RequireLinux() =>
        Assert.SkipUnless(
            OperatingSystem.IsLinux(),
            "DataGrid cache conformance requires Linux TLS 1.3."
        );
}

internal sealed record GridCatalogSnapshot(
    string Region,
    CacheConformance.Point Location,
    int ItemCount,
    bool Available
);

[JsonSerializable(typeof(int))]
[JsonSerializable(typeof(bool))]
[JsonSerializable(typeof(CacheConformance.Point))]
[JsonSerializable(typeof(CacheConformance.Payload))]
[JsonSerializable(typeof(GridCatalogSnapshot))]
internal sealed partial class GridCacheJsonContext : JsonSerializerContext;
