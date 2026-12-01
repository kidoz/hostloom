using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using HostLoom.Caching;
using HostLoom.Caching.DependencyInjection;
using HostLoom.DataGrid;
using HostLoom.DataGrid.Caching;
using HostLoom.DataGrid.Client;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace HostLoom.Tests;

public sealed class DataGridCacheStoreTlsTests
{
    [Theory(Timeout = 45000)]
    [InlineData(1)]
    [InlineData(3)]
    public async Task StorePreservesBuffersTtlAtomicInsertionAndBulkResults(int memberCount)
    {
        RequireLinux();
        var token = TestContext.Current.CancellationToken;
        await using var fixture = new DataGridClientTlsTests.ClientCluster(
            memberCount: memberCount
        );
        var leader = await fixture.Cluster.Leader(token);
        await using var writer = fixture.Client(leader);
        await using var reader = fixture.Client(leader, otherWriter: true);
        var store = new DataGridCacheStore(writer, DataGridPeerFixture.Map);
        var second = new DataGridCacheStore(reader, DataGridPeerFixture.Map);
        var ttl = TimeSpan.FromSeconds(60);
        var input = new byte[] { 1, 2 };
        await store.SetAsync("catalog:eu", input, ttl, cancellationToken: token);
        input[0] = 99;
        var read = Assert.IsType<CacheStoreEntry>(await second.GetAsync("catalog:eu", token));
        Assert.Equal(new byte[] { 1, 2 }, read.Payload.ToArray());
        Assert.InRange(read.RemainingTimeToLive!.Value.Ticks, 1, ttl.Ticks);
        await store.SetAsync(
            "catalog:eu",
            new byte[] { 88 },
            TimeSpan.Zero,
            cancellationToken: token
        );
        var unchanged = await second.GetAsync("catalog:eu", token);
        Assert.Equal(new byte[] { 1, 2 }, unchanged!.Value.Payload.ToArray());

        var inserted = await Task.WhenAll(
            store
                .SetIfAbsentAsync("catalog:us", new byte[] { 3 }, ttl, cancellationToken: token)
                .AsTask(),
            second
                .SetIfAbsentAsync("catalog:us", new byte[] { 4 }, ttl, cancellationToken: token)
                .AsTask()
        );
        Assert.Single(inserted, result => result);
        await store.SetManyAsync(
            [new("catalog:ap", new byte[] { 5 }), new("catalog:ap", new byte[] { 6 })],
            ttl,
            token
        );
        var many = await second.GetManyAsync(
            ["catalog:eu", "catalog:us", "catalog:ap", "catalog:none", "catalog:eu"],
            token
        );
        Assert.Equal(3, many.Count);
        Assert.Equal(new byte[] { 6 }, many["catalog:ap"].Payload.ToArray());
        Assert.Equal(
            new[] { inserted[0] ? (byte)3 : (byte)4 },
            many["catalog:us"].Payload.ToArray()
        );
        Assert.InRange(many["catalog:ap"].RemainingTimeToLive!.Value.Ticks, 1, ttl.Ticks);
        await store.RemoveAsync(["catalog:eu", "catalog:none", "catalog:eu"], token);
        Assert.Null(await second.GetAsync("catalog:eu", token));
        Assert.Equal(new byte[] { 1, 2 }, read.Payload.ToArray());
        Assert.Equal(
            CacheStoreCapabilities.InvalidationChannel
                | CacheStoreCapabilities.IsolatedPayloadVersions,
            store.Capabilities
        );
        Assert.Throws<NotSupportedException>(() =>
        {
            _ = store.RemoveByTagAsync("catalog", token);
        });
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            store
                .GetManyAsync(
                    Enumerable
                        .Range(0, DataGridCacheStore.MaxReadKeys + 1)
                        .Select(i => $"catalog:{i}")
                        .ToArray(),
                    token
                )
                .AsTask()
        );
        using var canceled = new CancellationTokenSource();
        await canceled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            store.RemoveAsync(["catalog:us"], canceled.Token).AsTask()
        );
        fixture.AssertHealthy();
    }

    [Fact(Timeout = 35000)]
    public async Task UnknownMutationKeepsItsIdentityAndDoesNotConsumeNextCall()
    {
        RequireLinux();
        var token = TestContext.Current.CancellationToken;
        await using var fixture = new DataGridClientTlsTests.ClientCluster(memberCount: 1);
        var leader = await fixture.Cluster.Leader(token);
        await using var client = fixture.Client(leader);
        var store = new DataGridCacheStore(client, DataGridPeerFixture.Map);
        var attempts = new ConcurrentQueue<(long Session, ulong Request, string Digest)>();
        fixture.Override = async (runtime, request, cancellation) =>
        {
            var reply = await runtime.ExecuteAsync(
                DataGridPeerFixture.Principal,
                request,
                cancellation
            );
            if (request.Mutation is not { } mutation)
                return reply;
            attempts.Enqueue(
                (
                    request.SessionNumber,
                    request.RequestNumber,
                    Convert.ToHexString(mutation.ComputeDigest())
                )
            );
            return DataGridClientReply.Failed(new(DataGridClientFailureCode.OutcomeUnknown, true));
        };
        var error = await Assert.ThrowsAsync<CacheStoreException>(() =>
            store
                .SetAsync(
                    "catalog:eu",
                    new byte[] { 1 },
                    TimeSpan.FromMinutes(1),
                    cancellationToken: token
                )
                .AsTask()
        );
        Assert.Equal(CacheFailureKind.Unavailable, error.Kind);
        Assert.NotEmpty(attempts);
        Assert.Single(attempts.Distinct());
        fixture.Override = null;
        await store.SetAsync(
            "catalog:us",
            new byte[] { 2 },
            TimeSpan.FromMinutes(1),
            cancellationToken: token
        );
        var read = await store.GetManyAsync(["catalog:eu", "catalog:us"], token);
        Assert.Equal(new byte[] { 1 }, read["catalog:eu"].Payload.ToArray());
        Assert.Equal(new byte[] { 2 }, read["catalog:us"].Payload.ToArray());
        fixture.AssertHealthy();
    }

    [Fact(Timeout = 35000)]
    public async Task CallerCanReuseWriteBufferWhileAnAdmittedRequestStillOwnsItsBytes()
    {
        RequireLinux();
        var token = TestContext.Current.CancellationToken;
        await using var fixture = new DataGridClientTlsTests.ClientCluster(memberCount: 1);
        var leader = await fixture.Cluster.Leader(token);
        var history = new DataGridClientHistory();
        await using var client = fixture.Client(leader, history);
        var store = new DataGridCacheStore(client, DataGridPeerFixture.Map);
        var ttl = TimeSpan.FromMinutes(1);
        await store.SetAsync("catalog:seed", new byte[] { 1 }, ttl, cancellationToken: token);

        var received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var applied = new TaskCompletionSource<DataGridClientReply>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var retainedKey = DataGridKey.FromUtf8("catalog:eu");
        fixture.Override = async (runtime, request, cancellation) =>
        {
            if (
                request.Mutation is not { } mutation
                || !mutation.GetItem(0).Key.Equals(retainedKey)
            )
                return await runtime.ExecuteAsync(
                    DataGridPeerFixture.Principal,
                    request,
                    cancellation
                );
            received.TrySetResult();
            await release.Task.WaitAsync(cancellation);
            var reply = await runtime.ExecuteAsync(
                DataGridPeerFixture.Principal,
                request,
                cancellation
            );
            applied.TrySetResult(reply);
            return reply;
        };

        byte[] buffer = [2, 3];
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(token);
        var pending = store
            .SetAsync("catalog:eu", buffer, ttl, cancellationToken: caller.Token)
            .AsTask();
        try
        {
            await received.Task.WaitAsync(token);
            Assert.False(pending.IsCompleted);
            await caller.CancelAsync();
            var canceled = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
            Assert.Equal(caller.Token, canceled.CancellationToken);
            Assert.False(applied.Task.IsCompleted);
            buffer.AsSpan().Fill(9);
        }
        finally
        {
            release.TrySetResult();
        }

        var committed = await applied.Task.WaitAsync(token);
        Assert.Null(committed.Failure);
        Assert.Equal(DataGridMutationStatus.Stored, committed.Result!.GetItem(0).Status);
        await store.SetAsync("catalog:us", buffer, ttl, cancellationToken: token);
        var writes = history
            .GetOperations()
            .Where(item => item.Request.Mutation is not null)
            .ToArray();
        Assert.Equal(3, writes.Length);
        Assert.Equal(writes[0].Request.SessionNumber, writes[1].Request.SessionNumber);
        Assert.NotEqual(writes[1].Request.SessionNumber, writes[2].Request.SessionNumber);
        Assert.Equal(1UL, writes[2].Request.RequestNumber);
        var outcome = Assert.IsType<DataGridClientOutcome>(writes[1].Outcome);
        Assert.Equal(DataGridClientFailureCode.OutcomeUnknown, outcome.Reply.Failure!.Code);
        Assert.True(outcome.MayHaveBeenAdmitted);
        var attempt = Assert.Single(outcome.Attempts);
        Assert.True(attempt.RequestSubmitted);
        Assert.Null(attempt.Reply);
        var entries = await store.GetManyAsync(["catalog:eu", "catalog:us"], token);
        Assert.Equal(new byte[] { 2, 3 }, entries["catalog:eu"].Payload.ToArray());
        Assert.Equal(new byte[] { 9, 9 }, entries["catalog:us"].Payload.ToArray());
        fixture.AssertHealthy();
    }

    [Fact(Timeout = 35000)]
    public async Task BatchPreflightAndCommittedItemRejectionHaveDistinctEffects()
    {
        RequireLinux();
        var token = TestContext.Current.CancellationToken;
        await using var fixture = new DataGridClientTlsTests.ClientCluster(
            memberCount: 1,
            mapKeys: 2
        );
        var leader = await fixture.Cluster.Leader(token);
        var history = new DataGridClientHistory();
        await using var client = fixture.Client(leader, history);
        var store = new DataGridCacheStore(client, DataGridPeerFixture.Map);
        var ttl = TimeSpan.FromMinutes(1);
        var keys = Enumerable
            .Range(0, DataGridMutationCommand.MaxItemCount + 1)
            .Select(index => $"catalog:{index}")
            .ToArray();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            store.RemoveAsync(keys, token).AsTask()
        );
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            store
                .SetManyAsync(
                    keys.Select(key => Entry(key, new byte[] { 1 })).ToArray(),
                    ttl,
                    token
                )
                .AsTask()
        );
        var maximumValue = new byte[DataGridMutationItem.MaxValueByteCount];
        await Assert.ThrowsAsync<ArgumentException>(() =>
            store
                .SetManyAsync(
                    keys.Take(16).Select(key => Entry(key, maximumValue)).ToArray(),
                    ttl,
                    token
                )
                .AsTask()
        );
        Assert.Empty(history.GetOperations());

        await store.SetAsync("catalog:eu", new byte[] { 1 }, ttl, cancellationToken: token);
        var failure = await Assert.ThrowsAsync<CacheStoreException>(() =>
            store
                .SetManyAsync(
                    [
                        Entry("catalog:us", new byte[] { 2 }),
                        Entry("catalog:ap", new byte[] { 3 }),
                        Entry("catalog:eu", new byte[] { 4 }),
                    ],
                    ttl,
                    token
                )
                .AsTask()
        );
        Assert.Equal(CacheFailureKind.Other, failure.Kind);
        Assert.Contains("item 1", failure.Message, StringComparison.Ordinal);
        var batch = Assert.Single(
            history.GetOperations(),
            item => item.Request.Mutation?.ItemCount == 3
        );
        var result = Assert.IsType<DataGridApplyResult>(batch.Outcome!.Reply.Result);
        Assert.Equal(DataGridMutationStatus.Stored, result.GetItem(0).Status);
        Assert.Equal(DataGridMutationStatus.CapacityExceeded, result.GetItem(1).Status);
        Assert.Equal(DataGridMutationStatus.Stored, result.GetItem(2).Status);
        Assert.Single(batch.Outcome.Attempts);

        var partial = await store.GetManyAsync(["catalog:eu", "catalog:us", "catalog:ap"], token);
        Assert.Equal(2, partial.Count);
        Assert.Equal(new byte[] { 4 }, partial["catalog:eu"].Payload.ToArray());
        Assert.Equal(new byte[] { 2 }, partial["catalog:us"].Payload.ToArray());
        await store.RemoveAsync(["catalog:us", "catalog:ap"], token);
        Assert.True(
            await store.SetIfAbsentAsync(
                "catalog:ap",
                new byte[] { 5 },
                ttl,
                cancellationToken: token
            )
        );
        var following = history
            .GetOperations()
            .Where(item => item.Request.RequestNumber > batch.Request.RequestNumber)
            .ToArray();
        Assert.Equal(2, following.Length);
        Assert.All(
            following,
            item => Assert.Equal(batch.Request.SessionNumber, item.Request.SessionNumber)
        );
        fixture.AssertHealthy();

        static KeyValuePair<string, ReadOnlyMemory<byte>> Entry(string key, byte[] payload) =>
            new(key, payload);
    }

    [Fact(Timeout = 35000)]
    public async Task NamedProfileReadsFromTheGridAndUsesItsExpiry()
    {
        RequireLinux();
        var token = TestContext.Current.CancellationToken;
        var clock = new DataGridSessionPressureTlsTests.LogicalClock();
        await using var fixture = new DataGridClientTlsTests.ClientCluster(
            timeProvider: clock,
            memberCount: 1
        );
        var leader = await fixture.Cluster.Leader(token);
        await using var client = fixture.Client(leader);
        var store = new DataGridCacheStore(client, DataGridPeerFixture.Map, clock);
        const string profile = "catalog";
        var services = new ServiceCollection();
        services.AddKeyedSingleton(profile, store);
        services
            .AddHostLoomCaching(
                profile,
                options =>
                {
                    options.Namespace = "grid-catalog";
                    options.L1.Enabled = false;
                }
            )
            .UseStore<DataGridCacheStore>("DataGrid")
            .UseSystemTextJson(
                new JsonSerializerOptions { TypeInfoResolver = new DefaultJsonTypeInfoResolver() }
            );

        await using var provider = services.BuildServiceProvider();
        Assert.Same(store, provider.GetRequiredKeyedService<IDistributedCacheStore>(profile));
        Assert.Null(provider.GetService<ICache>());
        var cache = provider.GetRequiredKeyedService<ICache>(profile);
        await cache.SetAsync("eu", 42, new CacheEntryOptions(TimeSpan.FromMinutes(2)), token);
        clock.Advance(TimeSpan.FromMinutes(1));
        Assert.Equal(42, await cache.GetAsync<int>("eu", cancellationToken: token));
        clock.Advance(TimeSpan.FromMinutes(1));
        Assert.False((await cache.TryGetAsync<int>("eu", cancellationToken: token)).Found);
        clock.Advance(TimeSpan.FromMinutes(10));
        await cache.SetAsync("eu", 43, new CacheEntryOptions(TimeSpan.FromMinutes(1)), token);
        Assert.Equal(43, await cache.GetAsync<int>("eu", cancellationToken: token));
        fixture.AssertHealthy();
    }

    private static void RequireLinux() =>
        Assert.SkipUnless(
            OperatingSystem.IsLinux(),
            "DataGrid cache store conformance requires Linux TLS 1.3."
        );

    [Fact(Timeout = 40000)]
    public async Task NamedProfileL1FollowsCommittedWritesRemovalsAndGridExpiry()
    {
        RequireLinux();
        var token = TestContext.Current.CancellationToken;
        var gridTime = new DataGridSessionPressureTlsTests.LogicalClock();
        await using var fixture = new DataGridClientTlsTests.ClientCluster(
            timeProvider: gridTime,
            memberCount: 1,
            allowChangeObservation: true
        );
        var leader = await fixture.Cluster.Leader(token);
        await using var writerClient = fixture.Client(leader, otherWriter: true);
        await using var readerClient = fixture.Client(leader);
        var writerStore = new DataGridCacheStore(writerClient, DataGridPeerFixture.Map, gridTime);
        var readerStore = new DataGridCacheStore(readerClient, DataGridPeerFixture.Map);
        var serializerOptions = new JsonSerializerOptions
        {
            TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
        };
        var writerOptions = new CachingOptions { Namespace = "catalog" };
        writerOptions.L1.Enabled = false;
        await using var writer = new TieredCache(
            writerOptions,
            writerStore,
            new SystemTextJsonCacheValueSerializer(serializerOptions)
        );

        const string profile = "catalog";
        var services = new ServiceCollection();
        services.AddKeyedSingleton(profile, readerStore);
        services
            .AddHostLoomCaching(
                profile,
                options =>
                {
                    options.Namespace = "catalog";
                    options.Invalidation.MaxPending = 1;
                }
            )
            .UseStore<DataGridCacheStore>("DataGrid")
            .UseSystemTextJson(serializerOptions);
        await using var provider = services.BuildServiceProvider();
        Assert.Same(
            readerStore,
            provider.GetRequiredKeyedService<ICacheInvalidationChannel>(profile)
        );
        var reader = provider.GetRequiredKeyedService<ICache>(profile);
        Assert.Throws<InvalidOperationException>(() =>
        {
            _ = readerStore.SubscribeCommitted(_ => { });
        });

        var ttl = TimeSpan.FromMinutes(1);
        var entry = new CacheEntryOptions(ttl);
        await writer.SetAsync("eu", 1, entry, token);
        await UntilAsync(reader, result => result.Tier == CacheTier.L1 && result.Value == 1, token);
        await writer.SetAsync("eu", 2, entry, token);
        await UntilAsync(reader, result => result.Tier == CacheTier.L1 && result.Value == 2, token);
        await writer.RemoveAsync("eu", UnavailableBehavior.Throw, token);
        await UntilAsync(reader, result => !result.Found && !result.Degraded, token);
        await writer.SetAsync("eu", 3, entry, token);
        await UntilAsync(reader, result => result.Tier == CacheTier.L1 && result.Value == 3, token);
        gridTime.Advance(ttl);
        await UntilAsync(reader, result => !result.Found && !result.Degraded, token);
        fixture.AssertHealthy();
    }

    private static async Task UntilAsync(
        ICache cache,
        Func<CacheLookup<int>, bool> condition,
        CancellationToken token
    )
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
        deadline.CancelAfter(TimeSpan.FromSeconds(8));
        using var ticks = new PeriodicTimer(TimeSpan.FromMilliseconds(200));
        do
        {
            if (condition(await cache.TryGetAsync<int>("eu", deadline.Token)))
                return;
        } while (await ticks.WaitForNextTickAsync(deadline.Token));
    }
}
