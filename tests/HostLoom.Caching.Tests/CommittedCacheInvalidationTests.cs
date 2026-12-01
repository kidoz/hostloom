using System.Diagnostics.Metrics;
using HostLoom.Caching;
using Microsoft.Extensions.Logging;
using NSubstitute;
using Xunit;

namespace HostLoom.Tests;

public sealed class CommittedCacheInvalidationTests
{
    private const string ConsumerKey = "eu";
    private const string DataKey = "catalog:cache:data:eu:v1";
    private static readonly DateTimeOffset BackendTime = DateTimeOffset.UnixEpoch;
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(5);

    [Fact]
    public async Task CommittedResetsAndCoverageTransitionsReportExactlyOneFlush()
    {
        const string cacheNamespace = "committed-flush";
        var namespaceTag = new KeyValuePair<string, object?>(
            "hostloom.cache.namespace",
            cacheNamespace
        );
        var measurements = new List<(long Value, KeyValuePair<string, object?>[] Tags)>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (
                instrument.Meter.Name == CachingDiagnostics.MeterName
                && instrument.Name == "hostloom.cache.invalidations"
            )
                meterListener.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>(
            (_, value, tags, _) =>
            {
                foreach (var tag in tags)
                {
                    if (tag.Equals(namespaceTag))
                    {
                        measurements.Add((value, tags.ToArray()));
                        break;
                    }
                }
            }
        );
        listener.Start();
        var logger = new RecordingLogger<TieredCache>();
        await using var feed = new ControlledChannel();
        await using var cache = new TieredCache(
            new CachingOptions { Namespace = cacheNamespace },
            new InMemoryDistributedCacheStore(),
            SystemTextJsonCacheValueSerializer.CreateReflectionBased(),
            feed,
            logger: logger
        );

        SendAndExpectFlushes([], null, 0);
        SendAndExpectFlushes([], BackendTime, 1);
        SendAndExpectFlushes([], BackendTime, 1);
        SendAndExpectFlushes(["committed-flush:cache:data:eu"], BackendTime, 1);
        SendAndExpectFlushes([], BackendTime, 2, reset: true);
        SendAndExpectFlushes([], null, 3);
        SendAndExpectFlushes([], null, 3);
        SendAndExpectFlushes([], BackendTime, 4);
        SendAndExpectFlushes([], BackendTime, 4);
        SendAndExpectFlushes([], null, 5);
        SendAndExpectFlushes([], BackendTime, 6, reset: true);

        Assert.All(
            measurements,
            measurement =>
            {
                Assert.Equal(1, measurement.Value);
                Assert.Equal(2, measurement.Tags.Length);
                Assert.Contains(namespaceTag, measurement.Tags);
                Assert.Contains(
                    new KeyValuePair<string, object?>("hostloom.cache.direction", "flushed"),
                    measurement.Tags
                );
            }
        );
        Assert.All(
            logger.Entries,
            entry =>
            {
                Assert.Equal(1007, entry.Event.Id);
                Assert.Equal("CacheL1Flushed", entry.Event.Name);
                Assert.Equal(LogLevel.Information, entry.Level);
                Assert.Contains(cacheNamespace, entry.Message, StringComparison.Ordinal);
            }
        );

        void SendAndExpectFlushes(
            IReadOnlyList<string> keys,
            DateTimeOffset? time,
            int count,
            bool reset = false
        )
        {
            feed.Send(keys, time, reset);
            Assert.Equal(count, measurements.Count);
            Assert.Equal(count, logger.Entries.Count);
        }
    }

    [Fact]
    public async Task BaselineAndBackendWatermarkControlLocalHits()
    {
        var token = TestContext.Current.CancellationToken;
        var options = Options();
        var clock = new TestClock();
        var memory = new InMemoryDistributedCacheStore(clock);
        var serializer = SystemTextJsonCacheValueSerializer.CreateReflectionBased();
        var store = Substitute.For<IDistributedCacheStore>();
        var current = await WriteSnapshotAsync(memory, serializer, options, 1, token);
        store
            .GetAsync(DataKey, Arg.Any<CancellationToken>())
            .Returns(_ => ValueTask.FromResult(current));
        await using var feed = new ControlledChannel();
        await using var cache = new TieredCache(options, store, serializer, feed, clock);

        Assert.Equal(CacheTier.L2, (await cache.TryGetAsync<int>(ConsumerKey, token)).Tier);
        Assert.Equal(CacheTier.L2, (await cache.TryGetAsync<int>(ConsumerKey, token)).Tier);
        feed.Send([], BackendTime);
        Assert.Equal(CacheTier.L2, (await cache.TryGetAsync<int>(ConsumerKey, token)).Tier);
        Assert.Equal(CacheTier.L1, (await cache.TryGetAsync<int>(ConsumerKey, token)).Tier);

        feed.Send(["billing:cache:data:eu:v1", "catalog:cache:data:eu:v2"], BackendTime);
        Assert.Equal(CacheTier.L1, (await cache.TryGetAsync<int>(ConsumerKey, token)).Tier);
        feed.Send([], null);
        Assert.Equal(CacheTier.L2, (await cache.TryGetAsync<int>(ConsumerKey, token)).Tier);
        feed.Send([], BackendTime);
        Assert.Equal(CacheTier.L2, (await cache.TryGetAsync<int>(ConsumerKey, token)).Tier);
        Assert.Equal(CacheTier.L1, (await cache.TryGetAsync<int>(ConsumerKey, token)).Tier);
        current = null;
        // The backend clock moves without a key event or any advance of the local clock.
        feed.Send([], BackendTime + Lifetime);
        Assert.False((await cache.TryGetAsync<int>(ConsumerKey, token)).Found);
    }

    [Theory]
    [InlineData("key")]
    [InlineData("gap")]
    [InlineData("outage")]
    [InlineData("expiry")]
    public async Task InFlightReadCannotRefillAfterAnOrderedEviction(string cause)
    {
        var token = TestContext.Current.CancellationToken;
        var options = Options();
        var memory = new InMemoryDistributedCacheStore();
        var serializer = SystemTextJsonCacheValueSerializer.CreateReflectionBased();
        var obsolete = await WriteSnapshotAsync(memory, serializer, options, 1, token);
        var fresh = (await WriteSnapshotAsync(memory, serializer, options, 2, token))!.Value with
        {
            BackendExpiration = BackendTime + Lifetime + Lifetime,
        };
        var pending = new TaskCompletionSource<CacheStoreEntry?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reads = 0;
        var store = Substitute.For<IDistributedCacheStore>();
        store
            .GetAsync(DataKey, Arg.Any<CancellationToken>())
            .Returns(_ =>
                ++reads == 1
                    ? new ValueTask<CacheStoreEntry?>(pending.Task)
                    : ValueTask.FromResult<CacheStoreEntry?>(fresh)
            );
        await using var feed = new ControlledChannel();
        await using var cache = new TieredCache(options, store, serializer, feed);
        feed.Send([], BackendTime);
        var delayed = cache.TryGetAsync<int>(ConsumerKey, token).AsTask();
        Assert.Equal(1, reads);

        if (cause == "outage")
            feed.Send([], null);
        // Exceed the ordinary queue's one-item capacity, then apply the eviction.
        feed.Send(["catalog:cache:data:us:v1"], BackendTime);
        feed.Send(["catalog:cache:data:ap:v1"], BackendTime);
        feed.Send(
            cause == "key" ? [DataKey] : [],
            cause == "expiry" ? BackendTime + Lifetime : BackendTime,
            reset: cause == "gap"
        );
        pending.SetResult(obsolete);
        Assert.Equal(1, (await delayed).Value);

        var replacement = await cache.TryGetAsync<int>(ConsumerKey, token);
        Assert.Equal(CacheTier.L2, replacement.Tier);
        Assert.Equal(2, replacement.Value);
        Assert.Equal(CacheTier.L1, (await cache.TryGetAsync<int>(ConsumerKey, token)).Tier);
    }

    [Fact]
    public async Task LocalWriteEvictsAValueReadWhileTheWriteWasPending()
    {
        var token = TestContext.Current.CancellationToken;
        var options = Options();
        var memory = new InMemoryDistributedCacheStore();
        var serializer = SystemTextJsonCacheValueSerializer.CreateReflectionBased();
        var current = await WriteSnapshotAsync(memory, serializer, options, 1, token);
        var replacement = await WriteSnapshotAsync(memory, serializer, options, 2, token);
        var heldWrite = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = Substitute.For<IDistributedCacheStore>();
        store
            .GetAsync(DataKey, Arg.Any<CancellationToken>())
            .Returns(_ => ValueTask.FromResult(current));
        store
            .SetAsync(
                DataKey,
                Arg.Any<ReadOnlyMemory<byte>>(),
                Arg.Any<TimeSpan>(),
                Arg.Any<IReadOnlyCollection<string>?>(),
                Arg.Any<CancellationToken>()
            )
            .Returns(_ => new ValueTask(heldWrite.Task));
        await using var feed = new ControlledChannel();
        await using var cache = new TieredCache(options, store, serializer, feed);
        feed.Send([], BackendTime);

        var write = cache.SetAsync(ConsumerKey, 2, new CacheEntryOptions(Lifetime), token).AsTask();
        Assert.Equal(1, (await cache.TryGetAsync<int>(ConsumerKey, token)).Value);
        Assert.Equal(CacheTier.L1, (await cache.TryGetAsync<int>(ConsumerKey, token)).Tier);
        current = replacement;
        heldWrite.SetResult();
        await write;
        var read = await cache.TryGetAsync<int>(ConsumerKey, token);
        Assert.Equal(CacheTier.L2, read.Tier);
        Assert.Equal(2, read.Value);
    }

    private static CachingOptions Options()
    {
        var options = new CachingOptions { Namespace = "catalog", PayloadVersion = "v1" };
        options.Invalidation.MaxPending = 1;
        return options;
    }

    private static async Task<CacheStoreEntry?> WriteSnapshotAsync(
        InMemoryDistributedCacheStore store,
        ICacheValueSerializer serializer,
        CachingOptions options,
        int value,
        CancellationToken token
    )
    {
        await using var cache = new TieredCache(options, store, serializer);
        await cache.SetAsync(ConsumerKey, value, new CacheEntryOptions(Lifetime), token);
        var entry = (await store.GetAsync(DataKey, token))!.Value;
        return entry with { BackendExpiration = BackendTime + Lifetime };
    }

    private sealed class ControlledChannel : ICommittedCacheInvalidationChannel, IAsyncDisposable
    {
        private Action<CommittedCacheInvalidation>? _apply;

        public IAsyncDisposable SubscribeCommitted(Action<CommittedCacheInvalidation> apply)
        {
            _apply = apply;
            return this;
        }

        internal void Send(IReadOnlyList<string> keys, DateTimeOffset? time, bool reset = false) =>
            _apply!(new(keys, time, reset));

        public IDisposable Subscribe(Action<CacheInvalidation> handler) =>
            throw new NotSupportedException();

        public ValueTask PublishAsync(
            CacheInvalidation invalidation,
            CancellationToken cancellationToken = default
        ) => throw new NotSupportedException();

        public ValueTask DisposeAsync()
        {
            _apply = null;
            return ValueTask.CompletedTask;
        }
    }
}
