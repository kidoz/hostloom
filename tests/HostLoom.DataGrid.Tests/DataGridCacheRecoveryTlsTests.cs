using System.Threading.Channels;
using HostLoom.Caching;
using HostLoom.Conformance;
using HostLoom.DataGrid;
using HostLoom.DataGrid.Caching;
using HostLoom.DataGrid.Client;
using HostLoom.DataGrid.Runtime;
using Microsoft.Extensions.Logging;
using Xunit;

namespace HostLoom.Tests;

public sealed class DataGridCacheRecoveryTlsTests
{
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(5);

    [Theory(Timeout = 60000)]
    [InlineData(true)]
    [InlineData(false)]
    public async Task BothLiveCachesFlushAndResumeAcrossAHistoryGap(bool loseLeader)
    {
        Assert.SkipUnless(
            OperatingSystem.IsLinux(),
            "DataGrid cache recovery requires Linux TLS 1.3."
        );
        var token = TestContext.Current.CancellationToken;
        var gridTime = new DataGridSessionPressureTlsTests.LogicalClock();
        await using var fixture = new DataGridClientTlsTests.ClientCluster(
            timeProvider: gridTime,
            memberCount: loseLeader ? 3 : 1,
            allowChangeObservation: true
        );
        var originalLeader = await fixture.Cluster.Leader(token);
        await using var writerClient = fixture.Client(originalLeader, otherWriter: true);
        await using var writer = Cache(writerClient, gridTime, local: false);
        var entry = new CacheEntryOptions(Lifetime);
        await writer.SetAsync("eu", 1, entry, token);
        await writer.SetAsync("us", 10, entry, token);

        var firstHistory = new DataGridClientHistory();
        var secondHistory = new DataGridClientHistory();
        var firstClock = new PollClock();
        var secondClock = new PollClock();
        await using var firstClient = fixture.Client(originalLeader, firstHistory);
        await using var secondClient = fixture.Client(originalLeader, secondHistory);
        var firstLogger = new RecordingLogger<TieredCache>();
        var secondLogger = new RecordingLogger<TieredCache>();
        await using var first = Cache(firstClient, firstClock, local: true, firstLogger);
        await using var second = Cache(secondClient, secondClock, local: true, secondLogger);
        var observers = new[]
        {
            new Observer(first, firstClock, firstHistory, firstLogger),
            new Observer(second, secondClock, secondHistory, secondLogger),
        };
        var initial = new DataGridChangeCursor[observers.Length];
        foreach (var (observer, index) in observers.Select((observer, index) => (observer, index)))
        {
            var page = await observer.PollAsync(null, token);
            Assert.False(page.Gap);
            Assert.Empty(page.Changes);
            observer.ExpectFlushes(1);
            initial[index] = page.Cursor;
            await observer.ExpectRefillAsync("eu", 1, token);
            await observer.ExpectRefillAsync("us", 10, token);
        }
        fixture.AssertHealthy();

        var servingMember = originalLeader;
        if (loseLeader)
        {
            await fixture.Cluster.Stop(originalLeader);
            servingMember = await fixture.Cluster.Leader(token);
            Assert.NotEqual(originalLeader, servingMember);
        }
        await writer.SetAsync("eu", 2, entry, token);
        var leaderRuntime = fixture.Cluster.Nodes[servingMember]!;
        if (!loseLeader)
            await OverflowHistoryAsync(leaderRuntime, gridTime, initial[0], token);

        // The poll timers are still parked, so both caches must still hold the old L1 value.
        foreach (var observer in observers)
            await observer.ExpectAsync("eu", 1, CacheTier.L1, token);

        var resumed = new DataGridChangeCursor[observers.Length];
        foreach (var (observer, index) in observers.Select((observer, index) => (observer, index)))
        {
            var page = await observer.PollAsync(initial[index], token);
            Assert.True(page.Gap);
            Assert.Empty(page.Changes);
            Assert.False(page.HasMore);
            Assert.Equal(loseLeader, initial[index].Generation != page.Cursor.Generation);
            Assert.Equal(DataGridPeerFixture.Map, page.Cursor.Map);
            observer.ExpectFlushes(2);
            resumed[index] = page.Cursor;
            // The unchanged key also has to refill, which distinguishes a full flush from eviction of eu alone.
            await observer.ExpectRefillAsync("us", 10, token);
            await observer.ExpectRefillAsync("eu", 2, token);
        }

        await writer.SetAsync("eu", 3, entry, token);
        long recoveredIndex = 0;
        foreach (var (observer, index) in observers.Select((observer, index) => (observer, index)))
        {
            var page = await observer.PollAsync(resumed[index], token);
            Assert.False(page.Gap);
            Assert.False(page.HasMore);
            observer.ExpectFlushes(2);
            Assert.Equal(
                DataGridKey.FromUtf8("catalog:cache:data-v2::eu"),
                Assert.Single(page.Changes).Key
            );
            Assert.Equal(resumed[index].Sequence + 1, page.Cursor.Sequence);
            recoveredIndex = page.AppliedIndex;
            await observer.ExpectRefillAsync("eu", 3, token);
            await observer.ExpectAsync("us", 10, CacheTier.L1, token);
        }

        if (loseLeader)
        {
            fixture.Cluster.Start(originalLeader);
            await fixture.Cluster.Nodes[originalLeader]!.WaitForAppliedAsync(recoveredIndex, token);
        }
        fixture.AssertHealthy();
    }

    [Fact(Timeout = 40000)]
    public async Task LocalTierStaysBypassedUntilTheLastRetainedPage()
    {
        Assert.SkipUnless(
            OperatingSystem.IsLinux(),
            "DataGrid cache recovery requires Linux TLS 1.3."
        );
        var token = TestContext.Current.CancellationToken;
        await using var fixture = new DataGridClientTlsTests.ClientCluster(
            memberCount: 1,
            allowChangeObservation: true
        );
        var leader = await fixture.Cluster.Leader(token);
        await using var writerClient = fixture.Client(leader, otherWriter: true);
        var store = new DataGridCacheStore(writerClient, DataGridPeerFixture.Map);
        await using var writer = Cache(store, local: false);
        var entry = new CacheEntryOptions(Lifetime);
        await writer.SetAsync("eu", 1, entry, token);
        await writer.SetAsync("us", 10, entry, token);
        await writer.SetAsync("ap", 100, entry, token);

        var history = new DataGridClientHistory();
        var clock = new PollClock();
        await using var readerClient = fixture.Client(leader, history);
        var logger = new RecordingLogger<TieredCache>();
        await using var reader = Cache(readerClient, clock, local: true, logger);
        var observer = new Observer(reader, clock, history, logger);
        var baseline = await observer.PollAsync(null, token);
        Assert.False(baseline.Gap);
        Assert.Empty(baseline.Changes);
        observer.ExpectFlushes(1);
        await observer.ExpectRefillAsync("eu", 1, token);
        await observer.ExpectRefillAsync("us", 10, token);
        await observer.ExpectRefillAsync("ap", 100, token);

        await writer.SetAsync("eu", 2, entry, token);
        // Two full pages of map activity leave the us invalidation on the final page.
        var batch = Enumerable
            .Range(0, DataGridChangePage.MaxChanges)
            .Select(i => new KeyValuePair<string, ReadOnlyMemory<byte>>(
                $"catalog:feed:{i}",
                new byte[] { 1 }
            ))
            .ToArray();
        await store.SetManyAsync(batch, Lifetime, token);
        await store.SetManyAsync(batch, Lifetime, token);
        await writer.SetAsync("us", 20, entry, token);
        await observer.ExpectAsync("us", 10, CacheTier.L1, token);

        var first = await observer.PollAsync(baseline.Cursor, token);
        AssertPage(first, baseline.Cursor, DataGridChangePage.MaxChanges, hasMore: true);
        observer.ExpectFlushes(2);
        Assert.Equal(DataGridKey.FromUtf8("catalog:cache:data-v2::eu"), first.Changes[0].Key);
        await observer.ExpectAsync("us", 20, CacheTier.L2, token);
        await observer.ExpectAsync("us", 20, CacheTier.L2, token);
        await observer.ExpectAsync("ap", 100, CacheTier.L2, token);

        var second = await observer.PollAsync(first.Cursor, token);
        AssertPage(second, first.Cursor, DataGridChangePage.MaxChanges, hasMore: true);
        observer.ExpectFlushes(2);
        await observer.ExpectAsync("ap", 100, CacheTier.L2, token);
        await observer.ExpectAsync("ap", 100, CacheTier.L2, token);

        var last = await observer.PollAsync(second.Cursor, token);
        AssertPage(last, second.Cursor, 2, hasMore: false);
        observer.ExpectFlushes(3);
        Assert.Equal(DataGridKey.FromUtf8("catalog:cache:data-v2::us"), last.Changes[^1].Key);
        await observer.ExpectRefillAsync("us", 20, token);
        await observer.ExpectRefillAsync("ap", 100, token);

        await writer.SetAsync("us", 30, entry, token);
        var resumed = await observer.PollAsync(last.Cursor, token);
        AssertPage(resumed, last.Cursor, 1, hasMore: false);
        observer.ExpectFlushes(3);
        await observer.ExpectRefillAsync("us", 30, token);
        await observer.ExpectAsync("ap", 100, CacheTier.L1, token);
        fixture.AssertHealthy();
    }

    private static void AssertPage(
        DataGridChangePage page,
        DataGridChangeCursor previous,
        int count,
        bool hasMore
    )
    {
        Assert.False(page.Gap);
        Assert.Equal(hasMore, page.HasMore);
        Assert.Equal(count, page.Changes.Count);
        Assert.Equal(previous with { Sequence = previous.Sequence + count }, page.Cursor);
    }

    private static TieredCache Cache(
        DataGridClient client,
        TimeProvider clock,
        bool local,
        ILogger<TieredCache>? logger = null
    ) => Cache(new DataGridCacheStore(client, DataGridPeerFixture.Map, clock), local, logger);

    private static TieredCache Cache(
        DataGridCacheStore store,
        bool local,
        ILogger<TieredCache>? logger = null
    )
    {
        var options = new CachingOptions { Namespace = "catalog" };
        options.L1.Enabled = local;
        return new(
            options,
            store,
            SystemTextJsonCacheValueSerializer.CreateReflectionBased(),
            logger: logger
        );
    }

    private static async Task OverflowHistoryAsync(
        DataGridPeerRuntime runtime,
        TimeProvider gridTime,
        DataGridChangeCursor previous,
        CancellationToken token
    )
    {
        var map = DataGridPeerFixture.Map;
        var principal = DataGridPeerFixture.Principal;
        var open = await runtime.ExecuteAsync(
            principal,
            DataGridClientRequest.OpenSession(
                Guid.NewGuid(),
                DataGridTimestamp.FromUtc(gridTime.GetUtcNow().AddSeconds(4))
            ),
            token
        );
        Assert.Null(open.Failure);
        // Repeat writes to the same small key set. This exercises history capacity without filling the map.
        var items = Enumerable
            .Range(0, DataGridMutationCommand.MaxItemCount)
            .Select(i => new DataGridMutationItem(DataGridKey.FromUtf8($"catalog:feed:{i}"), [1]))
            .ToArray();
        var batches = DataGridChangeFeed.MaxChanges / items.Length + 1;
        for (var batch = 1; batch <= batches; batch++)
        {
            var request = DataGridClientRequest.Mutate(
                new(
                    DataGridMutationKind.Put,
                    map,
                    open.Result!.SessionNumber,
                    (ulong)batch,
                    DataGridExpiryKind.Never,
                    0,
                    items
                )
            );
            var reply = await runtime.ExecuteAsync(principal, request, token);
            Assert.Null(reply.Failure);
            var result = reply.Result!;
            Assert.Equal(items.Length, result.ItemCount);
            for (var item = 0; item < result.ItemCount; item++)
                Assert.Equal(DataGridMutationStatus.Stored, result.GetItem(item).Status);
        }

        var tail = (await runtime.ReadChangesAsync(map, null, token)).Cursor;
        Assert.Equal(previous.Generation, tail.Generation);
        Assert.Equal(previous.Sequence + 1 + batches * items.Length, tail.Sequence);
        // Show the exact retained boundary so an aged-out history cannot satisfy the overflow case.
        var frontier = tail with
        {
            Sequence = tail.Sequence - DataGridChangeFeed.MaxChanges,
        };
        var retained = await runtime.ReadChangesAsync(map, frontier, token);
        Assert.False(retained.Gap);
        Assert.True(retained.HasMore);
        Assert.True(
            (
                await runtime.ReadChangesAsync(
                    map,
                    frontier with
                    {
                        Sequence = frontier.Sequence - 1,
                    },
                    token
                )
            ).Gap
        );
    }

    private sealed record Observer(
        TieredCache Cache,
        PollClock Clock,
        DataGridClientHistory History,
        RecordingLogger<TieredCache> Logger
    )
    {
        internal void ExpectFlushes(int count) =>
            Assert.Equal(count, Logger.Entries.Count(entry => entry.Event.Id == 1007));

        internal async Task<DataGridChangePage> PollAsync(
            DataGridChangeCursor? after,
            CancellationToken token
        )
        {
            if (after.HasValue)
                Clock.AdvanceToNextPoll();
            await Clock.WaitUntilParkedAsync(token);
            var poll = History
                .GetOperations()
                .Last(item => item.Request.Kind == DataGridMessageKind.PollChanges);
            Assert.Equal(after, poll.Request.ChangeCursor);
            return Assert.IsType<DataGridChangePage>(poll.Outcome?.Reply.ChangePage);
        }

        internal async Task ExpectRefillAsync(string key, int value, CancellationToken token)
        {
            await ExpectAsync(key, value, CacheTier.L2, token);
            await ExpectAsync(key, value, CacheTier.L1, token);
        }

        internal async Task ExpectAsync(
            string key,
            int value,
            CacheTier tier,
            CancellationToken token
        )
        {
            var lookup = await Cache.TryGetAsync<int>(key, token);
            Assert.Equal(CacheLookup.Hit(value, tier), lookup);
        }
    }

    internal sealed class PollClock : TimeProvider
    {
        private readonly ManualTimeProvider _time = new();
        private readonly Channel<TimeSpan> _parked = Channel.CreateBounded<TimeSpan>(1);
        private TimeSpan _delay;

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        )
        {
            var timer = _time.CreateTimer(callback, state, dueTime, period);
            Assert.True(_parked.Writer.TryWrite(dueTime));
            return timer;
        }

        internal async Task WaitUntilParkedAsync(CancellationToken token) =>
            _delay = await _parked.Reader.ReadAsync(token);

        internal void AdvanceToNextPoll() => _time.Advance(_delay);

        internal void DiscardParkedPoll() => _parked.Reader.TryRead(out _);
    }
}
