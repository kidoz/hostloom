using System.Threading.RateLimiting;
using HostLoom.Conformance;
using HostLoom.RateLimiting;
using HostLoom.RateLimiting.DependencyInjection;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace HostLoom.Tests;

public sealed class BoundedRateLimitStoreTests
{
    private static CancellationToken Cancellation => TestContext.Current.CancellationToken;

    private static RateLimitingOptions Options() =>
        new()
        {
            Namespace = "catalog",
            TokenBucket = new TokenBucketRateLimitPolicy
            {
                TokenLimit = 2,
                ReplenishmentPeriod = TimeSpan.FromMilliseconds(100),
            },
        };

    [Fact]
    public async Task FullStore_PreservesBudgetAndDistinguishesCapacityFromExhaustion()
    {
        var clock = new ManualTimeProvider();
        var store = new InMemoryRateLimitStore(2, clock);
        using var limiter = new DistributedRateLimiter(Options(), "orders", store, clock);
        using var first = await limiter.AcquirePartitionAsync("a", 1, Cancellation);
        using var second = await limiter.AcquirePartitionAsync("b", 1, Cancellation);
        Assert.True(first.IsAcquired && second.IsAcquired);
        for (var i = 0; i < 100; i++)
        {
            using var refused = await limiter.AcquirePartitionAsync("c", 1, Cancellation);
            Assert.False(refused.IsAcquired);
            Assert.True(
                refused.TryGetMetadata(RateLimitMetadata.Unavailable, out var unavailable)
                    && unavailable
            );
            Assert.True(refused.TryGetMetadata(RateLimitMetadata.FailureKind, out var kind));
            Assert.Equal(RateLimitFailureKind.Capacity, kind);
            Assert.False(refused.TryGetMetadata(MetadataName.RetryAfter, out _));
        }
        Assert.Equal(2, store.Count);
        using var last = await limiter.AcquirePartitionAsync("a", 1, Cancellation);
        Assert.True(last.IsAcquired);
        clock.Advance(TimeSpan.FromMilliseconds(30));
        using var denied = await limiter.AcquirePartitionAsync("a", 1, Cancellation);
        Assert.False(denied.IsAcquired);
        Assert.False(denied.TryGetMetadata(RateLimitMetadata.FailureKind, out _));
        Assert.False(denied.TryGetMetadata(RateLimitMetadata.Unavailable, out _));
        Assert.True(denied.TryGetMetadata(MetadataName.RetryAfter, out var retry));
        Assert.Equal(TimeSpan.FromMilliseconds(70), retry);
        clock.Advance(retry);
        using var refill = await limiter.AcquirePartitionAsync("a", 1, Cancellation);
        Assert.True(refill.IsAcquired);
    }

    [Fact]
    public async Task FixedBucketsAndPartitionProbes_ShareCapacityButKeepSeparateBalances()
    {
        var clock = new ManualTimeProvider();
        var store = new InMemoryRateLimitStore(2, clock);
        using var orders = new DistributedRateLimiter(Options(), "orders", store, clock);
        using var catalog = new DistributedRateLimiter(Options(), "catalog", store, clock);

        using var spent = await orders.AcquireAsync(2, Cancellation);
        Assert.True(spent.IsAcquired);
        using var probe = await orders.AcquirePartitionAsync("orders", 0, Cancellation);
        Assert.True(probe.IsAcquired);
        Assert.True(probe.TryGetMetadata(RateLimitMetadata.RemainingPermits, out var remaining));
        Assert.Equal(2, remaining);
        using var full = await catalog.AcquireAsync(1, Cancellation);
        Assert.False(full.IsAcquired);
        Assert.True(full.TryGetMetadata(RateLimitMetadata.FailureKind, out var kind));
        Assert.Equal(RateLimitFailureKind.Capacity, kind);

        // The full probe bucket expires first. The fixed bucket has refilled just one permit.
        clock.Advance(TimeSpan.FromMilliseconds(100));
        using var replacement = await catalog.AcquireAsync(1, Cancellation);
        Assert.True(replacement.IsAcquired);
        using var partial = await orders.AcquireAsync(2, Cancellation);
        Assert.False(partial.IsAcquired);
        Assert.True(partial.TryGetMetadata(MetadataName.RetryAfter, out var retry));
        Assert.Equal(TimeSpan.FromMilliseconds(100), retry);
        Assert.Equal(2, store.Count);
    }

    [Fact]
    public async Task Expiry_ReusesOnlyExpiredKeyBeforeNextSweepWithoutReadingCount()
    {
        var clock = new ManualTimeProvider();
        var store = new InMemoryRateLimitStore(2, clock);
        var policy = Options().TokenBucket;
        _ = await store.AcquireAsync("a", policy, 2, Cancellation);
        clock.Advance(TimeSpan.FromMilliseconds(250));
        _ = await store.AcquireAsync("b", policy, 1, Cancellation);
        var failure = await Assert.ThrowsAsync<RateLimitStoreException>(async () =>
            await store.AcquireAsync("c", policy, 1, Cancellation)
        );
        Assert.Equal(RateLimitFailureKind.Capacity, failure.Kind);
        clock.Advance(TimeSpan.FromMilliseconds(50));
        Assert.True((await store.AcquireAsync("c", policy, 2, Cancellation)).IsAcquired);
        var probe = await store.AcquireAsync("b", policy, 0, Cancellation);
        Assert.Equal(1, probe.RemainingPermits);
        Assert.True((await store.AcquireAsync("b", policy, 1, Cancellation)).IsAcquired);
        Assert.Equal(2, store.Count);
    }

    [Fact]
    public async Task RenewedDeadline_SurvivesTiedExpirationsAndRepeatedUpdates()
    {
        var clock = new ManualTimeProvider();
        var store = new InMemoryRateLimitStore(3, clock);
        var policy = Options().TokenBucket;
        foreach (var key in new[] { "a", "b", "B" })
            _ = await store.AcquireAsync(key, policy, 2, Cancellation);
        for (var i = 0; i < 300; i++)
        {
            clock.Advance(TimeSpan.FromMilliseconds(1));
            _ = await store.AcquireAsync("a", policy, 1, Cancellation);
        }
        Assert.True((await store.AcquireAsync("c", policy, 2, Cancellation)).IsAcquired);
        Assert.True((await store.AcquireAsync("d", policy, 2, Cancellation)).IsAcquired);
        Assert.False((await store.AcquireAsync("a", policy, 1, Cancellation)).IsAcquired);
        Assert.Equal(3, store.Count);
        clock.Advance(TimeSpan.FromMilliseconds(300));
        Assert.Equal(0, store.Count);
    }

    [Theory]
    [InlineData(true, 100, 100)]
    [InlineData(false, 2, 1)]
    public async Task ConcurrentFirstUses_RespectBothLimits(
        bool distinct,
        int admitted,
        int residents
    )
    {
        var clock = new ManualTimeProvider();
        var store = new InMemoryRateLimitStore(100, clock);
        using var limiter = new DistributedRateLimiter(Options(), "orders", store, clock);
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var attempts = Enumerable
            .Range(0, 1000)
            .Select(async i =>
            {
                await start.Task.ConfigureAwait(false);
                using var lease = await limiter.AcquirePartitionAsync(
                    distinct ? $"order-{i}" : "order",
                    1,
                    Cancellation
                );
                if (!lease.IsAcquired)
                {
                    Assert.Equal(
                        distinct,
                        lease.TryGetMetadata(RateLimitMetadata.FailureKind, out var kind)
                    );
                    if (distinct)
                        Assert.Equal(RateLimitFailureKind.Capacity, kind);
                    else
                        Assert.True(lease.TryGetMetadata(MetadataName.RetryAfter, out _));
                }
                return lease.IsAcquired;
            })
            .ToArray();
        start.SetResult();
        var results = await Task.WhenAll(attempts);
        Assert.Equal(admitted, results.Count(static acquired => acquired));
        Assert.Equal(residents, store.Count);
    }

    [Fact]
    public async Task CancellationAndDegradedProbes_DoNotSpendOrReserve()
    {
        var clock = new ManualTimeProvider();
        var store = new InMemoryRateLimitStore(1, clock);
        var options = Options();
        options.OnUnavailable = RateLimitUnavailableBehavior.Allow;
        using var limiter = new DistributedRateLimiter(options, "orders", store, clock);
        var canceled = new CancellationToken(canceled: true);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await store.AcquireAsync("a", options.TokenBucket, 1, canceled)
        );
        Assert.Equal(0, store.Count);
        using var probe = await limiter.AcquirePartitionAsync("a", 0, Cancellation);
        Assert.True(probe.TryGetMetadata(RateLimitMetadata.RemainingPermits, out var remaining));
        Assert.Equal(2, remaining);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await limiter.AcquirePartitionAsync("a", 1, canceled)
        );
        using var degraded = await limiter.AcquirePartitionAsync("b", 0, Cancellation);
        Assert.True(degraded.IsAcquired);
        Assert.True(degraded.TryGetMetadata(RateLimitMetadata.Degraded, out var allow) && allow);
        Assert.True(degraded.TryGetMetadata(RateLimitMetadata.FailureKind, out var kind));
        Assert.Equal(RateLimitFailureKind.Capacity, kind);
        Assert.False(degraded.TryGetMetadata(RateLimitMetadata.Unavailable, out _));
        using var all = await limiter.AcquirePartitionAsync("a", 2, Cancellation);
        Assert.True(all.IsAcquired);
        Assert.Equal(1, store.Count);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void InvalidCapacity_IsRejectedBeforeStoreSelection(int limit)
    {
        var builder = new ServiceCollection().AddHostLoomRateLimiting();
        Assert.Throws<ArgumentOutOfRangeException>(() => new InMemoryRateLimitStore(limit));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.UseInMemory(limit));
        builder.UseInMemory(1);
        Assert.Throws<InvalidOperationException>(() => builder.UseInMemory());
    }

    [Fact]
    public async Task Profiles_IsolateCapacityAndShareTheRegisteredClock()
    {
        var clock = new ManualTimeProvider();
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddHostLoomRateLimiting(o => o.Namespace = "orders").UseInMemory(1);
        services.AddHostLoomRateLimiting("first", o => o.Namespace = "orders").UseInMemory(1);
        services.AddHostLoomRateLimiting("second", o => o.Namespace = "orders").UseInMemory(2);
        services.AddHostLoomRateLimiting("third", o => o.Namespace = "orders").UseInMemory();
        await using var container = services.BuildServiceProvider();
        var first = container.GetRequiredKeyedService<DistributedRateLimiter>("first");
        var second = container.GetRequiredKeyedService<DistributedRateLimiter>("second");
        var third = container.GetRequiredKeyedService<InMemoryRateLimitStore>("third");
        Assert.Equal(1, container.GetRequiredService<InMemoryRateLimitStore>().MaxPartitions);
        Assert.Null(third.MaxPartitions);
        Assert.Null(new InMemoryRateLimitStore().MaxPartitions);
        using var fixedKey = await first.AcquireAsync(1, Cancellation);
        using var full = await first.AcquirePartitionAsync("a", 1, Cancellation);
        using var other = await second.AcquirePartitionAsync("a", 1, Cancellation);
        using var another = await second.AcquirePartitionAsync("b", 1, Cancellation);
        Assert.True(fixedKey.IsAcquired);
        Assert.False(full.IsAcquired);
        Assert.True(other.IsAcquired && another.IsAcquired);
        clock.Advance(TimeSpan.FromSeconds(2));
        using var expired = await first.AcquirePartitionAsync("a", 1, Cancellation);
        Assert.True(expired.IsAcquired);
        var policy = Options().TokenBucket;
        for (var i = 0; i < 1000; i++)
            _ = await third.AcquireAsync($"order-{i}", policy, 1, Cancellation);
        Assert.Equal(1000, third.Count);
    }
}
