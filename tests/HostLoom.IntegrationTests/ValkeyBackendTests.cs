using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using HostLoom.Caching;
using HostLoom.Caching.DependencyInjection;
using HostLoom.Conformance;
using HostLoom.IntegrationTests.Infrastructure;
using HostLoom.Locking;
using HostLoom.Locking.DependencyInjection;
using HostLoom.Valkey;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ValkeyDotNet;
using Xunit;

namespace HostLoom.IntegrationTests;

public sealed class ValkeyBackendTests
{
    public static bool Available => ValkeyAvailability.Available;
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Theory(Skip = ValkeyAvailability.Skip, SkipUnless = nameof(Available))]
    [InlineData(ValkeyProtocol.Resp2)]
    [InlineData(ValkeyProtocol.Resp3)]
    public async Task Store_PreservesBinaryTtlTagsConditionalAndBulkSemantics(
        ValkeyProtocol protocol
    )
    {
        await using var connection = new ValkeyConnection(ValkeyAvailability.Options(protocol));
        var store = new ValkeyCacheStore(connection);
        var prefix = "valkey-store-" + Guid.NewGuid().ToString("N");
        var key = prefix + ":cache:data:catalog";
        var tag = prefix + ":cache:tag:books";
        var other = prefix + ":cache:tag:music";
        byte[] value = [0, 255, 13, 10, 128];
        try
        {
            Assert.True(
                await store.SetIfAbsentAsync(key, value, TimeSpan.FromSeconds(30), [tag], Token)
            );
            Assert.False(
                await store.SetIfAbsentAsync(
                    key,
                    new byte[] { 1 },
                    TimeSpan.FromSeconds(60),
                    [other],
                    Token
                )
            );
            await store.RemoveByTagAsync(other, Token);
            var read = await store.GetAsync(key, Token);
            Assert.NotNull(read);
            Assert.Equal(value, read.Value.Payload.ToArray());
            Assert.InRange(
                read.Value.RemainingTimeToLive!.Value,
                TimeSpan.FromSeconds(1),
                TimeSpan.FromSeconds(30)
            );
            await store.SetManyAsync(
                [new(key + "2", value), new(key + "3", ReadOnlyMemory<byte>.Empty)],
                TimeSpan.FromSeconds(30),
                Token
            );
            var many = await store.GetManyAsync(
                [key, key + "2", key + "3", key + "missing"],
                Token
            );
            Assert.Equal(3, many.Count);
            Assert.Empty(many[key + "3"].Payload.ToArray());
            await store.RemoveByTagAsync(tag, Token);
            Assert.Null(await store.GetAsync(key, Token));
            Assert.NotNull(await store.GetAsync(key + "2", Token));
            Assert.True((await store.CheckHealthAsync(Token)).IsHealthy);
        }
        finally
        {
            await store.RemoveAsync([key, key + "2", key + "3", tag, other], Token);
        }
    }

    [Theory(Skip = ValkeyAvailability.Skip, SkipUnless = nameof(Available))]
    [InlineData(ValkeyProtocol.Resp2)]
    [InlineData(ValkeyProtocol.Resp3)]
    public async Task Lock_HasOneWinnerAndOwnerCheckedReleaseAndExtension(ValkeyProtocol protocol)
    {
        await using var first = new ValkeyConnection(ValkeyAvailability.Options(protocol));
        await using var second = new ValkeyConnection(ValkeyAvailability.Options(protocol));
        var providers = new[] { new ValkeyLockProvider(first), new ValkeyLockProvider(second) };
        var key = "valkey-lock-" + Guid.NewGuid().ToString("N");
        var lease = TimeSpan.FromSeconds(30);
        var winners = await Task.WhenAll(
            Enumerable
                .Range(0, 32)
                .Select(async i =>
                    (
                        Index: i,
                        Won: await providers[i % 2]
                            .TryAcquireAsync(
                                key,
                                i.ToString(CultureInfo.InvariantCulture),
                                lease,
                                Token
                            )
                    )
                )
        );
        var winner = Assert.Single(winners, item => item.Won);
        var owner = winner.Index.ToString(CultureInfo.InvariantCulture);
        try
        {
            Assert.False(await providers[0].ReleaseAsync(key, "wrong-owner", Token));
            Assert.False(await providers[1].ExtendAsync(key, "wrong-owner", lease, Token));
            Assert.True(await providers[0].ExtendAsync(key, owner, lease, Token));
            Assert.True(await providers[1].ReleaseAsync(key, owner, Token));
            Assert.True(await providers[1].TryAcquireAsync(key, "next-owner", lease, Token));
            Assert.False(await providers[0].ReleaseAsync(key, owner, Token));
            Assert.False(await providers[0].ExtendAsync(key, owner, lease, Token));
        }
        finally
        {
            await providers[0].ReleaseAsync(key, owner, Token);
            await providers[1].ReleaseAsync(key, "next-owner", Token);
        }
    }

    [Fact(Skip = ValkeyAvailability.Skip, SkipUnless = nameof(Available))]
    public async Task UseValkey_ComposesSerializedL2AndLocksThroughContainer()
    {
        var ns = "valkey-di-" + Guid.NewGuid().ToString("N");
        using var log = new LogCapture();
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.AddProvider(log).SetMinimumLevel(LogLevel.Trace));
        services
            .AddHostLoomCaching(options => options.Namespace = ns)
            .UseValkey(options => options.Connection = ValkeyAvailability.Options().Connection)
            .UseSystemTextJson(
                new JsonSerializerOptions { TypeInfoResolver = ValkeyBackendJson.Default }
            );
        services.AddHostLoomLocking(options => options.Namespace = ns).UseValkey();
        await using var container = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true }
        );
        var cache = container.GetRequiredService<ICache>();
        await cache.SetAsync(
            "catalog:eu",
            "books",
            new CacheEntryOptions(TimeSpan.FromSeconds(30)),
            Token
        );
        await using var other = new TieredCache(
            new CachingOptions { Namespace = ns },
            container.GetRequiredService<IDistributedCacheStore>(),
            new SystemTextJsonCacheValueSerializer(
                new JsonSerializerOptions { TypeInfoResolver = ValkeyBackendJson.Default }
            ),
            logger: container.GetRequiredService<ILogger<TieredCache>>()
        );
        var found = await other.TryGetAsync<string>("catalog:eu", Token);
        if (found.Tier != CacheTier.L2)
        {
            // Both caches fail open, so a store failure reads as a miss. A second read tells a
            // failed read from a write that never landed, and the log names what was absorbed.
            var again = await other.TryGetAsync<string>("catalog:eu", Token);
            Assert.Fail(
                $"Expected an L2 hit, got {found}; a second read got {again}. {log.Describe()}"
            );
        }
        Assert.Equal("books", found.Value);
        var locking = container.GetRequiredService<IDistributedLock>();
        await using var handle = await locking.TryAcquireAsync(
            "catalog:eu",
            cancellationToken: Token
        );
        Assert.NotNull(handle);
        Assert.True(handle.IsHeld);
        await cache.RemoveAsync("catalog:eu", Token);
    }

    [Fact(Skip = ValkeyAvailability.Skip, SkipUnless = nameof(Available))]
    public async Task CancelledAcquire_ReleasesTheGrantThatLandsAfterTheCallerGaveUp()
    {
        await using var proxy = new TcpFaultProxy("localhost", ValkeyAvailability.Port);
        var options = ValkeyAvailability.Options();
        options.Connection = new ValkeyClientOptions
        {
            Host = TcpFaultProxy.Host,
            Port = proxy.Port,
            ClientName = options.Connection.ClientName,
        };
        await using var connection = new ValkeyConnection(options);
        var provider = new ValkeyLockProvider(connection);
        var ns = "valkey-late-" + Guid.NewGuid().ToString("N");
        await using var mutex = new DistributedLock(
            new LockingOptions { Namespace = ns },
            provider
        );
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));

        // Connect first: a held handshake reply would fail the connection, not the acquisition.
        Assert.True((await provider.CheckHealthAsync(timeout.Token)).IsHealthy);

        // The SET reaches the server at once; only its reply is held until the caller gave up.
        proxy.HoldReplies();
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token);
        var acquire = mutex
            .TryAcquireAsync(
                "inventory",
                new LockOptions { Lease = TimeSpan.FromSeconds(20) },
                caller.Token
            )
            .AsTask();
        await Task.Delay(TimeSpan.FromMilliseconds(200), timeout.Token);
        Assert.False(acquire.IsCompleted);
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => acquire);
        proxy.ReleaseReplies();

        // The abandoned owner releases the late grant well inside its 20-second lease, so a
        // successor on a direct connection takes the key.
        await using var direct = new ValkeyConnection(ValkeyAvailability.Options());
        var successorProvider = new ValkeyLockProvider(direct);
        await using var successorLock = new DistributedLock(
            new LockingOptions { Namespace = ns },
            successorProvider
        );
        await using var successor = await successorLock.TryAcquireAsync(
            "inventory",
            new LockOptions
            {
                Lease = TimeSpan.FromSeconds(5),
                Retry = LockRetryPolicy.Interval(50, TimeSpan.FromMilliseconds(100)),
            },
            timeout.Token
        );
        Assert.NotNull(successor);
    }

    [Fact(Skip = ValkeyAvailability.Skip, SkipUnless = nameof(Available))]
    public async Task BorrowedOwner_InvalidationUsesItsActualEndpointAndDatabase()
    {
        var actual = ValkeyAvailability.Options().Connection;
        var ns = "valkey-borrowed-" + Guid.NewGuid().ToString("N");
        await using var owner = new ValkeyConnectionOwner(
            new ValkeyConnectionOwnerOptions
            {
                Connection = new ValkeyClientOptions
                {
                    Host = actual.Host,
                    Port = actual.Port,
                    Protocol = actual.Protocol,
                    Database = 2,
                    ClientName = actual.ClientName,
                },
            }
        );
        await using var subscriberConnection = new ValkeyConnection(
            new ValkeyOptions
            {
                ConnectionOwner = owner,
                Connection = new ValkeyClientOptions
                {
                    Host = "localhost",
                    Port = 6379,
                    Database = 0,
                },
            }
        );
        await using var publisherConnection = new ValkeyConnection(
            new ValkeyOptions
            {
                ConnectionOwner = owner,
                Connection = new ValkeyClientOptions
                {
                    Host = actual.Host,
                    Port = actual.Port,
                    Protocol = actual.Protocol,
                    Database = 2,
                },
            }
        );
        await using var subscriber = new ValkeyCacheInvalidationChannel(
            subscriberConnection,
            new CachingOptions { Namespace = ns }
        );
        await using var publisher = new ValkeyCacheInvalidationChannel(
            publisherConnection,
            new CachingOptions { Namespace = ns }
        );
        var received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var subscription = subscriber.Subscribe(message =>
        {
            if (message.Keys.Contains("catalog"))
                received.TrySetResult();
        });
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        await subscriber.StartAsync(timeout.Token);

        await publisher.PublishAsync(new CacheInvalidation(["catalog"], []), timeout.Token);

        await received.Task.WaitAsync(timeout.Token);
        Assert.EndsWith(":db:2", subscriber.ChannelName, StringComparison.Ordinal);
        Assert.EndsWith(":db:2", publisher.ChannelName, StringComparison.Ordinal);
        Assert.True(subscriber.IsSubscribed);
    }

    [Fact(Skip = ValkeyAvailability.Skip, SkipUnless = nameof(Available))]
    public async Task Invalidation_FlushesWhenTheFirstSubscriptionFollowsAFailedAttempt()
    {
        await using var proxy = new TcpFaultProxy("localhost", ValkeyAvailability.Port);
        var options = ValkeyAvailability.Options();
        options.Connection = new ValkeyClientOptions
        {
            Host = TcpFaultProxy.Host,
            Port = proxy.Port,
            ClientName = options.Connection.ClientName,
        };
        await using var connection = new ValkeyConnection(options);
        await using var channel = new ValkeyCacheInvalidationChannel(
            connection,
            new CachingOptions { Namespace = "valkey-first-" + Guid.NewGuid().ToString("N") }
        );
        var flushed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var subscription = channel.Subscribe(message =>
        {
            if (message.FlushAll)
                flushed.TrySetResult();
        });
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(TimeSpan.FromSeconds(20));

        // The first attempts fail while the server is unreachable; the command connection may
        // already be filling the in-process tier by then, and nothing published reached anyone.
        proxy.SetEnabled(false);
        var started = channel.StartAsync(timeout.Token);
        await Task.Delay(TimeSpan.FromMilliseconds(400), timeout.Token);
        Assert.False(started.IsCompleted);
        proxy.SetEnabled(true);
        await started;

        await flushed.Task.WaitAsync(timeout.Token);
        Assert.True(channel.IsSubscribed);
    }

    [Theory(Skip = ValkeyAvailability.Skip, SkipUnless = nameof(Available))]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Invalidation_Probes_survive_a_slow_handler_and_queue_overflow(bool overflow)
    {
        var options = ValkeyAvailability.Options();
        options.InvalidationProbeInterval = TimeSpan.FromMilliseconds(100);
        options.CommandTimeout = TimeSpan.FromMilliseconds(400);
        options.InvalidationQueueCapacity = 2;
        await using var connection = new ValkeyConnection(options);
        await using var channel = new ValkeyCacheInvalidationChannel(
            connection,
            new CachingOptions { Namespace = "valkey-slow-" + Guid.NewGuid().ToString("N") }
        );
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(Token);
        deadline.CancelAfter(TimeSpan.FromSeconds(15));
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var subscription = channel.Subscribe(message =>
        {
            if (message.Keys.Contains("catalog"))
            {
                entered.TrySetResult();
                release.Wait(deadline.Token);
            }
        });
        try
        {
            await channel.StartAsync(deadline.Token);
            await channel.PublishAsync(new CacheInvalidation(["catalog"], []), deadline.Token);
            await entered.Task.WaitAsync(deadline.Token);
            var baseline = channel.ProbesReceived;
            if (overflow)
                for (var i = 0; i < 20; i++)
                    await channel.PublishAsync(
                        new CacheInvalidation(["catalog"], []),
                        deadline.Token
                    );
            await CacheConformance.WaitUntilAsync(() =>
                Task.FromResult(channel.ProbesReceived >= baseline + 6)
            );
            Assert.Equal(0, channel.SubscriberResets);
            Assert.True(channel.IsSubscribed);
        }
        finally
        {
            release.Set();
        }
        if (overflow)
            await CacheConformance.WaitUntilAsync(() =>
                Task.FromResult(channel.DroppedMessages > 0)
            );
    }

    [Fact(Skip = ValkeyAvailability.Skip, SkipUnless = nameof(Available))]
    public async Task Invalidation_ReplacesASubscriberWhoseSocketStoppedDelivering()
    {
        await using var proxy = new TcpFaultProxy("localhost", ValkeyAvailability.Port);
        var options = ValkeyAvailability.Options();
        options.Connection = new ValkeyClientOptions
        {
            Host = TcpFaultProxy.Host,
            Port = proxy.Port,
            ClientName = options.Connection.ClientName,
        };
        options.InvalidationProbeInterval = TimeSpan.FromMilliseconds(200);
        options.CommandTimeout = TimeSpan.FromSeconds(1);
        await using var connection = new ValkeyConnection(options);
        await using var channel = new ValkeyCacheInvalidationChannel(
            connection,
            new CachingOptions { Namespace = "valkey-probe-" + Guid.NewGuid().ToString("N") }
        );
        var flushes = 0;
        var received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var subscription = channel.Subscribe(message =>
        {
            if (message.FlushAll)
                Interlocked.Increment(ref flushes);
            else if (message.Keys.Contains("after-reset"))
                received.TrySetResult();
        });
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        await channel.StartAsync(timeout.Token);
        await CacheConformance.WaitUntilAsync(() => Task.FromResult(channel.ProbesReceived >= 1));
        Assert.Equal(0, channel.SubscriberResets);

        // The subscriber socket stays open but delivers nothing more: the SDK cannot tell, the
        // probe can. The command connection is untouched, so the probe is still published.
        proxy.StallSubscribers();
        await CacheConformance.WaitUntilAsync(
            () => Task.FromResult(channel.SubscriberResets >= 1),
            15
        );
        await CacheConformance.WaitUntilAsync(() => Task.FromResult(channel.IsSubscribed), 15);
        // The replacement subscription flushed the in-process tier before reporting itself.
        Assert.True(Volatile.Read(ref flushes) >= 1);

        while (!received.Task.IsCompleted)
        {
            await channel.PublishAsync(new CacheInvalidation(["after-reset"], []), timeout.Token);
            await Task.WhenAny(
                received.Task,
                Task.Delay(TimeSpan.FromMilliseconds(20), timeout.Token)
            );
            timeout.Token.ThrowIfCancellationRequested();
        }
        await received.Task;
    }

    [Fact(Skip = ValkeyAvailability.Skip, SkipUnless = nameof(Available))]
    public async Task Invalidation_RecoversAfterItsSocketIsClosedAndIsolatesHandlerFailures()
    {
        var options = ValkeyAvailability.Options();
        await using var connection = new ValkeyConnection(options);
        await using var admin = await ValkeyClient.ConnectAsync(
            ValkeyAvailability.Options().Connection,
            Token
        );
        await using var channel = new ValkeyCacheInvalidationChannel(
            connection,
            new CachingOptions { Namespace = "valkey-channel-" + Guid.NewGuid().ToString("N") }
        );
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(TimeSpan.FromSeconds(15));
        var received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var faulty = channel.Subscribe(_ =>
            throw new InvalidOperationException("handler failure")
        );
        using var subscription = channel.Subscribe(message =>
        {
            if (message.Keys.Contains("after-reconnect"))
                received.TrySetResult();
        });
        await channel.StartAsync(timeout.Token);
        var clients = await admin.ExecuteAsync(
            new ValkeyCommand("CLIENT", "LIST", "TYPE", "pubsub"),
            timeout.Token
        );
        var line = Assert.Single(
            clients.AsString()!.Split('\n', StringSplitOptions.RemoveEmptyEntries),
            item => item.Split(' ').Contains("name=" + options.Connection.ClientName)
        );
        var id = line.Split(' ').Single(item => item.StartsWith("id=", StringComparison.Ordinal))[
            3..
        ];
        await admin.ExecuteAsync(new ValkeyCommand("CLIENT", "KILL", "ID", id), timeout.Token);
        // Wait for an acknowledged replacement connection, not a fixed reconnect delay.
        while (true)
        {
            var current = await admin.ExecuteAsync(
                new ValkeyCommand("CLIENT", "LIST", "TYPE", "pubsub"),
                timeout.Token
            );
            if (
                current
                    .AsString()!
                    .Split('\n')
                    .Any(item =>
                        item.Split(' ').Contains("name=" + options.Connection.ClientName)
                        && !item.Split(' ').Contains("id=" + id)
                    )
            )
                break;
            await Task.Delay(TimeSpan.FromMilliseconds(20), timeout.Token);
        }
        while (!received.Task.IsCompleted)
        {
            await channel.PublishAsync(
                new CacheInvalidation(["after-reconnect"], []),
                timeout.Token
            );
            await Task.WhenAny(
                received.Task,
                Task.Delay(TimeSpan.FromMilliseconds(20), timeout.Token)
            );
            timeout.Token.ThrowIfCancellationRequested();
        }
        await received.Task;
        Assert.True(channel.IsSubscribed);
    }

    [Fact(Skip = ValkeyAvailability.Skip, SkipUnless = nameof(Available))]
    public async Task Invalidation_OverflowIsCountedAndDeliveryContinues()
    {
        var options = ValkeyAvailability.Options();
        options.InvalidationQueueCapacity = 1;
        await using var connection = new ValkeyConnection(options);
        await using var channel = new ValkeyCacheInvalidationChannel(
            connection,
            new CachingOptions { Namespace = "valkey-overflow-" + Guid.NewGuid().ToString("N") }
        );
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        using var release = new ManualResetEventSlim();
        var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var completed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var subscription = channel.Subscribe(message =>
        {
            if (message.Keys.Contains("block"))
            {
                blocked.TrySetResult();
                release.Wait(timeout.Token);
            }
            if (message.Keys.Contains("sentinel"))
                completed.TrySetResult();
        });
        await channel.StartAsync(timeout.Token);
        try
        {
            await channel.PublishAsync(new CacheInvalidation(["block"], []), timeout.Token);
            await blocked.Task.WaitAsync(timeout.Token);
            // The callback is deliberately blocked: the SDK reader must keep draining and bound its queue.
            for (var i = 0; i < 100; i++)
                await channel.PublishAsync(new CacheInvalidation(["catalog"], []), timeout.Token);
        }
        finally
        {
            release.Set();
        }
        while (!completed.Task.IsCompleted || channel.DroppedMessages == 0)
        {
            await channel.PublishAsync(new CacheInvalidation(["sentinel"], []), timeout.Token);
            await Task.Delay(TimeSpan.FromMilliseconds(10), timeout.Token);
        }
        Assert.True(channel.DroppedMessages > 0);
        Assert.True(channel.IsSubscribed);
    }

    [Theory(Skip = ValkeyAvailability.Skip, SkipUnless = nameof(Available))]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Invalid_tag_type_leaves_the_value_and_other_indexes_untouched(
        bool conditional
    )
    {
        var options = ValkeyAvailability.Options();
        await using var connection = new ValkeyConnection(options);
        await using var admin = await ValkeyClient.ConnectAsync(options.Connection, Token);
        var store = new ValkeyCacheStore(connection);
        var prefix = $"catalog:{Guid.NewGuid():N}:cache:";
        var data = prefix + "data:item";
        var tag = prefix + "tag:books";
        var invalid = prefix + "tag:music";
        try
        {
            await admin.ExecuteAsync(
                new ValkeyCommand("SET", invalid, "invalid", "PX", 30000),
                Token
            );
            await Assert.ThrowsAsync<CacheStoreException>(async () =>
            {
                if (conditional)
                    await store.SetIfAbsentAsync(
                        data,
                        new byte[] { 1 },
                        TimeSpan.FromMinutes(1),
                        [tag, invalid],
                        Token
                    );
                else
                    await store.SetAsync(
                        data,
                        new byte[] { 1 },
                        TimeSpan.FromMinutes(1),
                        [tag, invalid],
                        Token
                    );
            });
            Assert.Equal(
                0,
                (await admin.ExecuteAsync(new ValkeyCommand("EXISTS", data, tag), Token)).AsInt64()
            );
        }
        finally
        {
            await admin.ExecuteAsync(new ValkeyCommand("DEL", data, tag, invalid), Token);
        }
    }

    [Fact(Skip = ValkeyAvailability.Skip, SkipUnless = nameof(Available))]
    public async Task PipelineServerError_IsReportedAndConnectionRemainsUsable()
    {
        var options = ValkeyAvailability.Options();
        await using var connection = new ValkeyConnection(options);
        await using var admin = await ValkeyClient.ConnectAsync(options.Connection, Token);
        var store = new ValkeyCacheStore(connection);
        var key = "valkey-wrong-type-" + Guid.NewGuid().ToString("N");
        try
        {
            await admin.ExecuteAsync(new ValkeyCommand("SADD", key, "books"), Token);
            await admin.ExecuteAsync(new ValkeyCommand("PEXPIRE", key, 30_000), Token);
            var failure = await Assert.ThrowsAsync<CacheStoreException>(() =>
                store.GetManyAsync([key, key + ":missing"], Token).AsTask()
            );
            Assert.Equal(CacheFailureKind.Other, failure.Kind);
            Assert.IsType<ValkeyServerException>(failure.InnerException);
            Assert.True((await store.CheckHealthAsync(Token)).IsHealthy);
        }
        finally
        {
            await store.RemoveAsync([key], Token);
        }
    }
}

[JsonSerializable(typeof(string))]
internal sealed partial class ValkeyBackendJson : JsonSerializerContext;
