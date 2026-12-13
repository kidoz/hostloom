using HostLoom.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Xunit;
using static HostLoom.Tests.PublishSubscribeTests;

namespace HostLoom.Tests;

public sealed class OutboxTests
{
    [Fact]
    public async Task Requeue_preserves_a_newer_claim_with_the_same_id()
    {
        var clock = new TestClock();
        var store = new InMemoryOutboxStore(clock);
        var ct = TestContext.Current.CancellationToken;
        var lease = TimeSpan.FromMinutes(1);
        var old = Message("orders", clock, payload: 1);
        var current = Message("orders", clock, payload: 2) with { MessageId = old.MessageId };
        await store.AppendAsync(old, ct);
        await store.MarkDeadLetteredAsync(
            Assert.Single(await store.ClaimAsync(1, lease, ct)),
            "failed",
            ct
        );
        await store.AppendAsync(current, ct);
        var claim = Assert.Single(await store.ClaimAsync(1, lease, ct));
        Assert.False(store.Requeue(old.MessageId));
        Assert.Equal(old.Frame, Assert.Single(store.DeadLettered).Frame);
        await store.MarkPublishedAsync(claim, ct);
        Assert.Equal(current.Frame, Assert.Single(store.Published).Frame);
        Assert.True(store.Requeue(old.MessageId));
        Assert.Equal(old.Frame, Assert.Single(store.Pending).Frame);
    }

    [Fact]
    public async Task The_in_memory_store_claims_in_enqueue_order_and_honours_leases()
    {
        var clock = new TestClock();
        var store = new InMemoryOutboxStore(clock);
        var first = Message("orders", clock);
        var second = Message("orders", clock);
        await store.AppendAsync(first, TestContext.Current.CancellationToken);
        await store.AppendAsync(second, TestContext.Current.CancellationToken);

        var claimed = await store.ClaimAsync(
            10,
            TimeSpan.FromMinutes(1),
            TestContext.Current.CancellationToken
        );
        Assert.Equal([first.MessageId, second.MessageId], claimed.Select(m => m.Message.MessageId));
        Assert.Empty(
            await store.ClaimAsync(
                10,
                TimeSpan.FromMinutes(1),
                TestContext.Current.CancellationToken
            )
        );

        clock.Advance(TimeSpan.FromMinutes(1));
        var again = await store.ClaimAsync(
            2,
            TimeSpan.FromMinutes(1),
            TestContext.Current.CancellationToken
        );
        Assert.Equal([first.MessageId, second.MessageId], again.Select(m => m.Message.MessageId));

        var stale = claimed[0];
        var ct = TestContext.Current.CancellationToken;
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await store.MarkFailedAsync(stale, "failed", clock.GetUtcNow(), ct)
        );
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await store.MarkDeadLetteredAsync(stale, "failed", ct)
        );
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await store.MarkPublishedAsync(stale, ct)
        );
        Assert.Equal(0, store.Pending[0].Attempts);
        Assert.Empty(store.DeadLettered);
        Assert.Empty(await store.ClaimAsync(2, TimeSpan.FromMinutes(1), ct));

        await store.MarkPublishedAsync(again[0], TestContext.Current.CancellationToken);
        await store.MarkFailedAsync(
            again[1],
            "System.IO.IOException",
            clock.GetUtcNow(),
            TestContext.Current.CancellationToken
        );
        Assert.Equal([first.MessageId], store.Published.Select(m => m.MessageId));
        var pending = Assert.Single(store.Pending);
        Assert.Equal(second.MessageId, pending.MessageId);
        Assert.Equal(1, pending.Attempts);
        Assert.Equal("System.IO.IOException", store.LastError);
        // The failure released the lease and its next attempt is due, so the message is claimable at once.
        Assert.Single(
            await store.ClaimAsync(
                10,
                TimeSpan.FromMinutes(1),
                TestContext.Current.CancellationToken
            )
        );
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await store.AppendAsync(second, TestContext.Current.CancellationToken)
        );
    }

    [Fact]
    public async Task A_slow_publish_leaves_the_rest_of_its_batch_for_a_new_lease()
    {
        var clock = new TestClock();
        var store = new InMemoryOutboxStore(clock);
        var lease = TimeSpan.FromSeconds(10);
        var broker = new RecordingEventBroker { OnPublish = () => clock.Advance(lease / 2) };
        var ct = TestContext.Current.CancellationToken;
        await store.AppendAsync(Message("orders", clock), ct);
        await store.AppendAsync(Message("orders", clock), ct);
        await using var relay = new OutboxRelay(
            store,
            broker,
            new OutboxOptions { BatchSize = 2, ClaimLease = lease },
            clock
        );
        Assert.Equal(1, await relay.DrainAsync(ct));
        Assert.Single(store.Pending);
        Assert.Equal(0, await relay.DrainAsync(ct));
        clock.Advance(lease / 2);
        Assert.Equal(1, await relay.DrainAsync(ct));
        Assert.Empty(store.Pending);
    }

    [Fact]
    public async Task Drain_publishes_frames_unchanged_and_stops_at_a_failure()
    {
        var clock = new TestClock();
        var store = new InMemoryOutboxStore(clock);
        var broker = new RecordingEventBroker();
        for (var i = 0; i < 5; i++)
        {
            await store.AppendAsync(
                Message("orders", clock, payload: (byte)i),
                TestContext.Current.CancellationToken
            );
        }

        await using var relay = new OutboxRelay(
            store,
            broker,
            new OutboxOptions { BatchSize = 2 },
            clock
        );
        clock.Advance(TimeSpan.FromSeconds(3));
        var published = await relay.DrainAsync(TestContext.Current.CancellationToken);

        Assert.Equal(5, published);
        Assert.Equal(5, broker.Published.Count);
        Assert.Equal([0, 1, 2, 3, 4], broker.Published.Select(p => p.Frame.Span[0]));
        Assert.All(broker.Published, p => Assert.Equal("orders", p.Topic.Value));
        Assert.Empty(store.Pending);
        Assert.Equal(5, relay.Published);

        broker.FailNext = new InvalidOperationException("broker down");
        var failed = Message("orders", clock, payload: 5);
        var untried = Message("orders", clock, payload: 6);
        var unclaimed = Message("orders", clock, payload: 7);
        await store.AppendAsync(failed, TestContext.Current.CancellationToken);
        await store.AppendAsync(untried, TestContext.Current.CancellationToken);
        await store.AppendAsync(unclaimed, TestContext.Current.CancellationToken);

        // The failed message stays pending with the failure's type (never its message), and the
        // drain stops at it: the second message of its batch is neither tried nor charged an
        // attempt, and the third was never claimed.
        Assert.Equal(0, await relay.DrainAsync(TestContext.Current.CancellationToken));
        Assert.Equal(5, broker.Published.Count);
        Assert.Equal([1, 0, 0], store.Pending.Select(m => m.Attempts));
        Assert.Equal([true, false, false], store.Pending.Select(m => m.NextAttemptAt is not null));
        Assert.Equal(typeof(InvalidOperationException).FullName, store.LastError);
        Assert.Equal(1, relay.Failed);

        // The failed message is held back for the first retry delay, and the untried one is still
        // under this relay's claim, so the next drain's single-message probe finds only the third.
        // Once that goes out, the relay publishes the untried one it holds without waiting for
        // its lease to expire.
        Assert.Equal(
            clock.GetUtcNow() + new OutboxOptions().RetryDelay,
            store.Pending[0].NextAttemptAt
        );
        Assert.Equal(2, await relay.DrainAsync(TestContext.Current.CancellationToken));
        Assert.Equal([failed.MessageId], store.Pending.Select(m => m.MessageId));
        clock.Advance(new OutboxOptions().RetryDelay);
        Assert.Equal(1, await relay.DrainAsync(TestContext.Current.CancellationToken));
        Assert.Empty(store.Pending);
        Assert.Equal([0, 1, 2, 3, 4, 7, 6, 5], broker.Published.Select(p => p.Frame.Span[0]));
        Assert.Equal(1, relay.Failed);
    }

    [Fact]
    public async Task The_loop_drains_when_woken_and_at_every_poll_interval()
    {
        var clock = new TestClock();
        var store = new InMemoryOutboxStore(clock);
        var broker = new RecordingEventBroker();
        await using var relay = new OutboxRelay(
            store,
            broker,
            new OutboxOptions { PollInterval = TimeSpan.FromSeconds(5) },
            clock
        );
        await relay.StartAsync(TestContext.Current.CancellationToken);
        await TestWait.WaitUntilAsync(() => clock.PendingTimers == 1);

        await store.AppendAsync(Message("orders", clock), TestContext.Current.CancellationToken);
        relay.Wake();
        await broker.WaitForAsync(1);
        await TestWait.WaitUntilAsync(() => store.Pending.Count == 0);
        Assert.Empty(store.Pending);

        await TestWait.WaitUntilAsync(() => clock.PendingTimers == 1);
        await store.AppendAsync(Message("orders", clock), TestContext.Current.CancellationToken);
        clock.Advance(TimeSpan.FromSeconds(5));
        await broker.WaitForAsync(2);

        await relay.StopAsync(TestContext.Current.CancellationToken);
        Assert.Equal(0, clock.PendingTimers);
        await relay.DisposeAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            relay.StartAsync(TestContext.Current.CancellationToken)
        );
    }

    [Fact]
    public async Task A_poll_interval_past_the_timer_ceiling_is_clamped_and_the_loop_still_drains()
    {
        var clock = new TestClock();
        var store = new InMemoryOutboxStore(clock);
        var broker = new RecordingEventBroker();
        await using var relay = new OutboxRelay(
            store,
            broker,
            new OutboxOptions { PollInterval = TimeSpan.FromDays(60) },
            clock
        );
        await relay.StartAsync(TestContext.Current.CancellationToken);
        await TestWait.WaitUntilAsync(() => clock.PendingTimers == 1);

        await store.AppendAsync(Message("orders", clock), TestContext.Current.CancellationToken);
        relay.Wake();
        await broker.WaitForAsync(1);
        await TestWait.WaitUntilAsync(() => store.Pending.Count == 0);
        Assert.Empty(store.Pending);

        // The clamped timer fires just under 49.7 days out, not the configured sixty.
        await TestWait.WaitUntilAsync(() => clock.PendingTimers == 1);
        await store.AppendAsync(Message("orders", clock), TestContext.Current.CancellationToken);
        clock.Advance(TimeSpan.FromMilliseconds(uint.MaxValue - 1));
        await broker.WaitForAsync(2);

        await relay.StopAsync(TestContext.Current.CancellationToken);
        Assert.Equal(0, clock.PendingTimers);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_published_event_reaches_its_subscribers_through_the_outbox(bool named)
    {
        var received = new Received();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(received);
        var loom = builder
            .Services.AddHostLoom()
            .UseInMemory()
            .UseInMemoryOutbox()
            .AddSubscriber<OrderPlaced, AuditHandler>("orders", "audit")
            .AddSubscriber<OrderPlaced, ShippingHandler>("orders", "shipping");
        if (named)
            loom.AddMessageName<OrderPlaced>("order.placed");
        using var host = builder.Build();
        await host.StartAsync(TestContext.Current.CancellationToken);

        await host
            .Services.GetRequiredService<IPublishEndpoint>()
            .PublishAsync("orders", new OrderPlaced("A-1"), TestContext.Current.CancellationToken);

        // Publishing returned when the append did; the relay delivers shortly after, and marks the
        // message published only once the broker has taken it, which can be after both handlers ran.
        var store = host.Services.GetRequiredService<InMemoryOutboxStore>();
        await TestWait.WaitUntilAsync(() =>
            received.Sorted().Count == 2 && store.Published.Count == 1
        );
        Assert.Equal(["audit:A-1", "shipping:A-1"], received.Sorted());
        Assert.Empty(store.Pending);
        var published = Assert.Single(store.Published);
        Assert.Equal("orders", published.Topic);
        if (named)
        {
            Assert.Equal("order.placed", published.MessageType);
            using var frame = System.Text.Json.JsonDocument.Parse(published.Frame);
            Assert.Equal("order.placed", frame.RootElement.GetProperty("messageType").GetString());
        }
        else
            Assert.EndsWith(nameof(OrderPlaced), published.MessageType, StringComparison.Ordinal);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task A_scoped_store_appends_from_the_publisher_scope_and_relays_from_its_own()
    {
        var builder = Host.CreateApplicationBuilder();
        var shared = new InMemoryOutboxStore();
        builder.Services.AddSingleton(shared);
        builder.Services.AddSingleton<ScopeLog>();
        builder.Services.AddSingleton(new Received());
        builder
            .Services.AddHostLoom()
            .UseInMemory()
            .UseOutbox<ScopedStore>()
            .AddSubscriber<OrderPlaced, AuditHandler>("orders", "audit");
        using var host = builder.Build();
        await host.StartAsync(TestContext.Current.CancellationToken);
        var log = host.Services.GetRequiredService<ScopeLog>();

        object? appendStore;
        await using (var scope = host.Services.CreateAsyncScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
            var store = scope.ServiceProvider.GetRequiredService<IOutboxStore>();
            await publisher.PublishAsync(
                "orders",
                new OrderPlaced("A-2"),
                TestContext.Current.CancellationToken
            );

            var append = Assert.Single(log.Entries, e => e.Operation == "append");
            Assert.Same(store, append.Store);
            appendStore = append.Store;
        }

        await TestWait.WaitUntilAsync(() => shared.Published.Count == 1);
        var claims = log.Entries.Where(e => e.Operation == "claim").ToList();
        Assert.NotEmpty(claims);
        Assert.All(claims, claim => Assert.NotSame(appendStore, claim.Store));
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task The_outbox_needs_a_transport_that_publishes_and_valid_options()
    {
        var requestOnly = Host.CreateApplicationBuilder();
        requestOnly.Services.AddHostLoom().UseTransport<RequestOnlyBroker>().UseInMemoryOutbox();
        using var requestOnlyHost = requestOnly.Build();
        var unsupported = await Assert.ThrowsAsync<NotSupportedException>(async () =>
            await requestOnlyHost.StartAsync(TestContext.Current.CancellationToken)
        );
        Assert.Contains(nameof(IEventBroker), unsupported.Message, StringComparison.Ordinal);

        var invalid = Host.CreateApplicationBuilder();
        invalid.Services.AddHostLoom().UseInMemory().UseInMemoryOutbox(o => o.BatchSize = 0);
        using var invalidHost = invalid.Build();
        var failure = Assert.Throws<OptionsValidationException>(() =>
            invalidHost.Services.GetRequiredService<IOptions<OutboxOptions>>().Value
        );
        Assert.Contains("Outbox:BatchSize", failure.Message, StringComparison.Ordinal);
        Assert.Throws<ArgumentException>(() =>
            new OutboxRelay(
                new InMemoryOutboxStore(),
                new RecordingEventBroker(),
                new OutboxOptions { PollInterval = TimeSpan.Zero }
            )
        );
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public void Enabling_the_outbox_twice_is_refused(bool firstInMemory, bool secondInMemory)
    {
        var services = new ServiceCollection();
        Enable(services.AddHostLoom(), firstInMemory);

        // The second call's store would be dropped without a word and its options merged into
        // the first's, so it is refused like a second inbox.
        var exception = Assert.Throws<InvalidOperationException>(() =>
            Enable(services.AddHostLoom(), secondInMemory)
        );

        Assert.Contains("UseOutbox", exception.Message, StringComparison.Ordinal);
        Assert.Single(services, descriptor => descriptor.ServiceType == typeof(IOutboxStore));

        static void Enable(HostLoomBuilder builder, bool inMemory) =>
            _ = inMemory
                ? builder.UseInMemoryOutbox()
                : builder.UseOutbox<ScopedStore>(options => options.BatchSize = 5);
    }

    [Fact]
    public async Task The_in_memory_store_keeps_only_the_most_recent_published_messages()
    {
        var clock = new TestClock();
        var bounded = new InMemoryOutboxStore(clock) { PublishedCapacity = 2 };
        var none = new InMemoryOutboxStore(clock) { PublishedCapacity = 0 };
        var unbounded = new InMemoryOutboxStore(clock);
        List<Guid> ids = [];
        for (var i = 0; i < 3; i++)
        {
            var message = Message("orders", clock, payload: (byte)i);
            ids.Add(message.MessageId);
            foreach (var store in new[] { bounded, none })
            {
                await store.AppendAsync(message, TestContext.Current.CancellationToken);
                await store.MarkPublishedAsync(
                    Assert.Single(
                        await store.ClaimAsync(
                            1,
                            TimeSpan.FromMinutes(1),
                            TestContext.Current.CancellationToken
                        )
                    ),
                    TestContext.Current.CancellationToken
                );
            }
        }

        // The oldest published message is forgotten first; a published message is never claimed
        // again, so forgetting it changes nothing the relay depends on.
        Assert.Equal(ids[1..], bounded.Published.Select(m => m.MessageId));
        Assert.Empty(none.Published);
        Assert.Empty(bounded.Pending);
        Assert.Empty(none.Pending);
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new InMemoryOutboxStore { PublishedCapacity = -1 }
        );

        // The default is bounded too, so a long-running single-process deployment does not keep
        // every frame it ever relayed.
        var capacity = unbounded.PublishedCapacity;
        Assert.InRange(capacity, 1, 100_000);
        for (var i = 0; i <= capacity; i++)
        {
            var message = Message("orders", clock);
            await unbounded.AppendAsync(message, TestContext.Current.CancellationToken);
            await unbounded.MarkPublishedAsync(
                Assert.Single(
                    await unbounded.ClaimAsync(
                        1,
                        TimeSpan.FromMinutes(1),
                        TestContext.Current.CancellationToken
                    )
                ),
                TestContext.Current.CancellationToken
            );
        }

        Assert.Equal(capacity, unbounded.Published.Count);
    }

    [Fact]
    public async Task The_in_memory_store_keeps_only_the_most_recent_dead_letters()
    {
        var clock = new TestClock();
        var bounded = new InMemoryOutboxStore(clock) { DeadLetteredCapacity = 2 };
        var none = new InMemoryOutboxStore(clock) { DeadLetteredCapacity = 0 };
        var unbounded = new InMemoryOutboxStore(clock);
        List<Guid> ids = [];
        for (var i = 0; i < 3; i++)
        {
            var message = Message("orders", clock, payload: (byte)i);
            ids.Add(message.MessageId);
            foreach (var store in new[] { bounded, none })
            {
                await store.AppendAsync(message, TestContext.Current.CancellationToken);
                await store.MarkDeadLetteredAsync(
                    Assert.Single(
                        await store.ClaimAsync(
                            1,
                            TimeSpan.FromMinutes(1),
                            TestContext.Current.CancellationToken
                        )
                    ),
                    "System.IO.IOException",
                    TestContext.Current.CancellationToken
                );
            }
        }

        Assert.Equal(ids[1..], bounded.DeadLettered.Select(m => m.MessageId));
        Assert.Empty(none.DeadLettered);
        Assert.False(bounded.Requeue(ids[0]));
        Assert.True(bounded.Requeue(ids[1]));
        Assert.Equal(ids[1], Assert.Single(bounded.Pending).MessageId);
        Assert.Equal(ids[2], Assert.Single(bounded.DeadLettered).MessageId);
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new InMemoryOutboxStore { DeadLetteredCapacity = -1 }
        );

        var capacity = unbounded.DeadLetteredCapacity;
        Assert.InRange(capacity, 1, 100_000);
        for (var i = 0; i <= capacity; i++)
        {
            var message = Message("orders", clock);
            await unbounded.AppendAsync(message, TestContext.Current.CancellationToken);
            await unbounded.MarkDeadLetteredAsync(
                Assert.Single(
                    await unbounded.ClaimAsync(
                        1,
                        TimeSpan.FromMinutes(1),
                        TestContext.Current.CancellationToken
                    )
                ),
                "System.IO.IOException",
                TestContext.Current.CancellationToken
            );
        }

        Assert.Equal(capacity, unbounded.DeadLettered.Count);
    }

    private static OutboxMessage Message(string topic, TimeProvider clock, byte payload = 0) =>
        new()
        {
            MessageId = Guid.NewGuid(),
            Topic = topic,
            MessageType = "tests:Order",
            Frame = new byte[] { payload },
            EnqueuedAt = clock.GetUtcNow(),
        };

    public sealed class ScopeLog
    {
        private readonly Lock _gate = new();
        private readonly List<(string Operation, object? Store)> _entries = [];

        public IReadOnlyList<(string Operation, object? Store)> Entries
        {
            get
            {
                lock (_gate)
                {
                    return [.. _entries];
                }
            }
        }

        public void Record(string operation, object store)
        {
            lock (_gate)
            {
                _entries.Add((operation, store));
            }
        }
    }

    /// <summary>A scoped store over one shared in-memory store, recording which instance handled each call.</summary>
    public sealed class ScopedStore(InMemoryOutboxStore inner, ScopeLog log) : IOutboxStore
    {
        public ValueTask AppendAsync(
            OutboxMessage message,
            CancellationToken cancellationToken = default
        )
        {
            log.Record("append", this);
            return inner.AppendAsync(message, cancellationToken);
        }

        public ValueTask<IReadOnlyList<OutboxClaim>> ClaimAsync(
            int batchSize,
            TimeSpan lease,
            CancellationToken cancellationToken = default
        )
        {
            log.Record("claim", this);
            return inner.ClaimAsync(batchSize, lease, cancellationToken);
        }

        public ValueTask MarkPublishedAsync(
            OutboxClaim claim,
            CancellationToken cancellationToken = default
        ) => inner.MarkPublishedAsync(claim, cancellationToken);

        public ValueTask MarkFailedAsync(
            OutboxClaim claim,
            string error,
            DateTimeOffset nextAttemptAt,
            CancellationToken cancellationToken = default
        ) => inner.MarkFailedAsync(claim, error, nextAttemptAt, cancellationToken);

        public ValueTask MarkDeadLetteredAsync(
            OutboxClaim claim,
            string error,
            CancellationToken cancellationToken = default
        ) => inner.MarkDeadLetteredAsync(claim, error, cancellationToken);
    }

    internal sealed class RecordingEventBroker : IEventBroker
    {
        private readonly Lock _gate = new();
        private readonly List<(RequestAddress Topic, ReadOnlyMemory<byte> Frame)> _published = [];
        private readonly SemaphoreSlim _signal = new(0);

        public Action? OnPublish { get; init; }

        public Exception? FailNext { get; set; }

        public IReadOnlyList<(RequestAddress Topic, ReadOnlyMemory<byte> Frame)> Published
        {
            get
            {
                lock (_gate)
                {
                    return [.. _published];
                }
            }
        }

        public ValueTask<IAsyncDisposable> SubscribeAsync(
            RequestAddress topic,
            string subscription,
            EventFrameHandler handler,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public ValueTask PublishAsync(
            RequestAddress topic,
            ReadOnlyMemory<byte> frame,
            CancellationToken cancellationToken
        )
        {
            OnPublish?.Invoke();
            if (FailNext is { } failure)
            {
                FailNext = null;
                throw failure;
            }

            lock (_gate)
            {
                _published.Add((topic, frame));
            }

            _signal.Release();
            return ValueTask.CompletedTask;
        }

        public async Task WaitForAsync(int count)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (Published.Count < count)
            {
                await _signal.WaitAsync(timeout.Token);
            }
        }
    }
}
