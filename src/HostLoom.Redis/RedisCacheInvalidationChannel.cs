using System.Text;
using System.Threading.Channels;
using HostLoom.Caching;
using HostLoom.Redis.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;

namespace HostLoom.Redis;

/// <summary>
/// Cross-instance invalidation on Redis. The explicit pub/sub channel
/// <c>{namespace}:cache:invalidate</c> is always subscribed and carries what
/// <c>RemoveAsync</c> and <c>RemoveByTagAsync</c> publish. On top of it,
/// <see cref="CacheInvalidationOptions.Mode"/> adds one server-side transport: client tracking
/// (<c>CLIENT TRACKING ON REDIRECT … BCAST PREFIX</c> to this process's subscriber connection,
/// covering namespace entries populated by reads or writes) or keyspace notifications for
/// the filtered prefixes (which need <c>notify-keyspace-events Kg$xe</c> on the server).
/// <c>Auto</c> picks tracking on Redis 6.0 or later and broadcast below that.
/// </summary>
/// <remarks>
/// StackExchange.Redis re-establishes pub/sub subscriptions on its own after a reconnect; the
/// tracking registration is local to each server connection and is re-issued on reconnects and
/// topology changes, including on replicas before promotion. A reconnect also delivers
/// <see cref="CacheInvalidation.Flush"/> to this process's subscribers when
/// <see cref="CacheInvalidationOptions.FlushLocalOnReconnect"/> is set, because nothing published
/// during the outage was received.
/// Reconnects are counted on <c>hostloom.cache.invalidation.resubscribed</c>. The subscription is
/// retried with exponential backoff while Redis is unreachable, and a mode that cannot be enabled
/// after <see cref="RedisOptions.MaxClientCommandRetries"/> attempts leaves the explicit channel
/// as the only fan-out until a later reconnect or topology refresh retries registration.
/// Each subscription attaches one handler owned by this channel; a failed attempt detaches its
/// handler before the next, and disposal detaches every handler the channel attached while leaving
/// other subscriptions on a shared multiplexer in place.
/// </remarks>
public sealed partial class RedisCacheInvalidationChannel
    : ICacheInvalidationChannel,
        IAsyncDisposable
{
    private const string FormatMarker = "v1";
    private const char FlushLine = '*';

    /// <summary>Largest explicit message accepted, in bytes as published; larger ones are dropped unread.</summary>
    internal const int MaxPayloadBytes = 1_048_576;

    /// <summary>Most keys and tags together in one explicit message.</summary>
    internal const int MaxItems = 10_000;

    private static readonly TimeSpan MaxRetryDelay = TimeSpan.FromSeconds(30);

    private readonly RedisConnection _connection;
    private readonly CachingOptions _options;
    private readonly RedisKeyLayout _layout;
    private readonly RedisChannel _channel;
    private readonly ILogger _logger;
    private readonly TimeProvider _clock;
    private readonly Lock _gate = new();
    private readonly List<Action<CacheInvalidation>> _handlers = [];
    private readonly CancellationTokenSource _disposal = new();
    private Task? _subscribing;
    private Task? _receiving;
    private Task? _disposing;
    private readonly SemaphoreSlim _trackingRefresh = new(0, 1);

    // Everything the subscriptions deliver, applied by one reader. The queue is bounded so a
    // chatty server or a stalled reader cannot grow memory without limit; a full queue drops the
    // incoming message while DropWrite still reports the write as successful, so the drop
    // callback is the only place the loss is observable. Created in the constructor because the
    // bound comes from the options. The subscription worker alone attaches and records handlers
    // until disposal has joined it.
    private readonly Channel<ReceivedMessage> _received;
    private readonly List<OwnedSubscription> _owned = [];
    private readonly HashSet<string> _keyspacePatterns = new(StringComparer.Ordinal);
    private OwnedSubscription? _explicitSubscription;
    private OwnedSubscription? _trackingSubscription;
    private long _trackingInitialisations;
    private int _trackingRecoveryPending;
    private long _malformed;
    private long _dropped;
    private int _disposed;
    private IConnectionMultiplexer? _transportMultiplexer;

    internal string? Profile { get; init; }

    internal bool EnforceSingleProfileTransport { get; init; }

    /// <summary>Creates the channel for the namespace in <paramref name="options"/> over the shared connection.</summary>
    public RedisCacheInvalidationChannel(
        RedisConnection connection,
        CachingOptions options,
        ILogger<RedisCacheInvalidationChannel>? logger = null
    )
        : this(connection, options, logger, TimeProvider.System) { }

    /// <summary>Creates the channel with a clock for subscription stability and retry delays.</summary>
    public RedisCacheInvalidationChannel(
        RedisConnection connection,
        CachingOptions options,
        ILogger<RedisCacheInvalidationChannel>? logger,
        TimeProvider? timeProvider
    )
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.Namespace);
        _connection = connection;
        _options = options;
        _layout = new RedisKeyLayout(
            options.Namespace,
            connection.Options.UseHashTags,
            options.PayloadVersion
        );
        _channel = RedisChannel.Literal(options.Namespace + ":cache:invalidate");
        _logger = logger ?? NullLogger<RedisCacheInvalidationChannel>.Instance;
        _clock = timeProvider ?? TimeProvider.System;
        _received = Channel.CreateBounded<ReceivedMessage>(
            new BoundedChannelOptions(options.Invalidation.MaxPending)
            {
                FullMode = BoundedChannelFullMode.DropWrite,
                SingleReader = true,
                AllowSynchronousContinuations = false,
            },
            // DropWrite discards the item and still reports the write as successful, so this
            // callback is the only place the loss is observable.
            itemDropped: _ => ReportDroppedMessage()
        );
        _connection.Restored += OnRestored;
        _connection.SubscriptionRestored += OnSubscriptionRestored;
        _connection.TopologyChanged += OnTopologyChanged;
    }

    /// <summary>The explicit channel name every instance of the namespace subscribes to.</summary>
    public string ChannelName => _channel.ToString();

    /// <summary>Whether the explicit subscription is currently established.</summary>
    public bool IsSubscribed { get; private set; }

    /// <summary>The server-side transport in effect, once the subscription exists.</summary>
    public RedisInvalidationTransport Transport { get; private set; } =
        RedisInvalidationTransport.Pending;

    /// <summary>Successful tracking registration passes, including reconnects and topology refreshes.</summary>
    public long TrackingInitialisations => Interlocked.Read(ref _trackingInitialisations);

    /// <summary>
    /// Explicit messages dropped without dispatch because they exceeded
    /// <see cref="MaxPayloadBytes"/> or <see cref="MaxItems"/>, or carried a key or tag the kernel
    /// would reject. Also counted on <c>hostloom.redis.invalidation.malformed</c>.
    /// </summary>
    public long MalformedMessages => Interlocked.Read(ref _malformed);

    /// <summary>
    /// Received messages dropped without dispatch because the fan-in queue had reached
    /// <see cref="CacheInvalidationOptions.MaxPending"/>. The in-process entries they would have
    /// removed stay until they expire. Also counted on <c>hostloom.redis.invalidation.dropped</c>.
    /// </summary>
    public long DroppedMessages => Interlocked.Read(ref _dropped);

    /// <inheritdoc />
    public async ValueTask PublishAsync(
        CacheInvalidation invalidation,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(invalidation);
        var multiplexer = await _connection
            .GetMultiplexerAsync(cancellationToken)
            .ConfigureAwait(false);
        await multiplexer
            .GetSubscriber()
            .PublishAsync(_channel, Encode(invalidation))
            .WaitAsync(cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public IDisposable Subscribe(Action<CacheInvalidation> handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed != 0, this);
            _handlers.Add(handler);
            _receiving ??= Task.Run(
                () => ApplyReceivedAsync(_disposal.Token),
                CancellationToken.None
            );
            _subscribing ??= Task.Run(
                () => SubscribeWithRetryAsync(_disposal.Token),
                CancellationToken.None
            );
        }

        return new Subscription(this, handler);
    }

    /// <summary>The type and the transport in effect, for the cache probe.</summary>
    public override string ToString() =>
        $"{nameof(RedisCacheInvalidationChannel)} ({Transport switch
        {
            RedisInvalidationTransport.Tracking => "tracking",
            RedisInvalidationTransport.Broadcast => "broadcast",
            RedisInvalidationTransport.ExplicitOnly => "explicit channel only",
            _ => "pending",
        }})";

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _disposed = 1;
            _handlers.Clear();
            return new ValueTask(_disposing ??= DisposeCoreAsync());
        }
    }

    private async Task DisposeCoreAsync()
    {
        _connection.Restored -= OnRestored;
        _connection.SubscriptionRestored -= OnSubscriptionRestored;
        _connection.TopologyChanged -= OnTopologyChanged;
        await _disposal.CancelAsync().ConfigureAwait(false);
        if (_subscribing is { } pending)
        {
            try
            {
                await pending.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected while a retry delay was pending.
            }
        }

        if (_transportMultiplexer is { } multiplexer)
        {
            RedisMultiplexerRegistry.ReleaseTransport(multiplexer, this);
            _transportMultiplexer = null;
        }

        // Handlers belong to this channel even while the externally owned multiplexer is
        // disconnected. Detach exactly them so the SDK cannot restore them after disposal;
        // other components' subscriptions to the same channels stay attached.
        OwnedSubscription[] owned = [.. _owned];
        _owned.Clear();
        _explicitSubscription = null;
        _trackingSubscription = null;
        _keyspacePatterns.Clear();
        await Task.WhenAll(owned.Select(DetachAsync)).ConfigureAwait(false);
        IsSubscribed = false;

        _received.Writer.TryComplete();
        if (_receiving is { } receiving)
        {
            await receiving.ConfigureAwait(false);
        }

        lock (_gate)
        {
            _trackingRefresh.Dispose();
        }
        _disposal.Dispose();
    }

    /// <summary>Serialises a message; one every subscriber would drop is rejected here instead.</summary>
    /// <exception cref="ArgumentException">More than <see cref="MaxItems"/> keys and tags, or over <see cref="MaxPayloadBytes"/>.</exception>
    internal static string Encode(CacheInvalidation invalidation)
    {
        if (invalidation.Keys.Count + invalidation.Tags.Count > MaxItems)
        {
            throw new ArgumentException("Too many invalidation items.", nameof(invalidation));
        }

        var builder = new StringBuilder(FormatMarker);
        if (invalidation.FlushAll)
        {
            // A one-character line: earlier decoders skip lines shorter than two characters,
            // so an instance that predates the flush ignores it rather than misreading it.
            builder.Append('\n').Append(FlushLine);
        }

        foreach (var key in invalidation.Keys)
        {
            builder.Append('\n').Append('k').Append(key);
        }

        foreach (var tag in invalidation.Tags)
        {
            builder.Append('\n').Append('t').Append(tag);
        }

        var message = builder.ToString();
        if (Encoding.UTF8.GetByteCount(message) > MaxPayloadBytes)
        {
            throw new ArgumentException("Invalidation payload is too large.", nameof(invalidation));
        }

        return message;
    }

    /// <summary>
    /// Parses a message from the explicit channel, or returns null for one that is not
    /// <c>v1</c>, exceeds <see cref="MaxPayloadBytes"/> characters or <see cref="MaxItems"/> keys
    /// and tags, or names a key or tag the kernel itself would reject (empty, longer than
    /// <paramref name="maxKeyLength"/>, or containing whitespace or control characters). The
    /// whole message is dropped on any violation so a publisher cannot smuggle one bad item in
    /// among good ones. Unknown line kinds are skipped for forward compatibility.
    /// </summary>
    internal static CacheInvalidation? Decode(string? message, int maxKeyLength = 512)
    {
        if (message is null || message.Length > MaxPayloadBytes)
        {
            return null;
        }

        var lines = message.Split('\n');
        if (lines.Length == 0 || !string.Equals(lines[0], FormatMarker, StringComparison.Ordinal))
        {
            return null;
        }

        var keys = new List<string>();
        var tags = new List<string>();
        var flush = false;
        var items = 0;
        for (var i = 1; i < lines.Length; i++)
        {
            var line = lines[i];
            if (line.Length == 1 && line[0] == FlushLine)
            {
                flush = true;
                continue;
            }

            if (line.Length < 2)
            {
                continue;
            }

            var kind = line[0];
            if (kind is not ('k' or 't'))
            {
                continue;
            }

            var item = line[1..];
            if (++items > MaxItems || !CacheKey.IsValid(item, maxKeyLength))
            {
                return null;
            }

            (kind == 'k' ? keys : tags).Add(item);
        }

        return new CacheInvalidation(keys, tags) { FlushAll = flush };
    }

    /// <summary>
    /// Applies what the subscriptions deliver, one message at a time. The SDK invokes a handler on
    /// the thread pool for each message, so a single reader keeps processing sequential and the
    /// cost of any one message confined to it. Every message only removes entries, so the order
    /// in which concurrent callbacks enqueue them does not change the outcome.
    /// </summary>
    private async Task ApplyReceivedAsync(CancellationToken cancellationToken)
    {
        try
        {
            await foreach (
                var received in _received
                    .Reader.ReadAllAsync(cancellationToken)
                    .ConfigureAwait(false)
            )
            {
                try
                {
                    received.Apply(received.Channel, received.Message);
                }
                catch (Exception exception)
                {
                    // One message must never end delivery for the ones behind it.
                    _logger.LogWarning(
                        new EventId(1320, "RedisInvalidationMessageFailed"),
                        exception,
                        "Applying a message received on {Channel} failed; continuing with the next.",
                        received.Channel.ToString()
                    );
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Disposal stops the reader; nothing left in the queue is dispatched anyway.
        }
    }

    private IReadOnlyList<string> KeyspacePatterns() =>
        RedisInvalidationDecoder.KeyspacePatterns(
            _layout,
            _connection.Options.DatabaseIndex,
            [.. _options.Invalidation.KeyPrefixFilters]
        );

    /// <summary>
    /// Applies one explicit-channel payload. Anything over <see cref="MaxPayloadBytes"/> is
    /// dropped before it is decoded, so an oversized publish never costs more than a length
    /// check on the single reader that serves every subscriber; a message that decodes to
    /// nothing valid is dropped as a whole. Both are counted, and the content is never logged.
    /// </summary>
    internal void HandleExplicitMessage(RedisValue message)
    {
        var length = message.IsNull ? 0 : message.Length();
        if (
            length > MaxPayloadBytes
            || Decode((string?)message, _options.MaxKeyLength) is not { } invalidation
        )
        {
            Interlocked.Increment(ref _malformed);
            RedisDiagnostics.InvalidationMalformed.Add(
                1,
                new KeyValuePair<string, object?>(RedisDiagnostics.NamespaceTag, _options.Namespace)
            );
            if (_logger.IsEnabled(LogLevel.Debug))
            {
                _logger.LogDebug(
                    new EventId(1317, "RedisInvalidationMalformed"),
                    "Dropped a malformed or oversized message of {Length} bytes on {Channel}.",
                    length,
                    ChannelName
                );
            }

            return;
        }

        Dispatch(invalidation);
    }

    /// <summary>Enqueues a message exactly as an owned subscription does; for tests without a server.</summary>
    internal bool EnqueueReceived(
        Action<RedisChannel, RedisValue> apply,
        RedisChannel channel,
        RedisValue message
    ) => _received.Writer.TryWrite(new ReceivedMessage(apply, channel, message));

    private void ReportDroppedMessage()
    {
        Interlocked.Increment(ref _dropped);
        RedisDiagnostics.InvalidationDropped.Add(
            1,
            new KeyValuePair<string, object?>(RedisDiagnostics.NamespaceTag, _options.Namespace)
        );
        if (_logger.IsEnabled(LogLevel.Warning))
        {
            _logger.LogWarning(
                new EventId(1321, "RedisInvalidationQueueFull"),
                "The invalidation queue for {Channel} is full (Caching:Invalidation:MaxPending = {MaxPending}); received messages are being dropped and the in-process entries they would have removed stay until they expire.",
                ChannelName,
                _options.Invalidation.MaxPending
            );
        }
    }

    internal void HandleTrackingMessage(RedisValue message)
    {
        // Redis sends a null payload for FLUSHDB and FLUSHALL, without any keys.
        if (message.IsNull)
        {
            Dispatch(CacheInvalidation.Flush);
            return;
        }
        if (RedisInvalidationDecoder.TryParseTrackingKey(_layout, message, out var key))
        {
            Dispatch(new CacheInvalidation([key], []));
        }
    }

    private void HandleKeyspaceMessage(RedisChannel channel, RedisValue message)
    {
        if (RedisInvalidationDecoder.TryParseKeyspaceEvent(_layout, channel, message, out var key))
        {
            Dispatch(new CacheInvalidation([key], []));
        }
    }

    private void Dispatch(CacheInvalidation invalidation)
    {
        Action<CacheInvalidation>[] handlers;
        lock (_gate)
        {
            if (_disposed != 0)
            {
                return;
            }
            handlers = [.. _handlers];
        }

        // Handlers run outside the gate: a handler may subscribe, detach its own subscription,
        // or dispose the channel, and the gate is not re-entrant.
        foreach (var handler in handlers)
        {
            try
            {
                handler(invalidation);
            }
            catch (Exception exception)
            {
                _logger.LogWarning(
                    new EventId(1318, "RedisInvalidationHandlerFailed"),
                    exception,
                    "An invalidation subscriber failed for {Channel}; continuing with the remaining subscribers.",
                    ChannelName
                );
            }
        }
    }

    private void OnRestored(object? sender, EventArgs args)
    {
        if (!IsSubscribed)
        {
            return;
        }

        // StackExchange.Redis re-establishes every pub/sub subscription itself; tracking is
        // per connection and has to be registered again on the new one.
        CachingDiagnostics.InvalidationResubscribed(_options.Namespace);
        if (_logger.IsEnabled(LogLevel.Information))
        {
            _logger.LogInformation(
                new EventId(1313, "RedisInvalidationResubscribed"),
                "Invalidation channel {Channel} re-established after a reconnect.",
                ChannelName
            );
        }

        if (_options.Invalidation.Mode != CacheInvalidationMode.Broadcast)
            Interlocked.Exchange(ref _trackingRecoveryPending, 1);
        RequestTrackingRefresh();
    }

    private void OnSubscriptionRestored(object? sender, EventArgs args)
    {
        // Whatever was published, tracked, or broadcast while the subscription connection was
        // down never arrived. Every in-process entry could be stale, so the subscribers drop
        // them all. Tracking also flushes after command-connection registration is restored.
        if (IsSubscribed && _options.Invalidation.FlushLocalOnReconnect)
        {
            Dispatch(CacheInvalidation.Flush);
        }
    }

    private void OnTopologyChanged(object? sender, EventArgs args) => RequestTrackingRefresh();

    private void RequestTrackingRefresh()
    {
        lock (_gate)
        {
            if (_disposed == 0 && _trackingRefresh.CurrentCount == 0)
            {
                _trackingRefresh.Release();
            }
        }
    }

    private sealed class Subscription(
        RedisCacheInvalidationChannel owner,
        Action<CacheInvalidation> handler
    ) : IDisposable
    {
        public void Dispose()
        {
            lock (owner._gate)
            {
                owner._handlers.Remove(handler);
            }
        }
    }

    /// <summary>
    /// One handler this channel attached to the SDK. Each attempt gets its own, and the SDK
    /// detaches by delegate equality, so unsubscribing it removes this attachment and no other.
    /// </summary>
    private sealed class OwnedSubscription
    {
        private readonly Action<RedisChannel, RedisValue> _apply;
        private readonly ChannelWriter<ReceivedMessage> _received;

        public OwnedSubscription(
            ISubscriber subscriber,
            RedisChannel channel,
            Action<RedisChannel, RedisValue> apply,
            ChannelWriter<ReceivedMessage> received
        )
        {
            Subscriber = subscriber;
            Channel = channel;
            _apply = apply;
            _received = received;
            Handler = Forward;
        }

        public ISubscriber Subscriber { get; }

        public RedisChannel Channel { get; }

        public Action<RedisChannel, RedisValue> Handler { get; }

        // Refused only once disposal has completed the queue, when nothing is dispatched; a full
        // queue drops the message through the drop callback while TryWrite still reports success.
        private void Forward(RedisChannel channel, RedisValue message) =>
            _received.TryWrite(new ReceivedMessage(_apply, channel, message));
    }

    private readonly record struct ReceivedMessage(
        Action<RedisChannel, RedisValue> Apply,
        RedisChannel Channel,
        RedisValue Message
    );
}
