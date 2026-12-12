using System.Diagnostics;
using System.Threading.Channels;
using HostLoom.Caching.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace HostLoom.Caching;

/// <summary>
/// The composed cache: an in-process tier, an optional distributed tier, per-key single-flight,
/// a best-effort cluster-wide lease, cross-instance invalidation, and fail-open behaviour.
/// </summary>
/// <remarks>
/// Constructible without a container. Every collaborator is optional except the options: with no
/// store the cache is in-process only; with a store a serializer is required; a store that also
/// implements <see cref="ICacheInvalidationChannel"/> is subscribed automatically.
/// </remarks>
public sealed partial class TieredCache : ICache, IAsyncDisposable
{
    private const string LeaseSegment = ":cache:lease:";
    private const string DataSegment = ":cache:data:";
    private const string TagSegment = ":cache:tag:";

    /// <summary>Throttle key for the invalidation queue; a validated cache key never has a space.</summary>
    private const string InvalidationThrottleKey = "invalidation queue";
    private static readonly ReadOnlyMemory<byte> LeasePayload = new byte[] { 1 };

    private readonly CachingOptions _options;
    private readonly IDistributedCacheStore? _store;
    private readonly ICacheValueSerializer? _serializer;
    private readonly ICacheInvalidationChannel? _channel;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;
    private readonly KeyedAsyncGuard _guard;
    private readonly KeyedAsyncGuard _writes;
    private readonly DegradedLogThrottle _throttle;
    private readonly string _dataPrefix;
    private readonly string _leasePrefix;
    private readonly string _tagPrefix;
    private readonly string _versionSuffix;
    private readonly KeyValuePair<string, object?> _namespaceTag;
    private readonly IDisposable? _subscription;
    private readonly IAsyncDisposable? _committedSubscription;
    private readonly Channel<CacheInvalidation>? _pending;
    private readonly Task? _invalidationLoop;
    private readonly CancellationTokenSource _disposal = new();
    private readonly ITimer _maintenance;
    private int _disposed;

    // Every in-process insert goes through the coherent tier, which compares the generations an
    // operation captured before it began with the ones invalidations have moved since.
    private readonly CoherentLocalTier _tier;
    private readonly PublishedInvalidationLog _published;

    /// <summary>The generation stripe of <paramref name="key"/>, for tests that need two keys apart.</summary>
    internal static int StripeOf(string key) => CoherentLocalTier.StripeOf(key);

    /// <summary>The tag generation stripe of <paramref name="tag"/>, for tests that need two tags apart.</summary>
    internal static int TagStripeOf(string tag) => CoherentLocalTier.TagStripeOf(tag);

    /// <summary>Composes a cache.</summary>
    /// <param name="options">Validated with <see cref="CachingOptions.Validate"/>.</param>
    /// <param name="store">The distributed tier, or null for an in-process-only cache.</param>
    /// <param name="serializer">Required when <paramref name="store"/> is given.</param>
    /// <param name="channel">
    /// Invalidation fan-out. When null and <paramref name="store"/> implements
    /// <see cref="ICacheInvalidationChannel"/>, the store's channel is used.
    /// </param>
    /// <param name="timeProvider">Clock for expiry, leases, and timers; the system clock when null.</param>
    /// <param name="logger">Where degraded paths are reported; a null logger when absent.</param>
    public TieredCache(
        CachingOptions options,
        IDistributedCacheStore? store = null,
        ICacheValueSerializer? serializer = null,
        ICacheInvalidationChannel? channel = null,
        TimeProvider? timeProvider = null,
        ILogger<TieredCache>? logger = null
    )
    {
        ArgumentNullException.ThrowIfNull(options);
        options.ThrowIfInvalid(nameof(options));
        if (store is not null && serializer is null)
        {
            throw new ArgumentException(
                "A distributed store needs an ICacheValueSerializer to turn values into payloads.",
                nameof(serializer)
            );
        }

        if (store is null && !options.L1.Enabled)
        {
            throw new ArgumentException(
                "Caching:L1:Enabled is false and there is no distributed store, so nothing would be cached.",
                nameof(options)
            );
        }

        _options = options;
        _store = store;
        _serializer = serializer;
        _channel = channel ?? store as ICacheInvalidationChannel;
        if (_channel is ICommittedCacheInvalidationChannel && store is null)
            throw new ArgumentException(
                "A committed invalidation channel requires a distributed store.",
                nameof(channel)
            );
        _time = timeProvider ?? TimeProvider.System;
        _logger = logger ?? NullLogger<TieredCache>.Instance;
        // The maintenance timer below owns the expired-entry sweep, so the tier arms none of its
        // own; the tier reports its capacity clear through this cache's logger.
        _tier = new CoherentLocalTier(
            options.L1,
            _time,
            _logger,
            _channel is ICommittedCacheInvalidationChannel
        );
        _published = new PublishedInvalidationLog(_time, options.Invalidation);
        // Four guards per in-process entry bounds the single-flight map; beyond that idle guards
        // are reclaimed at once and further keys share striped guards.
        _guard = new KeyedAsyncGuard(
            _time,
            (int)Math.Clamp(4L * options.L1.MaxEntries, 1, int.MaxValue)
        );
        _writes = new KeyedAsyncGuard(
            _time,
            (int)Math.Clamp(4L * options.L1.MaxEntries, 1, int.MaxValue)
        );
        _throttle = new DegradedLogThrottle(_time, options.Diagnostics.DegradedLogInterval);
        if (store?.Capabilities.HasFlag(CacheStoreCapabilities.IsolatedPayloadVersions) == true)
        {
            // A separate segment also excludes legacy entries whose trailing version was ambiguous.
            _dataPrefix = $"{options.Namespace}:cache:data-v2:{options.PayloadVersion}:";
            _leasePrefix = $"{options.Namespace}:cache:lease-v2:{options.PayloadVersion}:";
            _tagPrefix = $"{options.Namespace}:cache:tag-v2:{options.PayloadVersion}:";
            _versionSuffix = "";
        }
        else
        {
            _dataPrefix = options.Namespace + DataSegment;
            _leasePrefix = options.Namespace + LeaseSegment;
            _tagPrefix = options.Namespace + TagSegment;
            _versionSuffix = options.PayloadVersion is { } version ? ":" + version : "";
        }
        _namespaceTag = new KeyValuePair<string, object?>(
            CachingDiagnostics.NamespaceTag,
            options.Namespace
        );

        if (_tier.Enabled && _channel is ICommittedCacheInvalidationChannel committed)
        {
            _committedSubscription = committed.SubscribeCommitted(ApplyCommittedInvalidation);
        }
        else if (_channel is not null && _tier.Enabled)
        {
            _pending = Channel.CreateBounded<CacheInvalidation>(
                new BoundedChannelOptions(options.Invalidation.MaxPending)
                {
                    FullMode = BoundedChannelFullMode.DropWrite,
                    SingleReader = true,
                },
                // DropWrite discards the item and still reports the write as successful, so this
                // callback is the only place the loss is observable.
                itemDropped: _ => ReportDroppedInvalidation()
            );
            // Subscribe before the loop starts: a channel that refuses propagates out of the
            // constructor, and a loop already parked on the queue would root this cache for the
            // process lifetime. Messages arriving before the loop runs wait in the queue.
            _subscription = _channel.Subscribe(OnInvalidation);
            _invalidationLoop = Task.Run(() => ApplyInvalidationsAsync(_disposal.Token));
        }

        _maintenance = _time.CreateTimer(
            static state => ((TieredCache)state!).Maintain(),
            this,
            options.L1.CleanupInterval,
            options.L1.CleanupInterval
        );
        CachingDiagnostics.Register(this);
    }

    /// <summary>The key prefix.</summary>
    public string Namespace => _options.Namespace;

    internal long LocalEntryCount => _tier.Count;

    internal long ActiveGuardCount => _guard.ActiveCount;

    /// <inheritdoc />
    public ValueTask<T?> GetOrCreateAsync<T>(
        string key,
        Func<CancellationToken, ValueTask<T>> factory,
        CacheEntryOptions options,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(factory);
        return GetOrCreateAsync(
            key,
            factory,
            static (state, token) => state(token),
            options,
            cancellationToken
        );
    }

    /// <inheritdoc />
    public ValueTask<T?> GetOrCreateAsync<T>(
        string key,
        Func<CancellationToken, ValueTask<T>> factory,
        TimeSpan expiration,
        CancellationToken cancellationToken = default
    ) => GetOrCreateAsync(key, factory, new CacheEntryOptions(expiration), cancellationToken);

    /// <inheritdoc />
    public ValueTask<T?> GetOrCreateAsync<TState, T>(
        string key,
        TState state,
        Func<TState, CancellationToken, ValueTask<T>> factory,
        CacheEntryOptions options,
        CancellationToken cancellationToken = default
    )
    {
        ValidateKey(key);
        ArgumentNullException.ThrowIfNull(factory);
        ArgumentNullException.ThrowIfNull(options);
        options.Validate(nameof(options), _options.MaxKeyLength);
        ThrowIfDisposed();

        var start = Stopwatch.GetTimestamp();
        if (_tier.TryGet<T>(key, out var hit))
        {
            RecordOperation("get_or_create", "hit_l1", start);
            return new ValueTask<T?>(hit);
        }

        return GetOrCreateSlowAsync(key, state, factory, options, start, cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask<T?> GetAsync<T>(
        string key,
        CancellationToken cancellationToken = default
    )
    {
        var lookup = await TryGetAsync<T>(key, cancellationToken).ConfigureAwait(false);
        return lookup.Value;
    }

    /// <inheritdoc />
    public ValueTask<CacheLookup<T>> TryGetAsync<T>(
        string key,
        CancellationToken cancellationToken = default
    )
    {
        ValidateKey(key);
        ThrowIfDisposed();
        var start = Stopwatch.GetTimestamp();
        if (_tier.TryGet<T>(key, out var hit))
        {
            RecordOperation("get", "hit_l1", start);
            return new ValueTask<CacheLookup<T>>(CacheLookup.Hit(hit, CacheTier.L1));
        }

        if (_store is null)
        {
            RecordOperation("get", "miss", start);
            return new ValueTask<CacheLookup<T>>(CacheLookup.Miss<T>());
        }

        return GetSlowAsync<T>(key, start, cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask SetAsync<T>(
        string key,
        T value,
        CacheEntryOptions options,
        CancellationToken cancellationToken = default
    )
    {
        ValidateKey(key);
        ArgumentNullException.ThrowIfNull(value);
        ArgumentNullException.ThrowIfNull(options);
        options.Validate(nameof(options), _options.MaxKeyLength);
        ThrowIfDisposed();
        if (options.Expiration <= TimeSpan.Zero)
        {
            return;
        }

        using var activity = StartActivity("cache.set", key);
        var start = Stopwatch.GetTimestamp();
        using var write = await _writes.AcquireAsync(key, cancellationToken).ConfigureAwait(false);
        _tier.Apply(new CacheInvalidation([key], []));
        var degraded = await WriteAsync(
                key,
                value,
                options,
                _tier.Capture(key, options.Tags),
                fromFactory: false,
                cancellationToken
            )
            .ConfigureAwait(false);
        activity?.SetTag("hostloom.cache.degraded", degraded);
        RecordOperation("set", degraded ? "degraded" : "miss", start);
    }

    /// <inheritdoc />
    public ValueTask<bool> SetIfAbsentAsync<T>(
        string key,
        T value,
        TimeSpan expiration,
        CancellationToken cancellationToken = default
    ) => SetIfAbsentAsync(key, value, new CacheEntryOptions(expiration), cancellationToken);

    /// <inheritdoc />
    public async ValueTask<bool> SetIfAbsentAsync<T>(
        string key,
        T value,
        CacheEntryOptions options,
        CancellationToken cancellationToken = default
    )
    {
        ValidateKey(key);
        ArgumentNullException.ThrowIfNull(value);
        ArgumentNullException.ThrowIfNull(options);
        options.Validate(nameof(options), _options.MaxKeyLength);
        ThrowIfDisposed();
        if (options.Expiration <= TimeSpan.Zero)
        {
            return false;
        }

        var start = Stopwatch.GetTimestamp();
        using var write = await _writes.AcquireAsync(key, cancellationToken).ConfigureAwait(false);
        if (_store is null)
        {
            var added = _tier.SetIfAbsent(
                key,
                value,
                options.LocalExpiration ?? options.Expiration,
                options.Tags,
                options.Size
            );
            RecordOperation("set_if_absent", added ? "miss" : "hit_l1", start);
            return added;
        }

        using var payload =
            Encode(key, value, options, out var compressed, throwOnFailure: true)
            ?? throw new CacheUnavailableException(key, CacheFailureKind.Other, null);

        _tier.Apply(new CacheInvalidation([key], []));
        var generation = _tier.Capture(key, options.Tags);
        bool written;
        try
        {
            written = await _store
                .SetIfAbsentAsync(
                    DataKey(key),
                    payload.WrittenMemory,
                    options.Expiration,
                    TagKeys(options.Tags),
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception exception) when (!IsCallerCancellation(exception, cancellationToken))
        {
            var kind = NoteStoreFailure(exception, "set_if_absent", key);
            RecordOperation("set_if_absent", "degraded", start);
            return options.OnUnavailable == UnavailableBehavior.Throw
                ? throw new CacheUnavailableException(key, kind, exception)
                : false;
        }

        if (written)
        {
            _tier.TryCommit(
                generation,
                key,
                value,
                options.LocalExpiration ?? options.Expiration,
                options.Tags,
                payload.WrittenCount,
                options.EffectiveStaleGrace
            );
            if (compressed)
            {
                CachingDiagnostics.Compressions.Add(1, _namespaceTag);
            }
        }

        RecordOperation("set_if_absent", written ? "miss" : "hit_l2", start);
        return written;
    }

    /// <inheritdoc />
    public async ValueTask RemoveAsync(string key, CancellationToken cancellationToken = default) =>
        await RemoveAsync(key, UnavailableBehavior.ReturnFalse, cancellationToken)
            .ConfigureAwait(false);

    /// <inheritdoc />
    public async ValueTask RemoveAsync(
        string key,
        UnavailableBehavior onUnavailable,
        CancellationToken cancellationToken = default
    )
    {
        ValidateKey(key);
        ThrowIfDisposed();
        using var activity = StartActivity("cache.remove", key);
        var start = Stopwatch.GetTimestamp();
        _tier.Apply(new CacheInvalidation([key], []));
        var degraded = false;
        if (_store is not null)
        {
            try
            {
                await _store.RemoveAsync([DataKey(key)], cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception) when (!IsCallerCancellation(exception, cancellationToken))
            {
                var kind = NoteStoreFailure(exception, "remove", key);
                if (onUnavailable == UnavailableBehavior.Throw)
                    throw new CacheUnavailableException(key, kind, exception);
                degraded = true;
            }
        }

        _tier.Apply(new CacheInvalidation([key], []));
        await PublishAsync(new CacheInvalidation([key], []), cancellationToken)
            .ConfigureAwait(false);
        RecordOperation("remove", degraded ? "degraded" : "miss", start);
    }

    /// <inheritdoc />
    public async ValueTask RemoveAsync(
        IEnumerable<string> keys,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(keys);
        ThrowIfDisposed();
        var list = keys.ToList();
        foreach (var key in list)
        {
            ValidateKey(key);
        }

        if (list.Count == 0)
        {
            return;
        }

        var start = Stopwatch.GetTimestamp();
        _tier.Apply(new CacheInvalidation(list, []));
        var degraded = false;
        if (_store is not null)
        {
            try
            {
                await _store
                    .RemoveAsync(list.ConvertAll(DataKey), cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception exception) when (!IsCallerCancellation(exception, cancellationToken))
            {
                NoteStoreFailure(exception, "remove", list[0]);
                degraded = true;
            }
        }

        _tier.Apply(new CacheInvalidation(list, []));
        // Large invalidations must fit every adapter's bounded message envelope. A flush is
        // conservative and constant-sized, and cannot strand remote entries after bulk removal.
        var invalidation =
            list.Count > 128
            || list.Sum(key => (long)System.Text.Encoding.UTF8.GetByteCount(key)) > 16_384
                ? CacheInvalidation.Flush
                : new CacheInvalidation(list, []);
        await PublishAsync(invalidation, cancellationToken).ConfigureAwait(false);
        RecordOperation("remove", degraded ? "degraded" : "miss", start);
    }

    /// <inheritdoc />
    public async ValueTask RemoveByTagAsync(
        string tag,
        CancellationToken cancellationToken = default
    )
    {
        CacheKey.Validate(tag, _options.MaxKeyLength, nameof(tag));
        ThrowIfDisposed();
        var start = Stopwatch.GetTimestamp();
        _tier.Apply(new CacheInvalidation([], [tag]));
        var degraded = false;
        if (_store is not null && _store.Capabilities.HasFlag(CacheStoreCapabilities.Tags))
        {
            try
            {
                await _store
                    .RemoveByTagAsync(_tagPrefix + tag, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception exception) when (!IsCallerCancellation(exception, cancellationToken))
            {
                NoteStoreFailure(exception, "remove_by_tag", tag);
                degraded = true;
            }
        }

        _tier.Apply(new CacheInvalidation([], [tag]));
        await PublishAsync(new CacheInvalidation([], [tag]), cancellationToken)
            .ConfigureAwait(false);
        RecordOperation("remove_by_tag", degraded ? "degraded" : "miss", start);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyDictionary<string, T>> GetManyAsync<T>(
        IEnumerable<string> keys,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(keys);
        ThrowIfDisposed();
        using var activity = StartActivity("cache.get_many", null);
        var start = Stopwatch.GetTimestamp();
        var found = new Dictionary<string, T>(StringComparer.Ordinal);
        List<string>? missing = null;
        foreach (var key in keys)
        {
            ValidateKey(key);
            if (_tier.TryGet<T>(key, out var hit))
            {
                found[key] = hit!;
            }
            else
            {
                (missing ??= []).Add(key);
            }
        }

        var degraded = false;
        if (_store is not null && missing is { Count: > 0 })
        {
            var generation = _tier.CaptureBulk();
            var readStart = _time.GetTimestamp();
            IReadOnlyDictionary<string, CacheStoreEntry> entries;
            try
            {
                entries = await _store
                    .GetManyAsync(missing.ConvertAll(DataKey), cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception exception) when (!IsCallerCancellation(exception, cancellationToken))
            {
                NoteStoreFailure(exception, "get_many", missing[0]);
                entries = new Dictionary<string, CacheStoreEntry>();
                degraded = true;
            }

            foreach (var key in missing)
            {
                if (
                    entries.TryGetValue(DataKey(key), out var entry)
                    && Decode<T>(key, entry, null, generation, readStart) is { Found: true } lookup
                )
                {
                    found[key] = lookup.Value!;
                }
            }
        }

        activity?.SetTag("hostloom.cache.degraded", degraded);
        RecordOperation(
            "get_many",
            degraded ? "degraded"
                : found.Count > 0 ? "hit_l2"
                : "miss",
            start
        );
        return found;
    }

    /// <inheritdoc />
    public async ValueTask WarmupAsync<T>(
        IReadOnlyDictionary<string, T> entries,
        TimeSpan expiration,
        IProgress<CacheWarmupProgress>? progress = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(entries);
        ThrowIfDisposed();
        if (expiration <= TimeSpan.Zero || entries.Count == 0)
        {
            progress?.Report(new CacheWarmupProgress(0, entries.Count));
            return;
        }

        using var activity = StartActivity("cache.warmup", null);
        var start = Stopwatch.GetTimestamp();
        var written = 0;
        var batch = new List<KeyValuePair<string, T>>(_options.Warmup.BatchSize);
        foreach (var pair in entries)
        {
            ValidateKey(pair.Key);
            ArgumentNullException.ThrowIfNull(pair.Value, nameof(entries));
            batch.Add(pair);
            if (batch.Count < _options.Warmup.BatchSize)
            {
                continue;
            }

            if (!await WriteBatchAsync(batch, expiration, cancellationToken).ConfigureAwait(false))
            {
                RecordOperation("warmup", "degraded", start);
                return;
            }

            written += batch.Count;
            progress?.Report(new CacheWarmupProgress(written, entries.Count));
            batch.Clear();
        }

        if (batch.Count > 0)
        {
            if (!await WriteBatchAsync(batch, expiration, cancellationToken).ConfigureAwait(false))
            {
                RecordOperation("warmup", "degraded", start);
                return;
            }

            written += batch.Count;
            progress?.Report(new CacheWarmupProgress(written, entries.Count));
        }

        RecordOperation("warmup", "miss", start);
    }

    /// <summary>Stops the timers, the invalidation loop, and the subscription.</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        CachingDiagnostics.Unregister(this);
        _maintenance.Dispose();
        try
        {
            _subscription?.Dispose();
            if (_committedSubscription is not null)
                await _committedSubscription.DisposeAsync().ConfigureAwait(false);
            _pending?.Writer.TryComplete();
            await _disposal.CancelAsync().ConfigureAwait(false);
            if (_invalidationLoop is not null)
            {
                try
                {
                    await _invalidationLoop.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Expected: the loop observes the disposal token.
                }
            }
        }
        finally
        {
            _tier.Dispose();
            _guard.Dispose();
            _writes.Dispose();
            _disposal.Dispose();
        }
    }

    internal CacheDescription Describe(IReadOnlyList<string> warmups)
    {
        var storeName = _store?.GetType().Name ?? "InMemory";
        var invalidation =
            _channel is not null ? $"channel ({_channel})"
            : _store is not null ? "TTL-only"
            : "none";
        var lines = new List<string>
        {
            $"Namespace = {_options.Namespace} (Caching:Namespace)",
            _store is null
                ? "Store = InMemory (UseInMemory: the in-process tier is the only tier)"
                : $"Store = {storeName} (UseStore)",
            !_tier.Enabled
                ? "L1 = disabled (Caching:L1:Enabled = false)"
                : $"L1 = enabled (Caching:L1:Enabled = true, MaxEntries = {_options.L1.MaxEntries}, MaxBytes = {_options.L1.MaxBytes?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "unbounded"}, MaxEntryAge = {_options.L1.MaxEntryAge})",
            _serializer is null
                ? "Serializer = (none: no distributed tier)"
                : $"Serializer = {_serializer.GetType().Name} (UseSystemTextJson / UseSerializer)",
            _channel is not null
                ? $"Invalidation = {invalidation} (Caching:Invalidation:Mode = {_options.Invalidation.Mode}, MaxPending = {_options.Invalidation.MaxPending}, FlushLocalOnReconnect = {_options.Invalidation.FlushLocalOnReconnect})"
            : _store is not null
                ? "Invalidation = TTL-only (the store offers no invalidation channel)"
            : "Invalidation = none (single process; staleness bounded by Caching:L1:MaxEntryAge)",
            $"Stampede lease = {_options.Stampede.LeaseDuration} (Caching:Stampede:LeaseDuration, Attempts = {_options.Stampede.Attempts}, WaitBeforeFallback = {_options.Stampede.WaitBeforeFallback})",
            $"Compression = payloads of {_options.Compression.ThresholdBytes} bytes or more (Caching:Compression:ThresholdBytes)",
            warmups.Count == 0
                ? $"Warmups = (none) (Caching:Warmup:BlocksReadiness = {_options.Warmup.BlocksReadiness})"
                : $"Warmups = {string.Join(", ", warmups)} (Caching:Warmup:BlocksReadiness = {_options.Warmup.BlocksReadiness}, BatchSize = {_options.Warmup.BatchSize})",
        };
        return new CacheDescription(
            _options.Namespace,
            storeName,
            _tier.Enabled,
            _serializer?.GetType().Name,
            invalidation,
            warmups,
            lines
        );
    }

    /// <summary>The one periodic sweep: expired in-process entries and idle single-flight guards.</summary>
    private void Maintain()
    {
        _tier.RemoveExpired();
        _guard.Reclaim(_options.L1.GuardIdleTime);
        _writes.Reclaim(_options.L1.GuardIdleTime);
    }

    private CacheFailureKind NoteStoreFailure(Exception exception, string operation, string key)
    {
        var kind = exception is CacheStoreException store ? store.Kind : CacheFailureKind.Other;
        CachingDiagnostics.Errors.Add(
            1,
            _namespaceTag,
            new KeyValuePair<string, object?>(
                CachingDiagnostics.KindTag,
                CachingDiagnostics.KindName(kind)
            )
        );
        if (_throttle.ShouldLog(key))
        {
            _logger.LogWarning(
                new EventId(1001, "CacheStoreDegraded"),
                exception,
                "Distributed cache store failed ({Kind}) during {Operation} of '{Key}' in namespace '{Namespace}'; serving from the in-process tier and factories until it recovers. Further warnings for this key are suppressed for {Interval}.",
                kind,
                operation,
                key,
                _options.Namespace,
                _options.Diagnostics.DegradedLogInterval
            );
        }

        return kind;
    }

    /// <summary>
    /// Records a factory result an overlapping invalidation discarded. Nothing was written: the
    /// value reached neither tier, and no store failure was observed, so without this the discard
    /// is indistinguishable from a fill that landed and was later evicted.
    /// </summary>
    private void NoteWriteSkipped(string key)
    {
        if (_logger.IsEnabled(LogLevel.Debug))
        {
            _logger.LogDebug(
                new EventId(1008, "CacheWriteSkipped"),
                "The factory result for '{Key}' in namespace '{Namespace}' was discarded: an invalidation moved its generation while it was being computed, so it reached neither tier.",
                key,
                _options.Namespace
            );
        }
    }

    private static bool IsCallerCancellation(Exception exception, CancellationToken token) =>
        exception is OperationCanceledException && token.IsCancellationRequested;

    private void RecordOperation(string operation, string outcome, long start) =>
        CachingDiagnostics.OperationDuration.Record(
            Stopwatch.GetElapsedTime(start).TotalSeconds,
            _namespaceTag,
            new KeyValuePair<string, object?>(CachingDiagnostics.OperationTag, operation),
            new KeyValuePair<string, object?>(CachingDiagnostics.OutcomeTag, outcome)
        );

    private void Finish(
        Activity? activity,
        string operation,
        string outcome,
        long start,
        bool degraded,
        CacheTier tier
    )
    {
        if (activity is not null)
        {
            activity.SetTag("hostloom.cache.hit", tier != CacheTier.None);
            activity.SetTag("hostloom.cache.tier", tier.ToString());
            activity.SetTag("hostloom.cache.degraded", degraded);
        }

        RecordOperation(operation, outcome, start);
    }

    private static Activity? StartActivity(string name, string? key)
    {
        var activity = CachingDiagnostics.ActivitySource.StartActivity(name);
        if (activity is not null && key is not null)
        {
            activity.SetTag("hostloom.cache.key", key);
        }

        return activity;
    }

    private string DataKey(string key) => string.Concat(_dataPrefix, key, _versionSuffix);

    private List<string>? TagKeys(IReadOnlyCollection<string>? tags)
    {
        if (tags is not { Count: > 0 })
        {
            return null;
        }

        var keys = new List<string>(tags.Count);
        foreach (var tag in tags)
        {
            keys.Add(_tagPrefix + tag);
        }

        return keys;
    }

    private void ValidateKey(string key) => CacheKey.Validate(key, _options.MaxKeyLength);

    private void ThrowIfDisposed() =>
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
}
