using System.Diagnostics.CodeAnalysis;
using System.Threading.RateLimiting;
using HostLoom.RateLimiting.Internal;
using Microsoft.Extensions.Logging;

namespace HostLoom.RateLimiting;

/// <summary>
/// A token-bucket <see cref="RateLimiter"/> whose state is owned by an <see cref="IRateLimitStore"/>.
/// Remote stores support asynchronous acquisition only.
/// </summary>
public sealed class DistributedRateLimiter : RateLimiter
{
    private static readonly EventId StoreFailed = new(1601, "RateLimitStoreFailed");
    private readonly RateLimitingOptions _options;
    private readonly string _storeKey;
    private readonly string _partitionPrefix;
    private readonly IRateLimitStore _store;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<DistributedRateLimiter>? _logger;
    private readonly Lock _logGate = new();
    private DateTimeOffset _lastWarning;

    /// <summary>Creates a limiter over a caller-owned store.</summary>
    public DistributedRateLimiter(
        RateLimitingOptions options,
        string key,
        IRateLimitStore store,
        TimeProvider? timeProvider = null,
        ILogger<DistributedRateLimiter>? logger = null
    )
    {
        ArgumentNullException.ThrowIfNull(options);
        options.ThrowIfInvalid();
        RateLimitKey.Validate(key, options.MaxKeyLength);
        ArgumentNullException.ThrowIfNull(store);
        _options = options.Snapshot();
        _storeKey = $"{_options.Namespace}:rate:{key}";
        // Distinct from every fixed bucket, even when profile and partition keys contain colons.
        _partitionPrefix = FormattableString.Invariant(
            $"{_options.Namespace}:rate-partition:{key.Length}:{key}:"
        );
        _store = store;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger;
    }

    /// <summary>The configured namespace used as a telemetry tag.</summary>
    public string Namespace => _options.Namespace;

    /// <inheritdoc />
    public override TimeSpan? IdleDuration => null;

    /// <inheritdoc />
    public override RateLimiterStatistics? GetStatistics() => null;

    /// <inheritdoc />
    protected override RateLimitLease AttemptAcquireCore(int permitCount) =>
        DistributedRateLimitLease.SynchronousFailure;

    /// <inheritdoc />
    protected override ValueTask<RateLimitLease> AcquireAsyncCore(
        int permitCount,
        CancellationToken cancellationToken
    ) => AcquireFromStoreAsync(_storeKey, permitCount, cancellationToken);

    /// <summary>Whether a partition identifier is accepted by this limiter profile.</summary>
    public bool IsValidPartitionKey([NotNullWhen(true)] string? key) =>
        RateLimitKey.IsValid(key, _options.MaxKeyLength);

    /// <summary>Acquires from an independent bucket within this limiter's profile. Partition state belongs to the store.</summary>
    public ValueTask<RateLimitLease> AcquirePartitionAsync(
        string partitionKey,
        int permitCount = 1,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(partitionKey);
        if (!IsValidPartitionKey(partitionKey))
            throw new ArgumentException("Invalid rate-limit partition key.", nameof(partitionKey));
        ArgumentOutOfRangeException.ThrowIfNegative(permitCount);
        cancellationToken.ThrowIfCancellationRequested();
        return AcquireFromStoreAsync(
            _partitionPrefix + partitionKey,
            permitCount,
            cancellationToken
        );
    }

    private async ValueTask<RateLimitLease> AcquireFromStoreAsync(
        string storeKey,
        int permitCount,
        CancellationToken cancellationToken
    )
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(
            permitCount,
            _options.TokenBucket.TokenLimit
        );
        var started = RateLimitingDiagnostics.Timestamp();
        try
        {
            RateLimitDecision? result = _store is InMemoryRateLimitStore local
                ? local.TryAcquire(storeKey, _options.TokenBucket, permitCount, cancellationToken)
                : await _store
                    .AcquireAsync(storeKey, _options.TokenBucket, permitCount, cancellationToken)
                    .ConfigureAwait(false);
            if (result is not { } decision)
                return StoreFailure(RateLimitFailureKind.Capacity, started);

            RateLimitingDiagnostics.Record(
                Namespace,
                decision.IsAcquired ? "acquired" : "rejected",
                RateLimitingDiagnostics.Elapsed(started),
                failureKind: null
            );
            return decision.IsAcquired
                ? DistributedRateLimitLease.Acquired(decision)
                : DistributedRateLimitLease.Rejected(decision);
        }
        catch (RateLimitStoreException exception) when (!cancellationToken.IsCancellationRequested)
        {
            return StoreFailure(exception.Kind, started);
        }
    }

    private DistributedRateLimitLease StoreFailure(RateLimitFailureKind kind, long started)
    {
        var allow = _options.OnUnavailable == RateLimitUnavailableBehavior.Allow;
        RateLimitingDiagnostics.Record(
            Namespace,
            allow ? "degraded" : "unavailable",
            RateLimitingDiagnostics.Elapsed(started),
            kind switch
            {
                RateLimitFailureKind.Unavailable => "unavailable",
                RateLimitFailureKind.Timeout => "timeout",
                RateLimitFailureKind.Capacity => "capacity",
                _ => "other",
            }
        );
        LogFailure(kind);
        return DistributedRateLimitLease.StoreFailure(kind, allow);
    }

    private void LogFailure(RateLimitFailureKind kind)
    {
        if (_logger is null || !_logger.IsEnabled(LogLevel.Warning))
        {
            return;
        }

        lock (_logGate)
        {
            var now = _timeProvider.GetUtcNow();
            if (_lastWarning != default && now - _lastWarning < TimeSpan.FromSeconds(30))
            {
                return;
            }

            _lastWarning = now;
            if (kind == RateLimitFailureKind.Capacity)
            {
                _logger.LogWarning(
                    StoreFailed,
                    "Rate-limit store is full. Applying {Behavior} behavior.",
                    _options.OnUnavailable
                );
                return;
            }

            _logger.LogWarning(
                StoreFailed,
                "Rate-limit store failed ({Failure}, {ExceptionType}); applying {Behavior} behavior.",
                kind,
                nameof(RateLimitStoreException),
                _options.OnUnavailable
            );
        }
    }
}
