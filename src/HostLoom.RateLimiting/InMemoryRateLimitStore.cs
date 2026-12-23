using HostLoom.RateLimiting.Internal;

namespace HostLoom.RateLimiting;

/// <summary>Process-local token buckets with the same atomic decision contract as remote stores.</summary>
public sealed class InMemoryRateLimitStore : IRateLimitStore
{
    private readonly Dictionary<string, TokenBucketState> _buckets = new(StringComparer.Ordinal);
    private readonly Lock _gate = new();
    private readonly TimeProvider _timeProvider;

    // Only capped stores need exact expiry ordering. Keep one entry per key even
    // when a busy partition changes its expiry on every request.
    private readonly SortedSet<(long Deadline, string Key)>? _expirations;
    private long _lastSweepMilliseconds;

    /// <summary>Creates an empty store using <paramref name="timeProvider"/> for refill and expiry.</summary>
    public InMemoryRateLimitStore(TimeProvider? timeProvider = null) =>
        _timeProvider = timeProvider ?? TimeProvider.System;

    /// <summary>Limits this store to a positive number of resident keys, including fixed keys.</summary>
    public InMemoryRateLimitStore(int maxPartitions, TimeProvider? timeProvider = null)
        : this(timeProvider)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxPartitions);
        MaxPartitions = maxPartitions;
        _expirations = new(
            Comparer<(long Deadline, string Key)>.Create(
                static (a, b) =>
                {
                    var order = a.Deadline.CompareTo(b.Deadline);
                    return order != 0 ? order : string.CompareOrdinal(a.Key, b.Key);
                }
            )
        );
    }

    /// <summary>The maximum resident key count, or null for an uncapped store.</summary>
    public int? MaxPartitions { get; }

    /// <summary>Current bucket count; reading it reclaims expired entries.</summary>
    public int Count
    {
        get
        {
            lock (_gate)
            {
                var now = NowMilliseconds();
                if (_expirations is null)
                    SweepExpired(now, force: true);
                else
                {
                    while (RemoveOneExpired(now))
                    {
                        // Count reports all live buckets.
                    }
                }
                return _buckets.Count;
            }
        }
    }

    /// <inheritdoc />
    /// <exception cref="RateLimitStoreException">A new key cannot fit in this store.</exception>
    public ValueTask<RateLimitDecision> AcquireAsync(
        string key,
        TokenBucketRateLimitPolicy policy,
        int permitCount,
        CancellationToken cancellationToken = default
    ) =>
        ValueTask.FromResult(
            TryAcquire(key, policy, permitCount, cancellationToken)
                ?? throw new RateLimitStoreException(
                    RateLimitFailureKind.Capacity,
                    "The rate-limit store is full."
                )
        );

    // The limiter can apply its unavailable policy without throwing on every
    // new key during sustained capacity pressure.
    internal RateLimitDecision? TryAcquire(
        string key,
        TokenBucketRateLimitPolicy policy,
        int permitCount,
        CancellationToken cancellationToken
    )
    {
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentNullException.ThrowIfNull(policy);
        policy.ThrowIfInvalid();
        ArgumentOutOfRangeException.ThrowIfNegative(permitCount);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(permitCount, policy.TokenLimit);
        cancellationToken.ThrowIfCancellationRequested();

        lock (_gate)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var now = NowMilliseconds();
            if (_expirations is null)
                SweepExpired(now);
            else
                RemoveOneExpired(now);

            var known = _buckets.TryGetValue(key, out var current);
            if (!known && _buckets.Count == MaxPartitions)
                return null;

            var (state, decision) = TokenBucketAlgorithm.Evaluate(
                known ? current : null,
                now,
                policy,
                permitCount
            );
            if (
                _expirations is not null
                && (!known || current.ExpiresAtMilliseconds != state.ExpiresAtMilliseconds)
            )
            {
                if (known)
                    _expirations.Remove((current.ExpiresAtMilliseconds, key));
                _expirations.Add((state.ExpiresAtMilliseconds, key));
            }
            _buckets[key] = state;
            return decision;
        }
    }

    private long NowMilliseconds() => _timeProvider.GetUtcNow().ToUnixTimeMilliseconds();

    // One free place is sufficient for admission, even after a mass expiry.
    private bool RemoveOneExpired(long now)
    {
        if (_expirations is not { Count: > 0 })
            return false;
        var first = _expirations.Min;
        if (first.Deadline > now)
            return false;

        _expirations.Remove(first);
        _buckets.Remove(first.Key);
        return true;
    }

    private void SweepExpired(long now, bool force = false)
    {
        if (!force && now - _lastSweepMilliseconds < 1_000)
        {
            return;
        }

        _lastSweepMilliseconds = now;
        foreach (var pair in _buckets)
        {
            if (now >= pair.Value.ExpiresAtMilliseconds)
            {
                _buckets.Remove(pair.Key);
            }
        }
    }
}
