using HostLoom.Internal;
using HostLoom.RateLimiting;
using HostLoom.Redis.Internal;
using StackExchange.Redis;

namespace HostLoom.Redis;

/// <summary>Atomic Redis token buckets using server time and one expiring key per limiter.</summary>
public sealed class RedisRateLimitStore
    : IRateLimitStore,
        IRateLimitStoreHealthProbe,
        IAsyncDisposable
{
    private readonly RedisConnection _connection;
    private readonly bool _hashTags;
    private readonly bool _ownsConnection;

    /// <summary>Creates the store over the profile's shared connection.</summary>
    public RedisRateLimitStore(RedisConnection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);
        _connection = connection;
        _hashTags = connection.Options.UseHashTags;
    }

    /// <summary>Creates the store over an externally owned multiplexer.</summary>
#pragma warning disable CA2000
    public RedisRateLimitStore(IConnectionMultiplexer multiplexer, RedisOptions? options = null)
        : this(new RedisConnection(multiplexer, options)) => _ownsConnection = true;
#pragma warning restore CA2000

    /// <summary>Releases only the wrapper created by the multiplexer constructor.</summary>
    public ValueTask DisposeAsync() =>
        _ownsConnection ? _connection.DisposeAsync() : ValueTask.CompletedTask;

    /// <inheritdoc />
    public async ValueTask<RateLimitDecision> AcquireAsync(
        string key,
        TokenBucketRateLimitPolicy policy,
        int permitCount,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentNullException.ThrowIfNull(policy);
        policy.ThrowIfInvalid();
        ArgumentOutOfRangeException.ThrowIfNegative(permitCount);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(permitCount, policy.TokenLimit);
        try
        {
            var db = await _connection.GetDatabaseAsync(cancellationToken).ConfigureAwait(false);
            var result = await db.ScriptEvaluateAsync(
                    CoordinationScripts.AcquirePermits,
                    [Key(key)],
                    [
                        policy.TokenLimit,
                        policy.TokensPerPeriod,
                        RedisFailures.Milliseconds(policy.ReplenishmentPeriod),
                        permitCount,
                    ]
                )
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            var parts = (RedisResult[])result!;
            return new RateLimitDecision(
                (long)parts[0] == 1,
                (int)(long)parts[2],
                TimeSpan.FromMilliseconds((long)parts[1])
            );
        }
        catch (Exception exception)
            when (!RedisFailures.IsCallerCancellation(exception, cancellationToken))
        {
            throw RedisFailures.ToRateLimitStoreException(exception, "rate-limit script");
        }
    }

    /// <inheritdoc />
    public async ValueTask<RateLimitStoreHealth> CheckHealthAsync(
        CancellationToken cancellationToken
    )
    {
        var health = await RedisHealthProbe
            .CheckAsync(_connection, cancellationToken)
            .ConfigureAwait(false);
        return health.Reachable
            ? RateLimitStoreHealth.Healthy(health.Description)
            : RateLimitStoreHealth.Unhealthy(health.Description);
    }

    private RedisKey Key(string key) => RedisKeys.ToRedisKey(key, _hashTags);
}
