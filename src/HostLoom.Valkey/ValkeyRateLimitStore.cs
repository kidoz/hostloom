using HostLoom.Internal;
using HostLoom.RateLimiting;
using HostLoom.Valkey.Internal;
using ValkeyDotNet;

namespace HostLoom.Valkey;

/// <summary>Standalone Valkey token buckets with atomic server-time decisions and no ambiguous replay.</summary>
public sealed class ValkeyRateLimitStore : IRateLimitStore, IRateLimitStoreHealthProbe
{
    private static readonly ValkeyScript Acquire = new(CoordinationScripts.AcquirePermits);

    private readonly ValkeyConnection _connection;

    /// <summary>Borrows the shared command connection; the caller retains ownership.</summary>
    public ValkeyRateLimitStore(ValkeyConnection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);
        _connection = connection;
    }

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
            var reply = await _connection
                .ScriptAsync(
                    Acquire,
                    [key],
                    [
                        policy.TokenLimit,
                        policy.TokensPerPeriod,
                        ValkeyFailures.Milliseconds(policy.ReplenishmentPeriod),
                        permitCount,
                    ],
                    cancellationToken
                )
                .ConfigureAwait(false);
            var parts = reply.AsArray();
            return new RateLimitDecision(
                parts[0].AsInt64() == 1,
                (int)parts[2].AsInt64(),
                TimeSpan.FromMilliseconds(parts[1].AsInt64())
            );
        }
        catch (Exception exception)
            when (!ValkeyFailures.IsCallerCancellation(exception, cancellationToken))
        {
            throw ValkeyFailures.RateLimit(exception, "rate-limit script");
        }
    }

    /// <inheritdoc />
    public async ValueTask<RateLimitStoreHealth> CheckHealthAsync(
        CancellationToken cancellationToken
    )
    {
        try
        {
            await _connection.PingAsync(cancellationToken).ConfigureAwait(false);
            return RateLimitStoreHealth.Healthy("Valkey answered PING.");
        }
        catch (Exception exception)
            when (!ValkeyFailures.IsCallerCancellation(exception, cancellationToken))
        {
            return RateLimitStoreHealth.Unhealthy(
                $"Valkey PING failed ({exception.GetType().Name})."
            );
        }
    }
}
