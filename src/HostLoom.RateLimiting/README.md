# HostLoom.RateLimiting

Backend-neutral asynchronous token-bucket rate limiting over
`System.Threading.RateLimiting.RateLimiter`. The package includes an in-process reference store;
`HostLoom.Redis` and `HostLoom.Valkey` provide shared stores, and
`HostLoom.RateLimiting.HttpClient` integrates outgoing HTTP clients.
`HostLoom.AspNetCore.RateLimiting` applies per-identity quotas to incoming MVC and Minimal API requests.

```csharp
var store = new InMemoryRateLimitStore();
var limiter = new DistributedRateLimiter(
    new RateLimitingOptions
    {
        Namespace = "catalog",
        TokenBucket = new TokenBucketRateLimitPolicy
        {
            TokenLimit = 100,
            TokensPerPeriod = 100,
            ReplenishmentPeriod = TimeSpan.FromSeconds(1),
        },
    },
    "catalog-api",
    store);

using var lease = await limiter.AcquireAsync(cancellationToken: stoppingToken);
if (!lease.IsAcquired)
{
    // Inspect MetadataName.RetryAfter before scheduling independent work.
}
```

`AcquireAsync` is the supported acquisition operation. `AttemptAcquire` returns a conservative
failed lease without store I/O so hosts such as ASP.NET Core can fall back to asynchronous
acquisition. Token-bucket leases do not refund permits on disposal.

Use `new InMemoryRateLimitStore(maxPartitions: 50_000)` to cap resident keys per store.
The default is uncapped. At the limit, an expired key can make room for a new key. Active keys
keep their balances. If no space is available, the limiter reports `RateLimitFailureKind.Capacity`
through `RateLimitMetadata.FailureKind` on both unavailable and degraded leases.

The store receives `{namespace}:rate:{key}` for fixed buckets and
`{namespace}:rate-partition:{profileLength}:{profile}:{partition}` for partitioned buckets.
Both share the store's capacity. A zero-permit probe can create a bucket even though it
consumes no permits. The cap counts resident keys. Memory usage also depends on key length.

A rejected lease can contain
`MetadataName.RetryAfter` and `RateLimitMetadata.RemainingPermits`. Store failure is different from
quota exhaustion: `OnUnavailable = Deny` (the default) returns unavailable metadata, while explicit
`Allow` admits work with degraded metadata. Caller cancellation propagates, and an ambiguous
backend result is never replayed or refunded.

Every instance using the same namespace and key must use the same token-bucket policy. Redis and
Valkey replication is asynchronous, so failover can lose recently consumed tokens; this is shared
coordination, not an absolute quota guarantee during failover.
