using System.Diagnostics;
using HostLoom.Caching.Internal;
using Microsoft.Extensions.Logging;

namespace HostLoom.Caching;

public sealed partial class TieredCache
{
    private async ValueTask<T?> GetOrCreateSlowAsync<TState, T>(
        string key,
        TState state,
        Func<TState, CancellationToken, ValueTask<T>> factory,
        CacheEntryOptions options,
        long start,
        CancellationToken cancellationToken
    )
    {
        using var activity = StartActivity("cache.get_or_create", key);
        var degraded = false;
        var haveStale = false;
        T? stale = default;
        KeyedAsyncGuard.Releaser tryGuard = default;
        if (_store is not null)
        {
            var lookup = await ReadFromStoreAsync<T>(key, options, cancellationToken)
                .ConfigureAwait(false);
            degraded |= lookup.Degraded;
            if (lookup.Found)
            {
                Finish(activity, "get_or_create", "hit_l2", start, degraded, CacheTier.L2);
                return lookup.Value;
            }

            // The store cannot answer and an expired copy is still inside its grace window: one
            // caller refreshes through the factory and the rest take the copy at once, instead
            // of queueing behind the factory for a value the outage already made late.
            haveStale =
                lookup.Degraded
                && options.EffectiveStaleGrace is not null
                && _tier.TryGetWithinGrace(key, out stale, out _);
        }

        if (haveStale && !_guard.TryAcquire(key, out tryGuard))
        {
            Finish(activity, "get_or_create", "hit_stale", start, degraded, CacheTier.L1);
            return stale;
        }

        using var guard = haveStale
            ? tryGuard
            : await _guard.AcquireAsync(key, cancellationToken).ConfigureAwait(false);
        // A caller can receive an earlier store miss after another caller has already filled the
        // cache and released the guard. Re-check even when acquisition did not have to wait.
        if (_tier.TryGet<T>(key, out var filled))
        {
            Finish(activity, "get_or_create", "hit_l1", start, degraded, CacheTier.L1);
            return filled;
        }

        if (_store is not null)
        {
            var again = await ReadFromStoreAsync<T>(key, options, cancellationToken)
                .ConfigureAwait(false);
            degraded |= again.Degraded;
            if (again.Found)
            {
                Finish(activity, "get_or_create", "hit_l2", start, degraded, CacheTier.L2);
                return again.Value;
            }
        }

        string? leaseKey = null;
        var leaseHeld = false;
        var leaseTaken = 0L;
        if (_store is not null && options.Expiration > TimeSpan.Zero)
        {
            leaseKey = _leasePrefix + key + _versionSuffix;
            leaseTaken = _time.GetTimestamp();
            try
            {
                leaseHeld = await _store
                    .SetIfAbsentAsync(
                        leaseKey,
                        LeasePayload,
                        _options.Stampede.LeaseDuration,
                        cancellationToken: cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception exception) when (!IsCallerCancellation(exception, cancellationToken))
            {
                NoteStoreFailure(exception, "lease", key);
                degraded = true;
                leaseKey = null;
            }

            if (!leaseHeld && leaseKey is not null)
            {
                // Another instance holds the lease. Give it a moment to publish, re-check, and if
                // it has not, run the factory anyway: the lease is an optimisation, never a wait.
                for (var attempt = 0; attempt < _options.Stampede.Attempts; attempt++)
                {
                    if (_options.Stampede.WaitBeforeFallback > TimeSpan.Zero)
                    {
                        await Task.Delay(
                                _options.Stampede.WaitBeforeFallback,
                                _time,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                    }

                    var again = await ReadFromStoreAsync<T>(key, options, cancellationToken)
                        .ConfigureAwait(false);
                    degraded |= again.Degraded;
                    if (again.Found)
                    {
                        Finish(activity, "get_or_create", "hit_l2", start, degraded, CacheTier.L2);
                        return again.Value;
                    }

                    if (again.Degraded)
                    {
                        break;
                    }
                }

                CachingDiagnostics.StampedeLeaseMissed.Add(1, _namespaceTag);
                leaseKey = null;
            }
        }

        try
        {
            var generation = _tier.Capture(key, options.Tags);
            var factoryStart = Stopwatch.GetTimestamp();
            T value;
            try
            {
                value = await factory(state, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                CachingDiagnostics.FactoryDuration.Record(
                    Stopwatch.GetElapsedTime(factoryStart).TotalSeconds,
                    _namespaceTag
                );
            }

            if (value is null)
            {
                if (options.CachesNull)
                {
                    degraded |= await WriteNullAsync(key, options, generation, cancellationToken)
                        .ConfigureAwait(false);
                }
            }
            else if (options.Expiration > TimeSpan.Zero)
            {
                degraded |= await WriteAsync(
                        key,
                        value,
                        options,
                        generation,
                        fromFactory: true,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }

            Finish(
                activity,
                "get_or_create",
                degraded ? "degraded" : "miss",
                start,
                degraded,
                CacheTier.None
            );
            return value;
        }
        finally
        {
            // A factory that outlived the lease no longer owns it: the release is an unconditional
            // delete, so releasing now would remove whichever instance holds it next and let two
            // more factories run. The expired lease is already gone or belongs to someone else.
            if (
                leaseHeld
                && leaseKey is not null
                && _time.GetElapsedTime(leaseTaken) < _options.Stampede.LeaseDuration
            )
            {
                await ReleaseLeaseAsync(leaseKey).ConfigureAwait(false);
            }
        }
    }

    private async ValueTask<CacheLookup<T>> GetSlowAsync<T>(
        string key,
        long start,
        CancellationToken cancellationToken
    )
    {
        using var activity = StartActivity("cache.get", key);
        var lookup = await ReadFromStoreAsync<T>(key, null, cancellationToken)
            .ConfigureAwait(false);
        Finish(
            activity,
            "get",
            lookup.Found ? "hit_l2"
                : lookup.Degraded ? "degraded"
                : "miss",
            start,
            lookup.Degraded,
            lookup.Tier
        );
        return lookup;
    }

    private async ValueTask<CacheLookup<T>> ReadFromStoreAsync<T>(
        string key,
        CacheEntryOptions? options,
        CancellationToken cancellationToken
    )
    {
        var generation = _tier.CaptureRead(key);
        var readStart = _time.GetTimestamp();
        CacheStoreEntry? entry;
        try
        {
            entry = await _store!.GetAsync(DataKey(key), cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (!IsCallerCancellation(exception, cancellationToken))
        {
            NoteStoreFailure(exception, "get", key);
            return CacheLookup.Miss<T>(degraded: true);
        }

        return entry is { } found
            ? Decode<T>(key, found, options, generation, readStart)
            : CacheLookup.Miss<T>();
    }

    /// <param name="key">The logical cache key.</param>
    /// <param name="entry">The distributed-tier entry to decode.</param>
    /// <param name="options">The call's cache options, when supplied.</param>
    /// <param name="generation">
    /// What the distributed read captured before it started: the key's stripe and the tag
    /// generation, or the whole generation for a bulk read. An invalidation since then leaves L1
    /// untouched, and a tag invalidation keeps a tagged payload out of it.
    /// </param>
    /// <param name="readStart">
    /// When the distributed read started: a value written to L1 after that is newer than what
    /// the read returned and is kept.
    /// </param>
    private CacheLookup<T> Decode<T>(
        string key,
        CacheStoreEntry entry,
        CacheEntryOptions? options,
        ReadCapture generation,
        long readStart
    )
    {
        var status = CachePayloadCodec.TryDecode<T>(
            _serializer!,
            entry.Payload.Span,
            _options.MaxPayloadBytes,
            out var value,
            out var tags,
            out var isNull,
            out var failure
        );
        var canPromote =
            _channel is not ICommittedCacheInvalidationChannel
            || entry.RemainingTimeToLive is null
            || entry.BackendExpiration.HasValue;
        switch (status)
        {
            case PayloadDecodeStatus.Ok when isNull:
                // A remembered absence. A non-nullable value type has no null to hand back, so
                // for it the entry is a miss and the next factory result replaces it.
                if (default(T) is not null)
                {
                    return CacheLookup.Miss<T>();
                }

                if (canPromote)
                    _tier.TryPromoteNull(
                        generation,
                        key,
                        tags,
                        LocalTimeToLive(entry, options, readStart),
                        options?.EffectiveStaleGrace,
                        readStart,
                        entry.BackendExpiration
                    );
                return CacheLookup.Hit<T>(default, CacheTier.L2);
            case PayloadDecodeStatus.Ok when value is not null:
                if (canPromote)
                    _tier.TryPromote(
                        generation,
                        key,
                        tags,
                        value,
                        LocalTimeToLive(entry, options, readStart),
                        entry.Payload.Length,
                        options?.EffectiveStaleGrace,
                        readStart,
                        entry.BackendExpiration
                    );
                return CacheLookup.Hit(value, CacheTier.L2);
            case PayloadDecodeStatus.VersionMismatch:
                // Written by a newer or older deploy: a miss, and deliberately not an error.
                return CacheLookup.Miss<T>();
            default:
                CachingDiagnostics.Errors.Add(
                    1,
                    _namespaceTag,
                    new KeyValuePair<string, object?>(CachingDiagnostics.KindTag, "serialization")
                );
                _logger.LogError(
                    new EventId(1002, "CachePayloadUnreadable"),
                    failure,
                    "Cached payload for '{Key}' in namespace '{Namespace}' could not be deserialized as {Type}; treating it as a miss so the next factory result overwrites it.",
                    key,
                    _options.Namespace,
                    typeof(T).Name
                );
                return CacheLookup.Miss<T>();
        }
    }

    /// <summary>The in-process life of a distributed hit: its remaining time, bounded by the call's local expiration.</summary>
    private TimeSpan LocalTimeToLive(
        CacheStoreEntry entry,
        CacheEntryOptions? options,
        long readStart
    )
    {
        var remaining =
            (entry.RemainingTimeToLive ?? _options.L1.MaxEntryAge)
            - _time.GetElapsedTime(readStart);
        return options?.LocalExpiration is { } explicitLocal && explicitLocal < remaining
            ? explicitLocal
            : remaining;
    }
}
