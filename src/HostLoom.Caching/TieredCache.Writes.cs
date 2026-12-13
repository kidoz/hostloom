using HostLoom.Caching.Internal;
using Microsoft.Extensions.Logging;

namespace HostLoom.Caching;

public sealed partial class TieredCache
{
    /// <summary>
    /// Remembers a null factory result in the distributed tier, then the in-process tier, for
    /// <see cref="CacheEntryOptions.NullExpiration"/>. Returns whether it degraded.
    /// </summary>
    private async ValueTask<bool> WriteNullAsync(
        string key,
        CacheEntryOptions options,
        FillCapture generation,
        CancellationToken cancellationToken
    )
    {
        using var write = await _writes.AcquireAsync(key, cancellationToken).ConfigureAwait(false);
        if (!_tier.IsCurrent(generation))
        {
            NoteWriteSkipped(key);
            return false;
        }
        var degraded = false;
        var expiration = options.NullExpiration!.Value;
        if (_store is not null)
        {
            using var payload = Encode<object?>(key, null, options, out _);
            if (payload is not null)
            {
                try
                {
                    await _store
                        .SetAsync(
                            DataKey(key),
                            payload.WrittenMemory,
                            expiration,
                            TagKeys(options.Tags),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                }
                catch (Exception exception)
                    when (!IsCallerCancellation(exception, cancellationToken))
                {
                    NoteStoreFailure(exception, "set", key);
                    degraded = true;
                }
            }
        }

        var local =
            options.LocalExpiration is { } explicitLocal && explicitLocal < expiration
                ? explicitLocal
                : expiration;
        _tier.TryCommitNull(generation, key, local, options.Tags, options.EffectiveStaleGrace);
        return degraded;
    }

    /// <summary>
    /// Writes to the distributed tier, then the in-process tier. Returns whether it degraded.
    /// <paramref name="fromFactory"/> marks a value that came from a factory already running when
    /// <paramref name="generation"/> was captured: an invalidation that overlapped such a fill
    /// discards it entirely, because committing it would resurrect what the invalidation removed.
    /// A write the caller issued is authoritative instead — it always reaches the distributed
    /// tier, and only the in-process commit is skipped when an invalidation overlapped.
    /// </summary>
    private async ValueTask<bool> WriteAsync<T>(
        string key,
        T value,
        CacheEntryOptions options,
        FillCapture generation,
        bool fromFactory,
        CancellationToken cancellationToken
    )
    {
        using var write = fromFactory
            ? await _writes.AcquireAsync(key, cancellationToken).ConfigureAwait(false)
            : (KeyedAsyncGuard.Releaser?)null;
        if (fromFactory && !_tier.IsCurrent(generation))
        {
            NoteWriteSkipped(key);
            return false;
        }
        var degraded = false;
        long? size = options.Size;
        if (_store is not null)
        {
            using var payload = Encode(key, value, options, out var compressed);
            if (payload is not null)
            {
                size = payload.WrittenCount;
                try
                {
                    await _store
                        .SetAsync(
                            DataKey(key),
                            payload.WrittenMemory,
                            options.Expiration,
                            TagKeys(options.Tags),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    if (compressed)
                    {
                        CachingDiagnostics.Compressions.Add(1, _namespaceTag);
                    }
                }
                catch (Exception exception)
                    when (!IsCallerCancellation(exception, cancellationToken))
                {
                    NoteStoreFailure(exception, "set", key);
                    degraded = true;
                }
            }
        }

        _tier.TryCommit(
            generation,
            key,
            value,
            options.LocalExpiration ?? options.Expiration,
            options.Tags,
            size,
            options.EffectiveStaleGrace
        );
        return degraded;
    }

    private async ValueTask<bool> WriteBatchAsync<T>(
        List<KeyValuePair<string, T>> batch,
        TimeSpan expiration,
        CancellationToken cancellationToken
    )
    {
        var generation = _tier.CaptureBulk();
        if (_store is not null)
        {
            var writers = new List<PooledBufferWriter>(batch.Count);
            try
            {
                var payloads = new List<KeyValuePair<string, ReadOnlyMemory<byte>>>(batch.Count);
                foreach (var (key, value) in batch)
                {
                    // CA2000: ownership moves to the writers list, disposed in the finally below.
#pragma warning disable CA2000
                    var payload = Encode(key, value, new CacheEntryOptions(expiration), out _);
#pragma warning restore CA2000
                    if (payload is null)
                    {
                        continue;
                    }

                    writers.Add(payload);
                    payloads.Add(
                        new KeyValuePair<string, ReadOnlyMemory<byte>>(
                            DataKey(key),
                            payload.WrittenMemory
                        )
                    );
                }

                await _store
                    .SetManyAsync(payloads, expiration, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception exception) when (!IsCallerCancellation(exception, cancellationToken))
            {
                NoteStoreFailure(exception, "warmup", batch[0].Key);
                _logger.LogWarning(
                    new EventId(1006, "CacheWarmupAborted"),
                    "Warmup of namespace '{Namespace}' stopped after a distributed-store failure; the remaining entries will be filled on demand.",
                    _options.Namespace
                );
                return false;
            }
            finally
            {
                foreach (var writer in writers)
                {
                    writer.Dispose();
                }
            }
        }

        _tier.TryCommitBatch(generation, batch, expiration);
        return true;
    }

    private PooledBufferWriter? Encode<T>(
        string key,
        T value,
        CacheEntryOptions options,
        out bool compressed,
        bool throwOnFailure = false
    )
    {
        var writer = new PooledBufferWriter();
        int bodyLength;
        try
        {
            if (value is null)
            {
                compressed = false;
                bodyLength = 0;
                CachePayloadCodec.EncodeNull(options.Tags, writer);
            }
            else
            {
                compressed = CachePayloadCodec.Encode(
                    _serializer!,
                    value,
                    options.Tags,
                    _options.Compression.ThresholdBytes,
                    writer,
                    out bodyLength
                );
            }
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            writer.Dispose();
            CachingDiagnostics.Errors.Add(
                1,
                _namespaceTag,
                new KeyValuePair<string, object?>(CachingDiagnostics.KindTag, "serialization")
            );
            _logger.LogError(
                new EventId(1002, "CachePayloadUnreadable"),
                exception,
                "Value for '{Key}' in namespace '{Namespace}' could not be serialized as {Type}; the distributed write was skipped.",
                key,
                _options.Namespace,
                typeof(T).Name
            );
            compressed = false;
            if (throwOnFailure)
                throw new CacheUnavailableException(key, CacheFailureKind.Other, exception);
            return null;
        }

        // Both sizes are bounded: the encoded one because it is what the store holds, the body
        // because a reader allocates the declared uncompressed length and trusts it only this far.
        var oversize = Math.Max(writer.WrittenCount, bodyLength);
        if (oversize > _options.MaxPayloadBytes)
        {
            var encodedBytes = writer.WrittenCount;
            writer.Dispose();
            _logger.LogError(
                new EventId(1003, "CachePayloadTooLarge"),
                "Value for '{Key}' in namespace '{Namespace}' serializes to {Bytes} bytes ({EncodedBytes} encoded), above Caching:MaxPayloadBytes ({MaxPayloadBytes}); the distributed write was skipped.",
                key,
                _options.Namespace,
                bodyLength,
                encodedBytes,
                _options.MaxPayloadBytes
            );
            compressed = false;
            if (throwOnFailure)
                throw new CacheUnavailableException(
                    key,
                    CacheFailureKind.Other,
                    new ArgumentException(
                        "The conditional cache value exceeds MaxPayloadBytes.",
                        nameof(value)
                    )
                );
            return null;
        }

        return writer;
    }
}
