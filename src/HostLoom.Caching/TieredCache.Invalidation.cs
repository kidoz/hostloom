using Microsoft.Extensions.Logging;

namespace HostLoom.Caching;

public sealed partial class TieredCache
{
    private async ValueTask ReleaseLeaseAsync(string leaseKey)
    {
        try
        {
            await _store!.RemoveAsync([leaseKey], CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            // The lease expires on its own; a failed release costs at most one lease duration.
            NoteStoreFailure(exception, "lease_release", leaseKey);
        }
    }

    private async ValueTask PublishAsync(
        CacheInvalidation invalidation,
        CancellationToken cancellationToken
    )
    {
        if (_channel is null or ICommittedCacheInvalidationChannel)
        {
            return;
        }

        using var timeout = new CancellationTokenSource(_options.Invalidation.Timeout, _time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            timeout.Token
        );
        // Before the call: the echo can arrive before the publish returns.
        _published.Remember(invalidation);
        try
        {
            await _channel.PublishAsync(invalidation, linked.Token).ConfigureAwait(false);
            CachingDiagnostics.Invalidations.Add(
                1,
                _namespaceTag,
                new KeyValuePair<string, object?>(CachingDiagnostics.DirectionTag, "sent")
            );
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _published.Forget(invalidation);
            throw;
        }
        catch (Exception exception)
        {
            _published.Forget(invalidation);
            CachingDiagnostics.Errors.Add(
                1,
                _namespaceTag,
                new KeyValuePair<string, object?>(CachingDiagnostics.KindTag, "other")
            );
            _logger.LogWarning(
                new EventId(1004, "CacheInvalidationNotPublished"),
                exception,
                "Invalidation in namespace '{Namespace}' could not be published; other instances serve the old value until it expires.",
                _options.Namespace
            );
        }
    }

    private void ApplyCommittedInvalidation(CommittedCacheInvalidation update)
    {
        var keys = new List<string>();
        foreach (var stored in update.StoreKeys)
        {
            if (
                stored.Length > _dataPrefix.Length + _versionSuffix.Length
                && stored.StartsWith(_dataPrefix, StringComparison.Ordinal)
                && stored.EndsWith(_versionSuffix, StringComparison.Ordinal)
            )
                keys.Add(
                    stored.Substring(
                        _dataPrefix.Length,
                        stored.Length - _dataPrefix.Length - _versionSuffix.Length
                    )
                );
        }
        if (_tier.ApplyCommitted(keys, update.AppliedTime, update.Reset))
            ReportInvalidationFlush();
    }

    private void OnInvalidation(CacheInvalidation invalidation)
    {
        // A refusal means the queue was completed by disposal, which needs no warning; a full queue
        // reports itself through the drop callback instead.
        _ = _pending?.Writer.TryWrite(invalidation);
    }

    private void ReportDroppedInvalidation()
    {
        CachingDiagnostics.Invalidations.Add(
            1,
            _namespaceTag,
            new KeyValuePair<string, object?>(CachingDiagnostics.DirectionTag, "dropped")
        );
        if (_throttle.ShouldLog(InvalidationThrottleKey))
        {
            _logger.LogWarning(
                new EventId(1005, "CacheInvalidationDropped"),
                "Invalidation queue for namespace '{Namespace}' is full (Caching:Invalidation:MaxPending = {MaxPending}); messages are being dropped and the in-process tier relies on expiry for them. Further warnings are suppressed for {Interval}.",
                _options.Namespace,
                _options.Invalidation.MaxPending,
                _options.Diagnostics.DegradedLogInterval
            );
        }
    }

    private void ReportInvalidationFlush()
    {
        CachingDiagnostics.Invalidations.Add(
            1,
            _namespaceTag,
            new KeyValuePair<string, object?>(CachingDiagnostics.DirectionTag, "flushed")
        );
        if (_logger.IsEnabled(LogLevel.Information))
        {
            _logger.LogInformation(
                new EventId(1007, "CacheL1Flushed"),
                "In-process tier of namespace '{Namespace}' was cleared by an invalidation flush; entries refill from the distributed tier and factories.",
                _options.Namespace
            );
        }
    }

    private async Task ApplyInvalidationsAsync(CancellationToken cancellationToken)
    {
        await foreach (
            var invalidation in _pending!
                .Reader.ReadAllAsync(cancellationToken)
                .ConfigureAwait(false)
        )
        {
            if (_published.IsOwnEcho(invalidation))
            {
                // Applied when it was published; applying it again would suppress the refill
                // that follows a removal on this instance.
                CachingDiagnostics.Invalidations.Add(
                    1,
                    _namespaceTag,
                    new KeyValuePair<string, object?>(CachingDiagnostics.DirectionTag, "echoed")
                );
                continue;
            }

            _tier.Apply(invalidation);
            if (invalidation.FlushAll)
            {
                ReportInvalidationFlush();
                continue;
            }

            CachingDiagnostics.Invalidations.Add(
                1,
                _namespaceTag,
                new KeyValuePair<string, object?>(CachingDiagnostics.DirectionTag, "received")
            );
        }
    }
}
