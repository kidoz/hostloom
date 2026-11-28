using HostLoom.Caching;
using HostLoom.Redis.Internal;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace HostLoom.Redis;

public sealed partial class RedisCacheInvalidationChannel
{
    private async Task SubscribeWithRetryAsync(CancellationToken cancellationToken)
    {
        var delay = _connection.Options.InitialRetryDelay;
        long? subscribedAt = null;
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var multiplexer = await _connection
                    .GetMultiplexerAsync(cancellationToken)
                    .ConfigureAwait(false);
                _explicitSubscription ??= await SubscribeOwnedAsync(
                        multiplexer.GetSubscriber(),
                        _channel,
                        (_, message) => HandleExplicitMessage(message),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                IsSubscribed = true;
                subscribedAt = _clock.GetTimestamp();
                if (_logger.IsEnabled(LogLevel.Information))
                {
                    _logger.LogInformation(
                        new EventId(1311, "RedisInvalidationSubscribed"),
                        "Subscribed to invalidation channel {Channel}.",
                        ChannelName
                    );
                }

                await InitialiseTransportAsync(multiplexer, cancellationToken)
                    .ConfigureAwait(false);
                // One worker owns registration and every retry. Coalesce simultaneous
                // socket and topology events, including events during initialisation.
                while (true)
                {
                    await _trackingRefresh.WaitAsync(cancellationToken).ConfigureAwait(false);
                    await InitialiseTransportAsync(multiplexer, cancellationToken)
                        .ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception)
            {
                // An acknowledgement alone is not recovery: flapping sockets retain their backoff.
                if (
                    subscribedAt is { } since
                    && _clock.GetElapsedTime(since) >= TimeSpan.FromSeconds(30)
                )
                    delay = _connection.Options.InitialRetryDelay;
                subscribedAt = null;
                _logger.LogWarning(
                    new EventId(1312, "RedisInvalidationSubscribeFailed"),
                    exception,
                    "Could not subscribe to invalidation channel {Channel}; retrying in {Delay}. Until then the in-process tier relies on expiry.",
                    ChannelName,
                    delay
                );
                await Task.Delay(delay, _clock, cancellationToken).ConfigureAwait(false);
                delay = delay * 2 > MaxRetryDelay ? MaxRetryDelay : delay * 2;
            }
        }
    }

    private async Task InitialiseTransportAsync(
        IConnectionMultiplexer multiplexer,
        CancellationToken cancellationToken
    )
    {
        var recoveringTracking = Interlocked.Exchange(ref _trackingRecoveryPending, 0) != 0;
        Version? version = null;
        try
        {
            // The SDK reports a placeholder version for an endpoint it has not connected to,
            // so read it from a node that answered rather than from whichever came first.
            var servers = multiplexer
                .GetEndPoints()
                .Select(endpoint => multiplexer.GetServer(endpoint))
                .ToArray();
            version = (
                servers.FirstOrDefault(server => server.IsConnected) ?? servers.FirstOrDefault()
            )?.Version;
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            _logger.LogDebug(exception, "Server version unavailable; assuming pre-6.0.");
        }

        var transport = RedisInvalidationDecoder.Resolve(_options.Invalidation.Mode, version);
        if (
            EnforceSingleProfileTransport
            && transport
                is RedisInvalidationTransport.Tracking
                    or RedisInvalidationTransport.Broadcast
            && !RedisMultiplexerRegistry.TryClaimTransport(multiplexer, this)
        )
        {
            _logger.LogWarning(
                new EventId(1322, "RedisInvalidationTransportShared"),
                "Cache profile {Profile} cannot use {Transport} on a multiplexer already used by another cache profile; the explicit invalidation channel is the only fan-out.",
                Profile ?? "(default)",
                transport
            );
            transport = RedisInvalidationTransport.ExplicitOnly;
        }
        else if (
            EnforceSingleProfileTransport
            && transport
                is RedisInvalidationTransport.Tracking
                    or RedisInvalidationTransport.Broadcast
        )
        {
            _transportMultiplexer ??= multiplexer;
        }

        var enabled = transport switch
        {
            RedisInvalidationTransport.Tracking => await EnableTrackingAsync(
                    multiplexer,
                    cancellationToken
                )
                .ConfigureAwait(false),
            RedisInvalidationTransport.Broadcast
                when Transport == RedisInvalidationTransport.Broadcast => true,
            RedisInvalidationTransport.Broadcast => await EnableBroadcastAsync(
                    multiplexer,
                    cancellationToken
                )
                .ConfigureAwait(false),
            _ => false,
        };
        Transport = enabled ? transport : RedisInvalidationTransport.ExplicitOnly;
        if (recoveringTracking)
        {
            if (enabled && transport == RedisInvalidationTransport.Tracking)
            {
                if (_options.Invalidation.FlushLocalOnReconnect)
                    Dispatch(CacheInvalidation.Flush);
            }
            else
                Interlocked.Exchange(ref _trackingRecoveryPending, 1);
        }
        if (_logger.IsEnabled(LogLevel.Information))
        {
            _logger.LogInformation(
                new EventId(1314, "RedisInvalidationTransport"),
                "Invalidation for namespace {Namespace} uses {Transport} (Caching:Invalidation:Mode = {Mode}, server {Version}).",
                _options.Namespace,
                Transport,
                _options.Invalidation.Mode,
                version?.ToString() ?? "unknown"
            );
        }
    }
}
