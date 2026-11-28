using HostLoom.Redis.Internal;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace HostLoom.Redis;

public sealed partial class RedisCacheInvalidationChannel
{
    private async Task<bool> EnableBroadcastAsync(
        IConnectionMultiplexer multiplexer,
        CancellationToken cancellationToken
    )
    {
        try
        {
            if (
                !await KeyspaceNotificationsEnabledAsync(multiplexer, cancellationToken)
                    .ConfigureAwait(false)
            )
            {
                _logger.LogWarning(
                    new EventId(1319, "RedisKeyspaceNotificationsOff"),
                    "Keyspace notifications are not configured on the Redis server for namespace {Namespace}; the explicit invalidation channel is the only fan-out. The server needs notify-keyspace-events Kg$xe.",
                    _options.Namespace
                );
                return false;
            }

            var subscriber = multiplexer.GetSubscriber();
            foreach (var pattern in KeyspacePatterns())
            {
                // A pattern attached by an earlier, partly failed pass stays attached; a retry
                // subscribes only the ones still missing.
                if (_keyspacePatterns.Contains(pattern))
                {
                    continue;
                }

                await SubscribeOwnedAsync(
                        subscriber,
                        RedisChannel.Pattern(pattern),
                        HandleKeyspaceMessage,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                _keyspacePatterns.Add(pattern);
            }

            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            _logger.LogWarning(
                new EventId(1316, "RedisBroadcastUnavailable"),
                exception,
                "Could not subscribe to keyspace notifications for namespace {Namespace}; the explicit invalidation channel is the only fan-out. The server needs notify-keyspace-events Kg$xe.",
                _options.Namespace
            );
            return false;
        }
    }

    /// <summary>
    /// Whether the server's <c>notify-keyspace-events</c> covers what broadcast mode listens
    /// for. A subscription alone proves nothing: the server accepts it and simply never
    /// publishes. A server that refuses <c>CONFIG GET</c> (a managed offering, an ACL) cannot be
    /// checked and is trusted, because the setting may well be applied out of band.
    /// </summary>
    private async Task<bool> KeyspaceNotificationsEnabledAsync(
        IConnectionMultiplexer multiplexer,
        CancellationToken cancellationToken
    )
    {
        var server = multiplexer
            .GetEndPoints()
            .Select(endpoint => multiplexer.GetServer(endpoint))
            .FirstOrDefault(candidate =>
                candidate.IsConnected && candidate.ServerType != ServerType.Sentinel
            );
        if (server is null)
        {
            return true;
        }

        string? flags;
        try
        {
            var result = await server
                .ExecuteAsync("CONFIG", "GET", "notify-keyspace-events")
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            flags = RedisInvalidationDecoder.ReadConfigValue(result);
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            if (_logger.IsEnabled(LogLevel.Debug))
            {
                _logger.LogDebug(
                    exception,
                    "notify-keyspace-events could not be read for namespace {Namespace}; keyspace subscriptions proceed unverified.",
                    _options.Namespace
                );
            }

            return true;
        }

        return flags is null || RedisInvalidationDecoder.KeyspaceNotificationsCover(flags);
    }

    /// <summary>
    /// Attaches a handler owned by this channel to <paramref name="channel"/>. StackExchange.Redis
    /// attaches a handler or queue before the server confirms the subscription and keeps it when
    /// that fails, so a failed attempt detaches exactly its own handler before the caller retries;
    /// nothing else subscribed to the channel on the same multiplexer is touched.
    /// </summary>
    private async Task<OwnedSubscription> SubscribeOwnedAsync(
        ISubscriber subscriber,
        RedisChannel channel,
        Action<RedisChannel, RedisValue> apply,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var subscription = new OwnedSubscription(subscriber, channel, apply, _received.Writer);
        // The SDK call cannot be cancelled. Record the handler first and join the call before
        // the worker stops, so disposal detaches a late result instead of abandoning it.
        _owned.Add(subscription);
        try
        {
            await subscriber.SubscribeAsync(channel, subscription.Handler).ConfigureAwait(false);
        }
        catch (Exception)
        {
            _owned.Remove(subscription);
            await DetachAsync(subscription).ConfigureAwait(false);
            throw;
        }

        cancellationToken.ThrowIfCancellationRequested();
        return subscription;
    }

    /// <summary>
    /// Removes one handler this channel attached. The SDK drops it from its subscription at once,
    /// connected or not, and unsubscribes on the server only when no other handler or queue is
    /// left on that channel.
    /// </summary>
    private async Task DetachAsync(OwnedSubscription subscription)
    {
        try
        {
            await subscription
                .Subscriber.UnsubscribeAsync(subscription.Channel, subscription.Handler)
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            if (_logger.IsEnabled(LogLevel.Debug))
            {
                _logger.LogDebug(
                    exception,
                    "Unsubscribe from {Channel} failed.",
                    subscription.Channel.ToString()
                );
            }
        }
    }
}
