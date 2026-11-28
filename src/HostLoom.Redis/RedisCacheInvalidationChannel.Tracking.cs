using HostLoom.Redis.Internal;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace HostLoom.Redis;

public sealed partial class RedisCacheInvalidationChannel
{
    private async Task<bool> EnableTrackingAsync(
        IConnectionMultiplexer multiplexer,
        CancellationToken cancellationToken
    )
    {
        var delay = _connection.Options.InitialRetryDelay;
        var attempts = _connection.Options.MaxClientCommandRetries + 1;
        for (var attempt = 1; attempt <= attempts; attempt++)
        {
            try
            {
                _trackingSubscription ??= await SubscribeOwnedAsync(
                        multiplexer.GetSubscriber(),
                        RedisChannel.Literal(RedisInvalidationDecoder.TrackingChannel),
                        (_, message) => HandleTrackingMessage(message),
                        cancellationToken
                    )
                    .ConfigureAwait(false);

                var servers = multiplexer
                    .GetEndPoints()
                    .Select(endpoint => multiplexer.GetServer(endpoint))
                    .Where(server => server.IsConnected && server.ServerType != ServerType.Sentinel)
                    .ToArray();
                if (servers.Length == 0)
                {
                    throw new InvalidOperationException("No connected Redis servers for tracking.");
                }

                var trackingGate = RedisMultiplexerRegistry.TrackingGate(multiplexer);
                await trackingGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    await Task.WhenAll(
                            servers.Select(async server =>
                            {
                                // Client IDs and tracking state are local to a server. Register replicas
                                // too: promotion can happen without either of our sockets reconnecting.
                                var list = await server
                                    .ExecuteAsync("CLIENT", "LIST", "TYPE", "pubsub")
                                    .WaitAsync(cancellationToken)
                                    .ConfigureAwait(false);
                                var subscriberId = RedisInvalidationDecoder.FindSubscriberClientId(
                                    (string?)list,
                                    _connection.ClientName,
                                    out var matches
                                );
                                if (subscriberId is null)
                                {
                                    throw new InvalidOperationException(
                                        $"No pub/sub client named '{_connection.ClientName}' on {server.EndPoint} yet."
                                    );
                                }

                                if (matches > 1)
                                {
                                    // Redirecting to the wrong one would send this process's
                                    // invalidations elsewhere while reporting tracking as
                                    // enabled; the explicit channel is the honest fallback.
                                    throw new InvalidOperationException(
                                        $"{matches} pub/sub clients on {server.EndPoint} are named '{_connection.ClientName}'; tracking needs a client name unique to this process (Redis:ClientName, or the ClientName of an externally supplied multiplexer)."
                                    );
                                }

                                await RegisterTrackingAsync(
                                        server,
                                        subscriberId.Value,
                                        cancellationToken
                                    )
                                    .ConfigureAwait(false);
                            })
                        )
                        .ConfigureAwait(false);
                }
                finally
                {
                    trackingGate.Release();
                }
                Interlocked.Increment(ref _trackingInitialisations);
                return true;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                if (attempt == attempts)
                {
                    _logger.LogWarning(
                        new EventId(1315, "RedisTrackingUnavailable"),
                        exception,
                        "Could not enable client tracking for namespace {Namespace} after {Attempts} attempts; the explicit invalidation channel is the only fan-out. An externally supplied multiplexer needs allowAdmin=true for the CLIENT commands.",
                        _options.Namespace,
                        attempts
                    );
                    return false;
                }

                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                delay = delay * 2 > MaxRetryDelay ? MaxRetryDelay : delay * 2;
            }
        }

        return false;
    }

    private async Task RegisterTrackingAsync(
        IServer server,
        long subscriberId,
        CancellationToken token
    )
    {
        var info = (RedisResult[])
            (
                await server
                    .ExecuteAsync("CLIENT", "TRACKINGINFO")
                    .WaitAsync(token)
                    .ConfigureAwait(false)
            )!;
        string[] flags = [];
        string[] prefixes = [];
        long redirect = -1;
        for (var i = 0; i + 1 < info.Length; i += 2)
        {
            switch ((string?)info[i])
            {
                case "flags":
                    flags = (string[])info[i + 1]!;
                    break;
                case "prefixes":
                    prefixes = (string[])info[i + 1]!;
                    break;
                case "redirect":
                    redirect = (long)info[i + 1];
                    break;
            }
        }
        var configured =
            flags.Contains("on")
            && flags.Contains("bcast")
            && flags.Contains("noloop")
            && !flags.Contains("broken_redirect")
            && redirect == subscriberId;
        var covered = prefixes.Any(prefix =>
            _layout.DataPrefix.StartsWith(prefix, StringComparison.Ordinal)
        );
        if (configured && covered)
        {
            return;
        }

        // Redis rejects duplicate PREFIX arguments. Add only a missing prefix when
        // the redirect is healthy. A replaced subscriber requires resetting tracking;
        // preserve every prefix owned by other channels on the same connection.
        var wanted =
            configured ? new[] { _layout.DataPrefix }
            : covered ? prefixes
            : prefixes.Append(_layout.DataPrefix).Distinct().ToArray();
        if (!configured && flags.Contains("on"))
        {
            await server
                .ExecuteAsync("CLIENT", "TRACKING", "OFF")
                .WaitAsync(token)
                .ConfigureAwait(false);
        }
        var arguments = new List<object>
        {
            "TRACKING",
            "ON",
            "REDIRECT",
            subscriberId,
            "BCAST",
            "NOLOOP",
        };
        foreach (var prefix in wanted)
        {
            arguments.Add("PREFIX");
            arguments.Add(prefix);
        }
        // RESP2 redirects invalidations directly to this node's pub/sub socket;
        // no per-node SUBSCRIBE is needed. BCAST covers local write populations.
        await server
            .ExecuteAsync(_connection.Options.DatabaseIndex, "CLIENT", arguments)
            .WaitAsync(token)
            .ConfigureAwait(false);
    }
}
