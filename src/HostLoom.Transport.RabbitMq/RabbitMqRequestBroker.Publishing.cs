using System.Diagnostics;
using System.Net.Sockets;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace HostLoom.Transport.RabbitMq;

public sealed partial class RabbitMqRequestBroker
{
    public async ValueTask PublishAsync(
        RequestAddress topic,
        ReadOnlyMemory<byte> frame,
        CancellationToken cancellationToken
    )
    {
        using var deadline = new CancellationTokenSource(_options.PublishTimeout, _clock);
        using var operation = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            deadline.Token,
            _shutdownToken
        );
        try
        {
            await EnsureConnectionAsync(operation.Token).ConfigureAwait(false);
            await PublishFrameAsync(
                    topic,
                    new BasicProperties
                    {
                        ContentType = ContentType,
                        Persistent = _options.DurableTopics,
                    },
                    frame,
                    isEvent: true,
                    operation.Token,
                    deadline.Token
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Rethrown with the caller's token rather than the linked one this call waited on.
            cancellationToken.ThrowIfCancellationRequested();
            throw;
        }
        catch (Exception exception) when (_disposed && IsCancellationOrTransportFailure(exception))
        {
            throw new ObjectDisposedException(nameof(RabbitMqRequestBroker));
        }
        catch (OperationCanceledException exception) when (deadline.IsCancellationRequested)
        {
            throw new TimeoutException(
                "The RabbitMQ event publication deadline elapsed.",
                exception
            );
        }
        catch (Exception exception) when (IsTransportFailure(exception))
        {
            throw new MessagingTransportException(
                topic,
                $"RabbitMQ could not publish the event to '{topic}'; whether the broker accepted it is unknown.",
                exception
            );
        }
    }

    /// <summary>
    /// Client-library and network failures, which callers receive as
    /// <see cref="MessagingTransportException"/>: a nacked publication, a closed connection or
    /// channel, an unreachable broker, a refused login, a protocol error, or the client
    /// library's own operation timeout. Argument and state errors a caller caused are not.
    /// </summary>
    private static bool IsTransportFailure(Exception exception) =>
        exception is RabbitMQClientException or IOException or SocketException or TimeoutException;

    private static bool IsCancellationOrTransportFailure(Exception exception) =>
        exception is OperationCanceledException || IsTransportFailure(exception);

    /// <summary>
    /// Publishes one frame and records the outcome the broker gave it. A caller that walked away
    /// or a broker being disposed is neither an outcome nor a failure, so neither is counted; the
    /// deadline elapsing is, because that is what an operator watching the broker needs to see.
    /// </summary>
    private async ValueTask PublishFrameAsync(
        RequestAddress address,
        BasicProperties properties,
        ReadOnlyMemory<byte> frame,
        bool isEvent,
        CancellationToken cancellationToken,
        CancellationToken deadline
    )
    {
        var started = Stopwatch.GetTimestamp();
        string? outcome = "failed";
        try
        {
            await PublishFrameCoreAsync(address, properties, frame, isEvent, cancellationToken)
                .ConfigureAwait(false);
            outcome = "confirmed";
        }
        catch (PublishException exception) when (exception.IsReturn)
        {
            outcome = "returned";
            throw;
        }
        catch (OperationCanceledException)
        {
            outcome = deadline.IsCancellationRequested ? "timed_out" : null;
            throw;
        }
        catch (ObjectDisposedException)
        {
            outcome = null;
            throw;
        }
        finally
        {
            if (outcome is not null)
            {
                var tags = new TagList { _clientTag, new(RabbitMqDiagnostics.OutcomeTag, outcome) };
                RabbitMqDiagnostics.Publishes.Add(1, tags);
                RabbitMqDiagnostics.PublishDuration.Record(
                    Stopwatch.GetElapsedTime(started).TotalSeconds,
                    tags
                );
            }
        }
    }

    /// <summary>
    /// Publishes on a channel rented exclusively from the pool. Only a publication that completed
    /// returns its channel; anything else, a return or nack included, discards it, because a late
    /// confirmation may still arrive on it. Neither waits for a channel to close, so the caller's
    /// deadline bounds this whole call.
    /// </summary>
    private async ValueTask PublishFrameCoreAsync(
        RequestAddress address,
        BasicProperties properties,
        ReadOnlyMemory<byte> frame,
        bool isEvent,
        CancellationToken cancellationToken
    )
    {
        var channel = await _publishers
            .RentAsync(OpenPublisherAsync, cancellationToken)
            .ConfigureAwait(false);
        var published = false;
        try
        {
            if (isEvent)
                await DeclareTopicAsync(channel, address, cancellationToken).ConfigureAwait(false);
            await channel
                .BasicPublishAsync(
                    exchange: isEvent ? address.Value : string.Empty,
                    routingKey: isEvent
                        ? string.Empty
                        : RabbitMqQueueNames.Request(address.Value, _queueNaming),
                    mandatory: !isEvent,
                    basicProperties: properties,
                    body: frame,
                    cancellationToken: cancellationToken
                )
                .ConfigureAwait(false);
            published = true;
        }
        finally
        {
            if (published)
                _publishers.Return(channel);
            else
            {
                if (isEvent)
                    _declaredTopics.TryRemove(address, out _);
                _publishers.Discard(channel);
            }
        }
    }

    private async ValueTask<IChannel> OpenPublisherAsync(CancellationToken cancellationToken)
    {
        var connection = await EnsureConnectionAsync(cancellationToken).ConfigureAwait(false);
        return await connection
            .CreateChannelAsync(
                new CreateChannelOptions(
                    publisherConfirmationsEnabled: true,
                    publisherConfirmationTrackingEnabled: true
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public async ValueTask<ReadOnlyMemory<byte>> RequestAsync(
        RequestAddress address,
        ReadOnlyMemory<byte> request,
        Guid requestId,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        using var deadline = new CancellationTokenSource(timeout, _clock);
        using var operation = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            deadline.Token,
            _shutdownToken
        );
        var completion = new TaskCompletionSource<ReadOnlyMemory<byte>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var registered = false;
        try
        {
            await EnsureClientAsync(operation.Token).ConfigureAwait(false);
            if (!_pending.TryAdd(requestId, completion))
                throw new InvalidOperationException(
                    $"Request id '{requestId}' is already pending."
                );
            registered = true;
            var properties = new BasicProperties
            {
                ContentType = ContentType,
                CorrelationId = requestId.ToString("N"),
                ReplyTo = _replyQueue,
                Expiration = Milliseconds(timeout),
            };

            try
            {
                await PublishFrameAsync(
                        address,
                        properties,
                        request,
                        isEvent: false,
                        operation.Token,
                        deadline.Token
                    )
                    .ConfigureAwait(false);
            }
            catch (PublishException exception) when (exception.IsReturn)
            {
                // An unroutable request follows the request/response timeout contract.
            }

            return await completion.Task.WaitAsync(operation.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Rethrown with the caller's token rather than the linked one this call waited on.
            cancellationToken.ThrowIfCancellationRequested();
            throw;
        }
        catch (Exception exception) when (_disposed && IsCancellationOrTransportFailure(exception))
        {
            throw new ObjectDisposedException(nameof(RabbitMqRequestBroker));
        }
        catch (OperationCanceledException exception) when (deadline.IsCancellationRequested)
        {
            throw new RequestTimeoutException(address, timeout, exception);
        }
        catch (Exception exception) when (IsTransportFailure(exception))
        {
            throw new MessagingTransportException(
                address,
                $"RabbitMQ could not send the request to '{address}'; whether the broker accepted it is unknown.",
                exception
            );
        }
        finally
        {
            if (registered)
                _pending.TryRemove(requestId, out _);
        }
    }
}
