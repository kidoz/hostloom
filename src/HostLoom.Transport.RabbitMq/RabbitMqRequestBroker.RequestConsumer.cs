using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace HostLoom.Transport.RabbitMq;

public sealed partial class RabbitMqRequestBroker
{
    public async ValueTask<IAsyncDisposable> ListenAsync(
        RequestAddress address,
        RequestFrameHandler handler,
        CancellationToken cancellationToken
    )
    {
        var queue = RabbitMqQueueNames.Request(address.Value, _queueNaming);
        return await ConsumerSubscription
            .StartAsync(
                this,
                queue,
                RequestRole,
                (owner, _, token) => ConsumeRequestsAsync(owner, queue, handler, token),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Opens a channel that declares the request queue and consumes it: how a listener starts,
    /// and how it is restored after the broker cancels its consumer.
    /// </summary>
    private async Task<Consumption> ConsumeRequestsAsync(
        ConsumerSubscription owner,
        string queue,
        RequestFrameHandler handler,
        CancellationToken cancellationToken
    )
    {
        var connection = await EnsureConnectionAsync(cancellationToken).ConfigureAwait(false);
        var channel = await connection
            .CreateChannelAsync(
                ConsumerChannelOptions(_options.RequestDispatchConcurrency),
                cancellationToken
            )
            .ConfigureAwait(false);
        try
        {
            await channel
                .QueueDeclareAsync(
                    queue: queue,
                    durable: _options.DurableRequestQueues,
                    exclusive: false,
                    autoDelete: false,
                    arguments: QueueArguments(),
                    cancellationToken: cancellationToken
                )
                .ConfigureAwait(false);
            await channel
                .BasicQosAsync(0, _options.PrefetchCount, global: false, cancellationToken)
                .ConfigureAwait(false);

            var consumer = owner.CreateConsumer(channel);
            consumer.ReceivedAsync += (_, delivery) =>
                HandleRequestAsync(channel, owner, delivery, handler);
            var consumerTag = await channel
                .BasicConsumeAsync(queue, autoAck: false, consumer, cancellationToken)
                .ConfigureAwait(false);
            return new Consumption(channel, consumerTag);
        }
        catch
        {
            _ = _consumerChannels.Start(channel);
            throw;
        }
    }

    private async Task HandleRequestAsync(
        IChannel channel,
        ConsumerSubscription owner,
        BasicDeliverEventArgs delivery,
        RequestFrameHandler handler
    )
    {
        if (!owner.TryEnter())
        {
            await RequeueAsync(channel, delivery.DeliveryTag).ConfigureAwait(false);
            return;
        }

        try
        {
            string replyTo;
            ReadOnlyMemory<byte> response;
            using (
                var linked = CancellationTokenSource.CreateLinkedTokenSource(
                    delivery.CancellationToken,
                    owner.Stopping
                )
            )
            {
                try
                {
                    ValidateFrameSize(delivery.Body.Length);
                    // Checked before the handler runs: the property is caller-controlled and
                    // becomes a default-exchange routing key, so a request naming any other
                    // queue must not be executed and then answered into it.
                    var requested = delivery.BasicProperties.ReplyTo;
                    if (!IsAcceptableReplyQueue(requested, _options.AllowNamedReplyQueues))
                    {
                        throw new MalformedEnvelopeException(
                            "RabbitMQ request did not name a server-named reply queue; set RabbitMqOptions.AllowNamedReplyQueues to answer declared queues."
                        );
                    }

                    replyTo = requested;
                    response = await handler(delivery.Body, linked.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (linked.IsCancellationRequested)
                {
                    await RequeueAsync(channel, delivery.DeliveryTag).ConfigureAwait(false);
                    return;
                }
                catch (RequestExpiredException exception)
                {
                    await RejectAsync(channel, owner, delivery, exception).ConfigureAwait(false);
                    return;
                }
                catch (ReceiveSuspendedException exception)
                {
                    await RequeueAsync(channel, delivery.DeliveryTag).ConfigureAwait(false);
                    owner.SchedulePause(exception.ResumeAt);
                    return;
                }
                catch (Exception exception)
                {
                    await RejectAsync(channel, owner, delivery, exception).ConfigureAwait(false);
                    return;
                }
            }

            // Answered and acknowledged on the delivery's own token, not the listener's: a stop
            // keeps the channel open until its handlers return, so a handler that finished in
            // spite of its cancellation is answered rather than run again.
            try
            {
                await channel
                    .BasicPublishAsync(
                        exchange: string.Empty,
                        routingKey: replyTo,
                        mandatory: true,
                        basicProperties: new BasicProperties
                        {
                            ContentType = ContentType,
                            CorrelationId = delivery.BasicProperties.CorrelationId,
                        },
                        body: response,
                        cancellationToken: delivery.CancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception exception) when (IsChannelClosing(channel, exception, delivery))
            {
                ReportUnsettled(owner, delivery, "answered", exception);
                return;
            }
            catch (Exception exception)
            {
                await RejectAsync(channel, owner, delivery, exception).ConfigureAwait(false);
                return;
            }

            await AcknowledgeAsync(channel, owner, delivery).ConfigureAwait(false);
        }
        finally
        {
            owner.Exit();
        }
    }

    /// <summary>
    /// Acknowledges a delivery its handler completed. An acknowledgement a closing channel
    /// refuses is reported, not thrown: the broker hands the delivery back when the channel
    /// closes. One an open channel refuses is rejected, as a failed reply is.
    /// </summary>
    private async ValueTask AcknowledgeAsync(
        IChannel channel,
        ConsumerSubscription owner,
        BasicDeliverEventArgs delivery
    )
    {
        try
        {
            await channel
                .BasicAckAsync(delivery.DeliveryTag, multiple: false, delivery.CancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception exception) when (IsChannelClosing(channel, exception, delivery))
        {
            ReportUnsettled(owner, delivery, "acknowledged", exception);
        }
        catch (Exception exception)
        {
            await RejectAsync(channel, owner, delivery, exception).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Rejects a delivery without requeue, which routes it to the dead-letter exchange when one
    /// is configured, then logs why. A rejection that cannot be sent is reported instead: the
    /// delivery was neither rejected nor dead-lettered, and the broker redelivers it.
    /// </summary>
    private async ValueTask RejectAsync(
        IChannel channel,
        ConsumerSubscription owner,
        BasicDeliverEventArgs delivery,
        Exception exception
    )
    {
        try
        {
            await channel
                .BasicRejectAsync(delivery.DeliveryTag, requeue: false, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            ReportUnsettled(
                owner,
                delivery,
                "rejected",
                new AggregateException(exception, failure)
            );
            return;
        }

        RecordRejection(exception);
        _logger.LogError(
            new EventId(1401, "RabbitMqDeliveryRejected"),
            exception,
            "RabbitMQ delivery {DeliveryTag} failed and is rejected without requeue. Dead-letter exchange configured: {HasDeadLetterExchange}.",
            delivery.DeliveryTag,
            !string.IsNullOrEmpty(_options.DeadLetterExchange)
        );
    }

    /// <summary>
    /// Whether a reply or acknowledgement failed because its channel is closing or closed, in
    /// which case the delivery is left for the broker to hand back rather than rejected: neither
    /// the handler nor the message is what failed, and a rejection could not be sent either.
    /// </summary>
    private static bool IsChannelClosing(
        IChannel channel,
        Exception exception,
        BasicDeliverEventArgs delivery
    ) =>
        exception is AlreadyClosedException or ObjectDisposedException
        || (
            exception is OperationCanceledException
            && delivery.CancellationToken.IsCancellationRequested
        )
        || !channel.IsOpen;

    /// <summary>
    /// Reports a delivery whose reply, acknowledgement, or rejection could not be sent because its
    /// channel is closing or closed, as it is once a stop gave up on a handler, the transport is
    /// being disposed, or the connection dropped. The broker hands an unacknowledged delivery
    /// back to its queue when the channel closes, so the delivery is counted as requeued; it is
    /// redelivered, and a handler that already ran may run again.
    /// </summary>
    private void ReportUnsettled(
        ConsumerSubscription owner,
        BasicDeliverEventArgs delivery,
        string settlement,
        Exception exception
    )
    {
        RabbitMqDiagnostics.DeliveriesRequeued.Add(1, _clientTag);
        _logger.LogWarning(
            new EventId(1405, "RabbitMqDeliveryUnsettled"),
            exception,
            "RabbitMQ delivery {DeliveryTag} from queue {Queue} could not be {Settlement} because its channel is closing; the broker redelivers it, so its handler may run again. Consumer stopping: {Stopping}.",
            delivery.DeliveryTag,
            owner.Queue,
            settlement,
            owner.Stopping.IsCancellationRequested || _shutdownToken.IsCancellationRequested
        );
    }

    /// <summary>
    /// Whether a request's <c>ReplyTo</c> may be answered. By default only a server-named queue
    /// (<c>amq.gen-…</c>), which is what this broker's own client sends, or a direct reply-to
    /// address qualifies. A client that sets the <c>amq.rabbitmq.reply-to</c> pseudo-queue has
    /// the broker rewrite it to <c>amq.rabbitmq.reply-to.</c> followed by a token for its
    /// channel before the request is queued, so that is the form a listener receives; the bare
    /// name is not an address a reply can reach. With named queues allowed, any well-formed AMQP
    /// queue name qualifies.
    /// </summary>
    internal static bool IsAcceptableReplyQueue(
        [NotNullWhen(true)] string? replyTo,
        bool allowNamedQueues
    )
    {
        if (string.IsNullOrEmpty(replyTo) || replyTo.Length > 255)
        {
            return false;
        }

        foreach (var character in replyTo)
        {
            if (char.IsWhiteSpace(character) || char.IsControl(character))
            {
                return false;
            }
        }

        return allowNamedQueues
            || replyTo.StartsWith("amq.gen-", StringComparison.Ordinal)
            || (
                replyTo.Length > DirectReplyToPrefix.Length
                && replyTo.StartsWith(DirectReplyToPrefix, StringComparison.Ordinal)
            );
    }

    /// <summary>
    /// Hands a delivery back to the queue when this process, not the message, is the reason it
    /// was not handled: the listener is stopping or the delivery was cancelled. The nack itself
    /// may fail on a closing channel, in which case the broker requeues the unacknowledged
    /// delivery when the channel goes, so the outcome is the same.
    /// </summary>
    private async ValueTask RequeueAsync(IChannel channel, ulong deliveryTag)
    {
        RabbitMqDiagnostics.DeliveriesRequeued.Add(1, _clientTag);
        try
        {
            await channel
                .BasicNackAsync(deliveryTag, multiple: false, requeue: true, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Closing channel: the broker requeues the unacknowledged delivery itself.
        }
    }

    /// <summary>
    /// Counts a delivery rejected without requeue. A malformed frame or an unacceptable reply
    /// queue is the message's fault; anything else, including a reply or acknowledgement an open
    /// channel refused, is counted against the handler side.
    /// </summary>
    private void RecordRejection(Exception exception) =>
        RabbitMqDiagnostics.DeliveriesRejected.Add(
            1,
            _clientTag,
            new(
                RabbitMqDiagnostics.ReasonTag,
                exception switch
                {
                    MalformedEnvelopeException => "malformed",
                    RequestExpiredException => "expired",
                    _ => "handler_failed",
                }
            )
        );

    /// <summary>Queue arguments shared by request and subscription queues; <see langword="null"/> when none apply.</summary>
    private Dictionary<string, object?>? QueueArguments() =>
        string.IsNullOrEmpty(_options.DeadLetterExchange)
            ? null
            : new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["x-dead-letter-exchange"] = _options.DeadLetterExchange,
            };
}
