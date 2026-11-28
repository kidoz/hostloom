using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace HostLoom.Transport.RabbitMq;

public sealed partial class RabbitMqRequestBroker
{
    /// <summary>
    /// A topic is a fanout exchange; a subscription is a versioned, role-qualified queue bound
    /// to it. Fanout because every subscription must receive every event, and a durable named queue
    /// because a subscription's backlog has to survive the consumer being away.
    /// </summary>
    public async ValueTask<IAsyncDisposable> SubscribeAsync(
        RequestAddress topic,
        string subscription,
        EventFrameHandler handler,
        CancellationToken cancellationToken
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscription);
        ArgumentNullException.ThrowIfNull(handler);

        var queue = RabbitMqQueueNames.Subscription(topic.Value, subscription, _queueNaming);
        return await ConsumerSubscription
            .StartAsync(
                this,
                queue,
                EventRole,
                (owner, restoring, token) =>
                    ConsumeEventsAsync(owner, topic, queue, handler, restoring, token),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Opens a channel that declares the topic, the subscription queue, and its binding, and
    /// consumes the queue: how a subscription starts, and how it is restored after the broker
    /// cancels its consumer. A restoration declares the exchange again even when this broker
    /// already has, because whatever deleted the queue may have deleted the exchange with it.
    /// </summary>
    private async Task<Consumption> ConsumeEventsAsync(
        ConsumerSubscription owner,
        RequestAddress topic,
        string queue,
        EventFrameHandler handler,
        bool restoring,
        CancellationToken cancellationToken
    )
    {
        var connection = await EnsureConnectionAsync(cancellationToken).ConfigureAwait(false);
        var channel = await connection
            .CreateChannelAsync(
                ConsumerChannelOptions(_options.EventDispatchConcurrency),
                cancellationToken
            )
            .ConfigureAwait(false);
        try
        {
            await DeclareTopicAsync(channel, topic, cancellationToken, force: restoring)
                .ConfigureAwait(false);
            await channel
                .QueueDeclareAsync(
                    queue: queue,
                    durable: _options.DurableTopics,
                    exclusive: false,
                    autoDelete: false,
                    arguments: QueueArguments(),
                    cancellationToken: cancellationToken
                )
                .ConfigureAwait(false);
            await channel
                .QueueBindAsync(
                    queue: queue,
                    exchange: topic.Value,
                    routingKey: string.Empty,
                    arguments: null,
                    cancellationToken: cancellationToken
                )
                .ConfigureAwait(false);
            await channel
                .BasicQosAsync(0, _options.PrefetchCount, global: false, cancellationToken)
                .ConfigureAwait(false);

            var consumer = owner.CreateConsumer(channel);
            consumer.ReceivedAsync += (_, delivery) =>
                HandleEventAsync(channel, owner, delivery, handler);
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

    private async Task HandleEventAsync(
        IChannel channel,
        ConsumerSubscription owner,
        BasicDeliverEventArgs delivery,
        EventFrameHandler handler
    )
    {
        if (!owner.TryEnter())
        {
            await RequeueAsync(channel, delivery.DeliveryTag).ConfigureAwait(false);
            return;
        }

        try
        {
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
                    await handler(delivery.Body, linked.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (linked.IsCancellationRequested)
                {
                    await RequeueAsync(channel, delivery.DeliveryTag).ConfigureAwait(false);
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

            // On the delivery's own token, as a reply is: see HandleRequestAsync.
            await AcknowledgeAsync(channel, owner, delivery).ConfigureAwait(false);
        }
        finally
        {
            owner.Exit();
        }
    }
}
