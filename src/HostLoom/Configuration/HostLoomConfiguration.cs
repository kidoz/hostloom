using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using HostLoom.Pipelines;
using Microsoft.Extensions.DependencyInjection;

namespace HostLoom;

internal sealed class HostLoomConfiguration(IServiceCollection services)
{
    private readonly ConcurrentDictionary<
        (Type RequestType, Type ResponseType),
        Lazy<bool>
    > _openBehaviorValidations = new();
    private readonly Dictionary<
        RequestAddress,
        Dictionary<string, HandlerRegistration>
    > _endpoints = [];
    private readonly Dictionary<
        RequestAddress,
        Dictionary<string, StreamHandlerRegistration>
    > _streams = [];
    private readonly Dictionary<
        TopicSubscription,
        Dictionary<string, SubscriberRegistration>
    > _subscriptions = [];
    private readonly HashSet<string> _messageTypes = new(StringComparer.Ordinal);
    private readonly List<Type> _openBehaviorTypes = [];
    private bool _inbox;
    private bool _outbox;

    public MessageNames Names { get; } = new();

    public IReadOnlyCollection<RequestAddress> Endpoints => _endpoints.Keys;

    /// <summary>Endpoints that registered at least one stream handler.</summary>
    public IReadOnlyCollection<RequestAddress> StreamEndpoints => _streams.Keys;

    public void AddOpenBehavior(Type behaviorType) => _openBehaviorTypes.Add(behaviorType);

    public void ValidateOpenBehaviorConstraints(Type requestType, Type responseType)
    {
        // DI skips incompatible open generics when resolving an IEnumerable. Validate once per
        // contract so a request cannot reach its handler with a behavior silently omitted.
        _ = _openBehaviorValidations
            .GetOrAdd(
                (requestType, responseType),
                key => new Lazy<bool>(() =>
                {
                    foreach (var behaviorType in _openBehaviorTypes)
                    {
                        _ = behaviorType.MakeGenericType(requestType, responseType);
                    }
                    return true;
                })
            )
            .Value;
    }

    public void ValidateHandlerLifetimes()
    {
        foreach (var (serviceType, implementationType) in HandlerTypes())
        {
            var effective = services.LastOrDefault(descriptor =>
                descriptor.ServiceType == serviceType && !descriptor.IsKeyedService
            );
            if (effective?.Lifetime == ServiceLifetime.Singleton)
            {
                throw new InvalidOperationException(
                    $"Handler '{implementationType}' was registered as a singleton. Register it as scoped or transient so each delivery has its own handler instance."
                );
            }
        }
    }

    private IEnumerable<(Type ServiceType, Type ImplementationType)> HandlerTypes()
    {
        foreach (var registration in _endpoints.Values.SelectMany(handlers => handlers.Values))
            yield return (registration.HandlerServiceType, registration.HandlerImplementationType);
        foreach (var registration in _streams.Values.SelectMany(handlers => handlers.Values))
            yield return (registration.HandlerServiceType, registration.HandlerImplementationType);
        foreach (
            var handlerType in _subscriptions
                .Values.SelectMany(handlers => handlers.Values)
                .SelectMany(registration => registration.HandlerTypes)
        )
            yield return (handlerType, handlerType);
    }

    /// <summary>
    /// Records the one inbox registration. A second would append another filter over the same
    /// store, and the inner filter would take every delivery the outer one recorded for a
    /// duplicate, so no event handler would ever run.
    /// </summary>
    public void EnableInbox()
    {
        if (_inbox)
        {
            throw new InvalidOperationException(
                "The inbox is already enabled for this HostLoom application. Call UseInbox or "
                    + "UseInMemoryInbox once: a second inbox filter would take every delivery for a "
                    + "duplicate, and its store and window would not replace the first ones."
            );
        }

        _inbox = true;
    }

    /// <summary>
    /// Records the one outbox registration. A second would keep the first store without a word
    /// and merge its options into the first's.
    /// </summary>
    public void EnableOutbox()
    {
        if (_outbox)
        {
            throw new InvalidOperationException(
                "The outbox is already enabled for this HostLoom application. Call UseOutbox or "
                    + "UseInMemoryOutbox once, with every option in its configure delegate: a second "
                    + "call's store would be ignored."
            );
        }

        _outbox = true;
    }

    /// <summary>
    /// Receive-pipeline filters, in registration order. Composed once when the dispatcher is
    /// constructed, so stateful filters such as a circuit breaker span every delivery.
    /// </summary>
    public Action<PipeBuilder<ReceiveContext>, IServiceProvider>? ReceivePipeline
    {
        get;
        private set;
    }

    public void ConfigureReceivePipeline(Action<PipeBuilder<ReceiveContext>> configure) =>
        ReceivePipeline += (builder, _) => configure(builder);

    public void ConfigureReceivePipeline(
        Action<PipeBuilder<ReceiveContext>, IServiceProvider> configure
    ) => ReceivePipeline += configure;

    public void AddHandler(HandlerRegistration registration, RequestAddress endpoint)
    {
        if (!_messageTypes.Add(registration.MessageType))
        {
            throw new InvalidOperationException(
                $"A handler for '{registration.MessageType}' is already registered."
            );
        }

        if (!_endpoints.TryGetValue(endpoint, out var handlers))
        {
            handlers = new Dictionary<string, HandlerRegistration>(StringComparer.Ordinal);
            _endpoints[endpoint] = handlers;
        }

        handlers.Add(registration.MessageType, registration);
    }

    /// <summary>
    /// Records one stream handler. A message type already registered as a request or a stream
    /// is rejected: both are looked up by the same logical name, and one type cannot be both.
    /// </summary>
    public void AddStreamHandler(StreamHandlerRegistration registration, RequestAddress endpoint)
    {
        if (!_messageTypes.Add(registration.MessageType))
        {
            throw new InvalidOperationException(
                $"A handler for '{registration.MessageType}' is already registered."
            );
        }

        if (!_streams.TryGetValue(endpoint, out var handlers))
        {
            handlers = new Dictionary<string, StreamHandlerRegistration>(StringComparer.Ordinal);
            _streams[endpoint] = handlers;
        }

        handlers.Add(registration.MessageType, registration);
    }

    /// <summary>Every (topic, subscription) pair that must be attached at startup.</summary>
    public IReadOnlyCollection<TopicSubscription> Subscriptions => _subscriptions.Keys;

    /// <summary>
    /// Unlike request handlers, several subscriptions may consume the same event type, and several
    /// handlers may consume it within one subscription. Only the (topic, subscription, type) triple
    /// is unique, and the handlers themselves are resolved as a set from the container.
    /// </summary>
    public void AddSubscriber(
        SubscriberRegistration registration,
        TopicSubscription subscription,
        Type handlerType
    )
    {
        if (!_subscriptions.TryGetValue(subscription, out var subscribers))
        {
            subscribers = new Dictionary<string, SubscriberRegistration>(StringComparer.Ordinal);
            _subscriptions[subscription] = subscribers;
        }

        if (!subscribers.TryGetValue(registration.MessageType, out var existing))
        {
            existing = registration;
            subscribers[registration.MessageType] = existing;
        }

        if (existing.EventType != registration.EventType)
            throw new InvalidOperationException(
                $"Event contract '{registration.MessageType}' is ambiguous."
            );

        if (!existing.HandlerTypes.Contains(handlerType))
        {
            existing.HandlerTypes.Add(handlerType);
        }
    }

    public bool TryGetSubscriber(
        RequestAddress topic,
        string subscription,
        string messageType,
        [NotNullWhen(true)] out SubscriberRegistration? registration
    )
    {
        registration = null;
        return _subscriptions.TryGetValue(
                new TopicSubscription(topic, subscription),
                out var subscribers
            ) && subscribers.TryGetValue(messageType, out registration);
    }

    /// <summary>
    /// Resolves a handler within the endpoint that received the request. Registrations are
    /// endpoint-scoped so an envelope delivered to the wrong endpoint is not executed there.
    /// </summary>
    public bool TryGetHandler(
        RequestAddress endpoint,
        string messageType,
        [NotNullWhen(true)] out HandlerRegistration? registration
    )
    {
        registration = null;
        return _endpoints.TryGetValue(endpoint, out var handlers)
            && handlers.TryGetValue(messageType, out registration);
    }

    /// <summary>Resolves a stream handler on the endpoint that accepted the stream.</summary>
    public bool TryGetStreamHandler(
        RequestAddress endpoint,
        string messageType,
        [NotNullWhen(true)] out StreamHandlerRegistration? registration
    )
    {
        registration = null;
        return _streams.TryGetValue(endpoint, out var handlers)
            && handlers.TryGetValue(messageType, out registration);
    }
}

internal sealed record HandlerRegistration(
    string MessageType,
    Type RequestType,
    Type ResponseType,
    Type ExecutorType,
    Type HandlerServiceType,
    Type HandlerImplementationType
);

internal sealed record StreamHandlerRegistration(
    string MessageType,
    Type RequestType,
    Type ItemType,
    Type ExecutorType,
    Type HandlerServiceType,
    Type HandlerImplementationType
);

internal sealed record SubscriberRegistration(string MessageType, Type EventType, Type ExecutorType)
{
    /// <summary>Handlers for this event type within one subscription, in registration order.</summary>
    public List<Type> HandlerTypes { get; } = [];
}

/// <summary>A named consumer of a topic. Distinct names on one topic each receive every event.</summary>
internal readonly record struct TopicSubscription(RequestAddress Topic, string Name);
