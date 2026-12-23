using System.Diagnostics;
using System.Runtime.CompilerServices;
using HostLoom.Pipelines;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace HostLoom;

internal sealed partial class MessageDispatcher
{
    /// <summary>Fault type reported for any handler failure the caller is not allowed to read.</summary>
    internal const string HandlerFaultType = "HandlerFault";

    /// <summary>Fault message reported with <see cref="HandlerFaultType"/>.</summary>
    internal const string HandlerFaultMessage = "The request handler failed.";

    /// <summary>Fault type for a request whose message type has no handler on the endpoint.</summary>
    internal const string HandlerNotFoundFaultType = "HandlerNotFound";

    /// <summary>Fault type for a request whose declared response type does not match the registration.</summary>
    internal const string ResponseTypeMismatchFaultType = "ResponseTypeMismatch";

    /// <summary>
    /// Fault type for a request a receive filter completed without running its handler, such as
    /// <c>UseTerminal</c> or a conditional branch that ends the pipeline.
    /// </summary>
    internal const string HandlerNotRunFaultType = "HandlerNotRun";

    /// <summary>Fault message reported with <see cref="HandlerNotRunFaultType"/>.</summary>
    internal const string HandlerNotRunFaultMessage =
        "A receive filter completed the request without running its handler, so there is no response.";

    /// <summary>
    /// Metric tag used in place of a message type the endpoint does not know. The wire value is
    /// caller-controlled, so tagging it verbatim would let a caller mint unbounded time series.
    /// </summary>
    internal const string UnknownMessageTypeTag = "unknown";

    private readonly HostLoomConfiguration _configuration;
    private readonly IMessageSerializer _serializer;
    private readonly ReceivePipeline _receivePipeline;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly bool _includeFaultDetails;
    private readonly int _maxFrameBytes;
    private readonly ILogger<MessageDispatcher> _logger;
    private readonly TimeProvider _clock;
    private readonly ReceiveAdmission _admission;

    // Destinations come from endpoint registration. Never index this table by a wire type.
    private readonly Lock _warningsGate = new();
    private readonly Dictionary<
        RequestAddress,
        (DateTimeOffset Next, long Suppressed)
    > _unknownWarnings = [];

    [LoggerMessage(
        3320,
        LogLevel.Warning,
        "An unregistered message type reached endpoint '{Endpoint}'. Suppressed {Suppressed} similar warnings since the previous report."
    )]
    private static partial void LogUnknownType(ILogger logger, string endpoint, long suppressed);

    private void WarnUnknownType(RequestAddress endpoint, DateTimeOffset now)
    {
        if (!_logger.IsEnabled(LogLevel.Warning))
            return;
        long suppressed;
        lock (_warningsGate)
        {
            _unknownWarnings.TryGetValue(endpoint, out var previous);
            if (previous.Next > now)
            {
                _unknownWarnings[endpoint] = (previous.Next, previous.Suppressed + 1);
                return;
            }
            suppressed = previous.Suppressed;
            _unknownWarnings[endpoint] = (now.AddSeconds(10), 0);
        }
        LogUnknownType(_logger, endpoint.Value, suppressed);
    }

    public MessageDispatcher(
        HostLoomConfiguration configuration,
        IMessageSerializer serializer,
        ReceivePipeline receivePipeline,
        IServiceScopeFactory scopeFactory,
        IOptions<HostLoomOptions>? options = null,
        ILogger<MessageDispatcher>? logger = null,
        TimeProvider? timeProvider = null,
        ReceiveAdmission? admission = null
    )
    {
        _configuration = configuration;
        _serializer = serializer;
        _receivePipeline = receivePipeline;
        _scopeFactory = scopeFactory;
        _includeFaultDetails = options?.Value.IncludeFaultDetails ?? false;
        _maxFrameBytes = options?.Value.MaxFrameBytes ?? HostLoomOptions.DefaultMaxFrameBytes;
        _logger = logger ?? NullLogger<MessageDispatcher>.Instance;
        _clock = timeProvider ?? TimeProvider.System;
        _admission = admission ?? new ReceiveAdmission();
    }

    public async ValueTask<ReadOnlyMemory<byte>> DispatchAsync(
        RequestAddress endpoint,
        ReadOnlyMemory<byte> requestFrame,
        CancellationToken cancellationToken
    )
    {
        var request = WireEnvelopeCodec.Decode(requestFrame.Span, _maxFrameBytes);

        if (request.Kind is not MessageKind.Request)
        {
            throw new MalformedEnvelopeException(
                $"Expected a request envelope, received '{request.Kind}'."
            );
        }

        var now = _clock.GetUtcNow();
        if (request.ExpiresAt is { } expiresAt && expiresAt <= now)
        {
            HostLoomDiagnostics.RequestsExpired.Add(
                1,
                new TagList { { "messaging.destination.name", endpoint.Value } }
            );
            if (_logger.IsEnabled(LogLevel.Information))
            {
                _logger.LogInformation(
                    "Request on endpoint '{Endpoint}' expired at {ExpiresAt} and was not handled.",
                    endpoint.Value,
                    expiresAt
                );
            }
            throw new RequestExpiredException(endpoint, expiresAt);
        }

        var destination = new ReceiveDestination(endpoint.Value, null);
        if (_admission.TryGetSuspension(destination, now, out var resumeAt))
        {
            throw new ReceiveSuspendedException(endpoint, subscription: null, resumeAt);
        }

        if (
            !_configuration.TryGetHandler(
                endpoint,
                _configuration.Names.Resolve(request.MessageType),
                out var registration
            )
        )
        {
            var unknownTags = new TagList
            {
                { "messaging.destination.name", endpoint.Value },
                { "messaging.message.type", UnknownMessageTypeTag },
                { HostLoomDiagnostics.MessageKindTag, HostLoomDiagnostics.RequestKind },
            };
            WarnUnknownType(endpoint, now);
            return EncodeFault(
                request,
                unknownTags,
                new RemoteFault(
                    HandlerNotFoundFaultType,
                    $"No handler is registered for this message type on endpoint '{endpoint}'."
                )
            );
        }

        var tags = new TagList
        {
            { "messaging.destination.name", endpoint.Value },
            { "messaging.message.type", registration.MessageType },
            { HostLoomDiagnostics.MessageKindTag, HostLoomDiagnostics.RequestKind },
        };

        var registeredResponseType = MessageTypeName.For(registration.ResponseType);
        if (
            !string.Equals(
                _configuration.Names.Resolve(request.ResponseType),
                registeredResponseType,
                StringComparison.Ordinal
            )
        )
        {
            return EncodeFault(
                request,
                tags,
                new RemoteFault(
                    ResponseTypeMismatchFaultType,
                    "The declared response type does not match the registered request contract."
                )
            );
        }

        using var flow = MessageFlow.Begin(request);
        using var activity = HostLoomDiagnostics.ActivitySource.StartActivity(
            "hostloom handle request"
        );
        activity?.SetTag("messaging.operation.type", "process");
        activity?.SetTag("messaging.destination.name", endpoint.Value);
        activity?.SetTag("messaging.message.type", registration.MessageType);
        activity?.SetTag("messaging.message.id", request.MessageId);
        MessageFlow.Tag(activity);

        var start = Stopwatch.GetTimestamp();
        RequestReceiveContext? receiveContext = null;
        HostLoomDiagnostics.ActiveRequests.Add(1, tags);
        try
        {
            var message =
                _serializer.Deserialize(request.Body, registration.RequestType)
                ?? throw new MalformedEnvelopeException(
                    $"Request body for '{registration.MessageType}' was null."
                );

            receiveContext = new RequestReceiveContext(
                endpoint,
                request.MessageId,
                registration.MessageType,
                registration.ExecutorType,
                message,
                cancellationToken
            );

            await _receivePipeline.SendAsync(receiveContext).ConfigureAwait(false);
            RecordRetries(receiveContext, tags);

            if (!receiveContext.TryGetResponse(out var response))
            {
                // A success envelope would carry no body, and the caller would blame the wire for
                // a malformed reply. The fault names no filter, like every framework fault.
                activity?.SetStatus(ActivityStatusCode.Error, HandlerNotRunFaultMessage);
                _logger.LogWarning(
                    "A receive filter completed request '{MessageType}' on endpoint '{Endpoint}' without running its handler.",
                    registration.MessageType,
                    endpoint.Value
                );
                return EncodeFault(
                    request,
                    tags,
                    new RemoteFault(HandlerNotRunFaultType, HandlerNotRunFaultMessage)
                );
            }

            var envelope = new MessageEnvelope
            {
                MessageId = Guid.NewGuid(),
                CorrelationId = request.MessageId,
                ConversationId = request.ConversationId ?? request.MessageId,
                InitiatorId = request.CorrelationId ?? request.MessageId,
                Kind = MessageKind.Response,
                MessageType = request.ResponseType,
                ResponseType = request.ResponseType,
                SentAt = _clock.GetUtcNow(),
                Body = _serializer.Serialize(response, registration.ResponseType),
            };

            var encoded = WireEnvelopeCodec.Encode(envelope);
            if (encoded.Length > _maxFrameBytes)
                throw new InvalidOperationException(
                    "The response exceeds HostLoomOptions.MaxFrameBytes."
                );
            return encoded;
        }
        catch (ReceiveSuspendedException refusal)
            when (receiveContext is { ExecutionStarted: false }
                && ReferenceEquals(receiveContext.AdmissionRefusal, refusal)
            )
        {
            // A preceding filter waited while another request tripped the switch.
            // The transport still owns this delivery and must retain it for retry.
            throw;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            activity?.SetStatus(ActivityStatusCode.Error);
            // The full exception stays here, in the log, whatever the caller is allowed to see.
            _logger.LogError(
                exception,
                "Request '{MessageType}' on endpoint '{Endpoint}' faulted.",
                registration.MessageType,
                endpoint.Value
            );
            return EncodeFault(request, tags, DescribeFault(exception, _includeFaultDetails));
        }
        finally
        {
            HostLoomDiagnostics.ActiveRequests.Add(-1, tags);
            HostLoomDiagnostics.RequestDuration.Record(
                Stopwatch.GetElapsedTime(start).TotalSeconds,
                tags
            );
        }
    }

    /// <summary>
    /// Runs the stream handler for <paramref name="request"/> on <paramref name="endpoint"/>
    /// inside one dependency-injection scope that lives until the caller finishes reading.
    /// </summary>
    /// <remarks>
    /// The scope is per enumeration, not per item, so a handler can take scoped services and
    /// use them for every item. The receive pipeline does not wrap the enumeration: a filter
    /// completes one delivery, and a stream completes when the caller stops.
    /// </remarks>
    public IAsyncEnumerable<object?> DispatchStream(
        RequestAddress endpoint,
        object request,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(request);
        var messageType = MessageTypeName.For(request.GetType());
        if (!_configuration.TryGetStreamHandler(endpoint, messageType, out var registration))
        {
            throw new InvalidOperationException(
                $"No stream handler is registered for '{messageType}' on endpoint '{endpoint}'."
            );
        }

        return Enumerate(endpoint, registration, request, messageType, cancellationToken);
    }

    private async IAsyncEnumerable<object?> Enumerate(
        RequestAddress endpoint,
        StreamHandlerRegistration registration,
        object request,
        string messageType,
        [EnumeratorCancellation] CancellationToken cancellationToken
    )
    {
        using var activity = HostLoomDiagnostics.ActivitySource.StartActivity(
            "hostloom handle stream"
        );
        activity?.SetTag("messaging.operation.type", "process");
        activity?.SetTag("messaging.destination.name", endpoint.Value);
        activity?.SetTag("messaging.message.type", messageType);

        var scope = _scopeFactory.CreateAsyncScope();
        try
        {
            var executor = (IStreamExecutor)
                scope.ServiceProvider.GetRequiredService(registration.ExecutorType);
            var enumerator = executor
                .ExecuteAsync(request, cancellationToken)
                .GetAsyncEnumerator(cancellationToken);
            try
            {
                while (true)
                {
                    bool more;
                    try
                    {
                        more = await enumerator.MoveNextAsync().ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        throw;
                    }
                    catch (Exception exception)
                    {
                        activity?.SetStatus(ActivityStatusCode.Error);
                        _logger.LogError(
                            exception,
                            "Stream '{MessageType}' on endpoint '{Endpoint}' faulted.",
                            messageType,
                            endpoint.Value
                        );
                        throw;
                    }

                    if (!more)
                    {
                        yield break;
                    }

                    yield return enumerator.Current;
                }
            }
            finally
            {
                await enumerator.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            await scope.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// What a remote caller learns about a handler failure. A <see cref="RemoteFaultException"/>
    /// was thrown for the caller, so it travels as-is; anything else is reduced to the fixed
    /// <see cref="HandlerFaultType"/> unless the deployment opted into full details.
    /// </summary>
    internal static RemoteFault DescribeFault(Exception exception, bool includeDetails)
    {
        if (includeDetails || exception is RemoteFaultException)
        {
            return new RemoteFault(
                exception.GetType().FullName ?? exception.GetType().Name,
                exception.Message
            );
        }

        return new RemoteFault(HandlerFaultType, HandlerFaultMessage);
    }

    // The payload is absent unless a retry filter ran, so its number is the count of extra attempts.
    private static void RecordRetries(ReceiveContext context, in TagList tags)
    {
        if (context.TryGetPayload<RetryAttempt>(out var attempt) && attempt is not null)
        {
            HostLoomDiagnostics.Retries.Add(attempt.Number, tags);
        }
    }

    private byte[] EncodeFault(MessageEnvelope request, in TagList tags, RemoteFault fault)
    {
        HostLoomDiagnostics.Faults.Add(1, tags);
        var responseType =
            request.ResponseType.Length <= 256 && !request.ResponseType.Any(char.IsControl)
                ? request.ResponseType
                : "Fault";
        var envelope = new MessageEnvelope
        {
            MessageId = Guid.NewGuid(),
            CorrelationId = request.MessageId,
            ConversationId = request.ConversationId ?? request.MessageId,
            InitiatorId = request.CorrelationId ?? request.MessageId,
            Kind = MessageKind.Fault,
            MessageType = responseType,
            ResponseType = responseType,
            SentAt = _clock.GetUtcNow(),
            Body = [],
            Fault = fault,
        };
        var encoded = WireEnvelopeCodec.Encode(envelope);
        if (encoded.Length <= _maxFrameBytes)
            return encoded;
        envelope = envelope with
        {
            Fault = new RemoteFault(
                HandlerFaultType,
                "The response exceeded the maximum frame size."
            ),
        };
        encoded = WireEnvelopeCodec.Encode(envelope);
        if (encoded.Length > _maxFrameBytes)
            throw new MalformedEnvelopeException(
                "The fault response exceeds HostLoomOptions.MaxFrameBytes."
            );
        return encoded;
    }
}
