using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace HostLoom.Transport.RabbitMq;

/// <summary>
/// RabbitMQ transport: a durable queue per request address answered through each client's
/// server-named reply queue, and a fanout exchange per event topic with a queue per
/// subscription. Every publication waits for the broker's confirmation.
/// </summary>
/// <remarks>
/// <see cref="RequestAsync"/> and <see cref="PublishAsync"/> report a client-library or network
/// failure, such as a nacked publication, a closed connection, or an unreachable broker, as
/// <see cref="MessagingTransportException"/> with the library's exception inside. A request the
/// broker returns as unroutable waits for its timeout like one to an address without a
/// listener. <see cref="PublishAsync"/> throws <see cref="TimeoutException"/> when
/// <see cref="RabbitMqOptions.PublishTimeout"/> elapses before the confirmation. This transport
/// does not implement <see cref="IBrokerHealthProbe"/>.
/// </remarks>
public sealed partial class RabbitMqRequestBroker : IRequestBroker, IEventBroker
{
    private const string ContentType = "application/vnd.hostloom.envelope+json";

    /// <summary>What the broker rewrites a request's direct reply-to address to begin with.</summary>
    private const string DirectReplyToPrefix = "amq.rabbitmq.reply-to.";

    /// <summary>
    /// How long disposal waits for channels that are still closing before it disposes the
    /// connection, which closes whatever is left.
    /// </summary>
    internal static readonly TimeSpan ChannelCloseBound = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How long disposal waits for the connection to close once it has stopped waiting for
    /// channels. A broker that answers closes it within milliseconds. Against one that does not,
    /// the client library waits five seconds for the close-ok and then up to its 20-second
    /// continuation timeout to close channel zero, about 25 seconds, so disposal stops waiting
    /// after this bound, logs it, and lets the close finish in the background.
    /// </summary>
    internal static readonly TimeSpan ConnectionCloseBound = TimeSpan.FromSeconds(2);

    private readonly RabbitMqOptions _options;
    private readonly bool _requireProductionSecurity;
    private readonly int _maxFrameBytes;
    private readonly RabbitMqQueueNaming _queueNaming;
    private readonly Func<CancellationToken, ValueTask<IConnection>> _connectionFactory;
#pragma warning disable CA2213
    private readonly SemaphoreSlim _initializationGate = new(1, 1);
#pragma warning restore CA2213
    private readonly CancellationTokenSource _shutdown = new();
    private readonly CancellationToken _shutdownToken;
    private Task? _disposing;
    private readonly PublisherChannelPool _publishers;
    private readonly ChannelCloser _consumerChannels;
    private readonly Lock _disposalGate = new();
    private readonly ILogger<RabbitMqRequestBroker> _logger;
    private readonly TimeProvider _clock;
    private readonly KeyValuePair<string, object?> _clientTag;
    private readonly ConcurrentDictionary<
        Guid,
        TaskCompletionSource<ReadOnlyMemory<byte>>
    > _pending = new();
    private readonly ConcurrentDictionary<RequestAddress, bool> _declaredTopics = new();
    private IConnection? _connection;
    private IChannel? _clientChannel;
    private NotifyingConsumer? _replyConsumer;
    private string? _replyQueue;
    private bool _disposed;

    public RabbitMqRequestBroker(IOptions<RabbitMqOptions> options)
        : this(options, logger: null) { }

    public RabbitMqRequestBroker(
        IOptions<RabbitMqOptions> options,
        ILogger<RabbitMqRequestBroker>? logger
    )
        : this(options, connectionFactory: null, logger) { }

    /// <summary>Composes the transport with the messaging frame limit.</summary>
    public RabbitMqRequestBroker(
        IOptions<RabbitMqOptions> options,
        ILogger<RabbitMqRequestBroker>? logger = null,
        IOptions<HostLoomOptions>? messagingOptions = null
    )
        : this(options, connectionFactory: null, logger, messagingOptions: messagingOptions) { }

    /// <summary>
    /// Takes a connection factory so the request/reply correlation can be driven by fake
    /// <see cref="IConnection"/> and <see cref="IChannel"/> instances in tests, without a broker,
    /// and the clock that runs request and publication deadlines and the disposal bound.
    /// </summary>
    internal RabbitMqRequestBroker(
        IOptions<RabbitMqOptions> options,
        Func<CancellationToken, ValueTask<IConnection>>? connectionFactory,
        ILogger<RabbitMqRequestBroker>? logger = null,
        TimeProvider? timeProvider = null,
        IOptions<HostLoomOptions>? messagingOptions = null
    )
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options.Value;
        _requireProductionSecurity = messagingOptions?.Value.RequireProductionSecurity == true;
        if (_requireProductionSecurity)
            ValidateProductionSecurity(_options);
        _maxFrameBytes =
            messagingOptions?.Value.MaxFrameBytes ?? HostLoomOptions.DefaultMaxFrameBytes;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_maxFrameBytes);
        ArgumentOutOfRangeException.ThrowIfLessThan(_options.MaxConcurrentPublishes, 1);
        if (
            _options.PublishTimeout <= TimeSpan.Zero
            || _options.PublishTimeout.TotalMilliseconds > uint.MaxValue - 1
        )
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "PublishTimeout must be a finite positive timer duration."
            );
        ValidateDispatchConcurrency(
            _options.RequestDispatchConcurrency,
            nameof(RabbitMqOptions.RequestDispatchConcurrency)
        );
        ValidateDispatchConcurrency(
            _options.EventDispatchConcurrency,
            nameof(RabbitMqOptions.EventDispatchConcurrency)
        );
        _shutdownToken = _shutdown.Token;
        _logger = logger ?? NullLogger<RabbitMqRequestBroker>.Instance;
        if (
            !_options.Uri.IsLoopback
            && Uri.UnescapeDataString(_options.Uri.UserInfo.Split(':', 2)[0]) is "" or "guest"
        )
            _logger.LogWarning(
                new EventId(3322, "RabbitMqGuestCredentials"),
                "RabbitMQ uses the default guest account on a non-loopback broker."
            );
        _clock = timeProvider ?? TimeProvider.System;
        _publishers = new PublisherChannelPool(_options.MaxConcurrentPublishes, this, _logger);
        _consumerChannels = new ChannelCloser("consumer", _logger);
        if (!Enum.IsDefined(_options.QueueNaming))
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "RabbitMqOptions.QueueNaming must be a defined naming mode."
            );
        _queueNaming = _options.QueueNaming;
        _connectionFactory = connectionFactory ?? ConnectAsync;
        _clientTag = new(RabbitMqDiagnostics.ClientTag, _options.ClientProvidedName);
        RabbitMqDiagnostics.Register(this);
    }

    /// <summary>Requests published and still awaiting a reply; read by the pending-requests gauge.</summary>
    internal int PendingRequestCount => _pending.Count;

    /// <summary>Channels closing in the background; read by the closing-channels gauge.</summary>
    internal int ClosingChannelCount => _publishers.ClosingCount + _consumerChannels.ClosingCount;

    /// <summary>The configured client name every measurement of this broker is tagged with.</summary>
    internal string ClientName => _options.ClientProvidedName;

    private static void ValidateProductionSecurity(RabbitMqOptions options)
    {
        if (options.AllowNamedReplyQueues)
            throw new ArgumentException(
                "Production RabbitMQ requires server-named reply queues.",
                nameof(options)
            );
        if (options.Uri is not { IsAbsoluteUri: true, Scheme: "amqps", Host.Length: > 0 } uri)
            throw new ArgumentException(
                "Production RabbitMQ requires an amqps URI.",
                nameof(options)
            );

        var credentials = uri.UserInfo.Split(':', 2);
        var user = Uri.UnescapeDataString(credentials[0]);
        if (
            credentials.Length != 2
            || string.IsNullOrWhiteSpace(user)
            || user.Equals("guest", StringComparison.OrdinalIgnoreCase)
            || string.IsNullOrWhiteSpace(Uri.UnescapeDataString(credentials[1]))
        )
            throw new ArgumentException(
                "Production RabbitMQ requires explicit non-guest credentials.",
                nameof(options)
            );
    }

    /// <summary>
    /// A consumer channel dispatches at most this many deliveries at once, so a value above the
    /// prefetch window could never be reached and would only misstate the real bound.
    /// </summary>
    private void ValidateDispatchConcurrency(ushort concurrency, string name)
    {
        var limit = _options.PrefetchCount == 0 ? ushort.MaxValue : _options.PrefetchCount;
        if (concurrency < 1 || concurrency > limit)
            throw new ArgumentOutOfRangeException(
                nameof(concurrency),
                concurrency,
                $"RabbitMqOptions.{name} must be between 1 and PrefetchCount ({limit})."
            );
    }

    /// <summary>
    /// Consumer channels never publish with confirmations: a listener's reply is answered on the
    /// same channel, and the tracking mode would make every reply await a broker round trip.
    /// </summary>
    private static CreateChannelOptions ConsumerChannelOptions(ushort dispatchConcurrency) =>
        new(
            publisherConfirmationsEnabled: false,
            publisherConfirmationTrackingEnabled: false,
            consumerDispatchConcurrency: dispatchConcurrency
        );

    public ValueTask DisposeAsync()
    {
        lock (_disposalGate)
        {
            _disposed = true;
            return new ValueTask(_disposing ??= DisposeCoreAsync());
        }
    }

    /// <summary>
    /// Cancels every operation, joins the publications still holding a channel, closes the idle
    /// publisher channels and the reply channel, and waits up to <see cref="ChannelCloseBound"/>
    /// for them and for any other channel still closing, a discarded publisher channel or a
    /// stopped listener's or subscription's, before disposing the connection, which closes the
    /// rest, for up to <see cref="ConnectionCloseBound"/>.
    /// </summary>
    private async Task DisposeCoreAsync()
    {
        await _shutdown.CancelAsync().ConfigureAwait(false);
        foreach (var completion in _pending.Values)
            completion.TrySetException(new ObjectDisposedException(nameof(RabbitMqRequestBroker)));
        await _initializationGate.WaitAsync().ConfigureAwait(false);
        try
        {
            var closes = await _publishers.ShutdownAsync(_clientChannel).ConfigureAwait(false);
            using (var bound = new CancellationTokenSource(ChannelCloseBound, _clock))
            {
                var publishersClosed = await _publishers
                    .WaitForClosesAsync(bound.Token)
                    .ConfigureAwait(false);
                var consumersClosed = await _consumerChannels
                    .WaitForAllAsync(bound.Token)
                    .ConfigureAwait(false);
                if (!publishersClosed || !consumersClosed)
                {
                    _logger.LogWarning(
                        new EventId(1403, "RabbitMqChannelsStillClosing"),
                        "{Count} RabbitMQ channels were still closing after {Bound}; disposing the connection without waiting for them.",
                        ClosingChannelCount,
                        ChannelCloseBound
                    );
                }
            }

            List<Exception> failures = [];
            foreach (var close in closes)
            {
                if (close.IsCompleted && await close.ConfigureAwait(false) is { } failure)
                {
                    failures.Add(failure);
                }
            }

            if (
                _connection is not null
                && await CloseConnectionWithinBoundAsync(_connection).ConfigureAwait(false)
                    is { } connectionFailure
            )
            {
                failures.Add(connectionFailure);
            }
            if (failures.Count > 0)
                throw new AggregateException(failures);
        }
        finally
        {
            RabbitMqDiagnostics.Unregister(this);
            _initializationGate.Release();
            _shutdown.Dispose();
        }
    }

    /// <summary>
    /// Disposes the connection off the caller's path and waits for it up to
    /// <see cref="ConnectionCloseBound"/>. Returns the close's failure, or none when it
    /// succeeded or is still running, in which case a later failure is logged.
    /// </summary>
    private async Task<Exception?> CloseConnectionWithinBoundAsync(IConnection connection)
    {
        var closing = Task.Run(() => CloseConnectionAsync(connection));
        try
        {
            return await closing.WaitAsync(ConnectionCloseBound, _clock).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            _logger.LogWarning(
                new EventId(1407, "RabbitMqConnectionStillClosing"),
                "The RabbitMQ connection was still closing after {Bound}; disposal returns and the client library finishes closing it in the background.",
                ConnectionCloseBound
            );
            _ = ReportLateConnectionFailureAsync(closing);
            return null;
        }
    }

    /// <summary>Disposes the connection; completes with its failure, or with none, and never faults.</summary>
    private static async Task<Exception?> CloseConnectionAsync(IConnection connection)
    {
        try
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            return null;
        }
        catch (Exception exception)
        {
            return exception;
        }
    }

    /// <summary>Logs a connection close that failed after disposal stopped waiting for it.</summary>
    private async Task ReportLateConnectionFailureAsync(Task<Exception?> closing)
    {
        if (await closing.ConfigureAwait(false) is { } failure)
        {
            _logger.LogWarning(
                new EventId(1407, "RabbitMqConnectionStillClosing"),
                failure,
                "Closing the RabbitMQ connection in the background failed after disposal returned."
            );
        }
    }

    private async ValueTask<IConnection> EnsureConnectionAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_connection is { IsOpen: true })
        {
            return _connection;
        }

        await _initializationGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_connection is { IsOpen: true })
            {
                return _connection;
            }

            if (_connection is not null && IsRecovering(_connection))
            {
                // Automatic recovery owns this connection: it reopens this same object and
                // restores the channels, queues, and consumers created on it. Replacing it here
                // would cancel that and leave every listener and subscription silently dead while
                // publishing carried on against a fresh connection — the worst pairing, because
                // nothing reports it. Handing the closed connection back instead fails this
                // operation loudly and transiently, which a caller can retry.
                return _connection;
            }

            if (_connection is not null)
            {
                await _connection.DisposeAsync().ConfigureAwait(false);
            }

            _connection = await _connectionFactory(cancellationToken).ConfigureAwait(false);
            _connection.QueueNameChangedAfterRecoveryAsync += OnQueueNameChangedAfterRecoveryAsync;
            _connection.RecoverySucceededAsync += OnRecoverySucceededAsync;
            RabbitMqDiagnostics.Connections.Add(
                1,
                _clientTag,
                new(RabbitMqDiagnostics.EventTag, "opened")
            );
            return _connection;
        }
        finally
        {
            _initializationGate.Release();
        }
    }

    /// <summary>
    /// Follows the reply queue across a recovery that renames it.
    /// </summary>
    /// <remarks>
    /// The reply queue is server-named and exclusive, so topology recovery re-declares it under a
    /// new name. Keeping the connection through a drop is what makes this reachable: the recovered
    /// channel reports itself open, so nothing re-declares the reply path, and the cached name
    /// would keep addressing a queue that no longer exists — every request timing out afterwards,
    /// permanently, on a connection that looks healthy.
    /// </remarks>
    private Task OnQueueNameChangedAfterRecoveryAsync(
        object? sender,
        QueueNameChangedAfterRecoveryEventArgs eventArgs
    )
    {
        if (string.Equals(_replyQueue, eventArgs.NameBefore, StringComparison.Ordinal))
        {
            _replyQueue = eventArgs.NameAfter;
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Counts a recovery the client library completed on the connection it owns, which is the
    /// only evidence in this process that a drop happened and was survived.
    /// </summary>
    private Task OnRecoverySucceededAsync(object? sender, AsyncEventArgs eventArgs)
    {
        RabbitMqDiagnostics.Connections.Add(
            1,
            _clientTag,
            new(RabbitMqDiagnostics.EventTag, "recovered")
        );
        return Task.CompletedTask;
    }

    /// <summary>
    /// Reports whether the client library will restore this connection rather than the broker
    /// needing a new one. Only an application-initiated close is final; a peer or library shutdown
    /// is a dropped broker or network, which is exactly what recovery exists for.
    /// </summary>
    private static bool IsRecovering(IConnection connection) =>
        connection.CloseReason is not { Initiator: ShutdownInitiator.Application };

    /// <summary>
    /// Whether the reply path can carry a request: its channel is open and the broker has not
    /// cancelled its consumer, as it does when the reply queue is deleted.
    /// </summary>
    private bool ReplyPathReady =>
        _clientChannel is { IsOpen: true }
        && _replyQueue is not null
        && _replyConsumer is { CancelledByBroker: false };

    private async ValueTask EnsureClientAsync(CancellationToken cancellationToken)
    {
        if (ReplyPathReady)
        {
            return;
        }

        var connection = await EnsureConnectionAsync(cancellationToken).ConfigureAwait(false);
        await _initializationGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (ReplyPathReady)
            {
                return;
            }

            // Build the reply path locally and publish it to the fields only once the consumer
            // is actually running. Assigning earlier lets a failure here leave the client
            // looking initialized while no reply consumer exists, so every request times out.
            var channel = await connection
                .CreateChannelAsync(
                    new CreateChannelOptions(
                        publisherConfirmationsEnabled: true,
                        publisherConfirmationTrackingEnabled: true
                    ),
                    cancellationToken
                )
                .ConfigureAwait(false);
            NotifyingConsumer consumer;
            string replyQueue;
            try
            {
                var queue = await channel
                    .QueueDeclareAsync(
                        queue: string.Empty,
                        durable: false,
                        exclusive: true,
                        autoDelete: true,
                        arguments: null,
                        cancellationToken: cancellationToken
                    )
                    .ConfigureAwait(false);
                replyQueue = queue.QueueName;

                consumer = new NotifyingConsumer(
                    channel,
                    () => ReportConsumerCancelled(ReplyRole, _replyQueue ?? replyQueue)
                );
                consumer.ReceivedAsync += (_, delivery) =>
                {
                    if (
                        Guid.TryParseExact(delivery.BasicProperties.CorrelationId, "N", out var id)
                        && _pending.TryGetValue(id, out var completion)
                    )
                    {
                        try
                        {
                            ValidateFrameSize(delivery.Body.Length);
                            completion.TrySetResult(delivery.Body.ToArray());
                        }
                        catch (MalformedEnvelopeException exception)
                        {
                            // Reply deliveries are auto-acked; fail only the correlated caller.
                            completion.TrySetException(exception);
                        }
                    }

                    return Task.CompletedTask;
                };
                await channel
                    .BasicConsumeAsync(replyQueue, autoAck: true, consumer, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch
            {
                _ = _consumerChannels.Start(channel);
                throw;
            }

            // A channel replaced here was closed under the reply path or had its consumer
            // cancelled; closing it also drops that consumer from the client library's recovery,
            // which would otherwise restore it on the next reconnect.
            var replaced = _clientChannel;
            var restored = _replyConsumer is { CancelledByBroker: true };
            _clientChannel = channel;
            _replyConsumer = consumer;
            _replyQueue = replyQueue;
            if (replaced is not null)
            {
                _ = _consumerChannels.Start(replaced);
            }

            if (restored)
            {
                ReportConsumerRestored(ReplyRole, replyQueue, attempt: 1);
            }
        }
        finally
        {
            _initializationGate.Release();
        }
    }

    private static string Milliseconds(TimeSpan timeout)
    {
        var milliseconds = Math.Ceiling(timeout.TotalMilliseconds);
        if (milliseconds < 1)
        {
            milliseconds = 1;
        }

        if (milliseconds > int.MaxValue)
        {
            milliseconds = int.MaxValue;
        }

        return ((long)milliseconds).ToString(System.Globalization.CultureInfo.InvariantCulture);
    }

    private void ValidateFrameSize(int length)
    {
        if (length > _maxFrameBytes)
            throw new MalformedEnvelopeException(
                $"The broker frame exceeds HostLoomOptions.MaxFrameBytes ({_maxFrameBytes} bytes)."
            );
    }

    /// <summary>
    /// Declares the topic exchange once per broker instance, or again when
    /// <paramref name="force"/> is set. Declaration is idempotent, so a race between two
    /// publishers costs a redundant frame and nothing else.
    /// </summary>
    private async ValueTask DeclareTopicAsync(
        IChannel channel,
        RequestAddress topic,
        CancellationToken cancellationToken,
        bool force = false
    )
    {
        if (!force && _declaredTopics.ContainsKey(topic))
        {
            return;
        }

        await channel
            .ExchangeDeclareAsync(
                exchange: topic.Value,
                type: ExchangeType.Fanout,
                durable: _options.DurableTopics,
                autoDelete: false,
                arguments: null,
                cancellationToken: cancellationToken
            )
            .ConfigureAwait(false);
        _declaredTopics[topic] = true;
    }

    private async ValueTask<IConnection> ConnectAsync(CancellationToken cancellationToken) =>
        await CreateConnectionFactory()
            .CreateConnectionAsync(cancellationToken)
            .ConfigureAwait(false);

    internal ConnectionFactory CreateConnectionFactory()
    {
        if (_requireProductionSecurity)
            ValidateProductionSecurity(_options);
        var factory = new ConnectionFactory
        {
            Uri = _options.Uri,
            ClientProvidedName = _options.ClientProvidedName,
            AutomaticRecoveryEnabled = true,
            // Stated rather than left to the default, because the listeners depend on it: it is
            // what re-declares the queues and re-registers the consumers after a broker drop.
            TopologyRecoveryEnabled = true,
        };
        // The SDK's amqps URI setter permits a certificate name mismatch. Override it last.
        if (_requireProductionSecurity)
            factory.Ssl.AcceptablePolicyErrors = System.Net.Security.SslPolicyErrors.None;
        return factory;
    }
}
