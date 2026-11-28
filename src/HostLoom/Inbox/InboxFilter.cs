using System.Diagnostics;
using HostLoom.Pipelines;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace HostLoom;

/// <summary>Left on the context when a redelivered event was recognised and its handlers were not run.</summary>
/// <param name="Key">The inbox key: topic, subscription, and message id.</param>
public sealed record InboxDuplicate(string Key);

/// <summary>
/// Left on the context when the store could not say whether the delivery was seen, so the
/// handlers ran anyway. Processing twice is recoverable; dropping a delivery on an outage is not.
/// </summary>
/// <param name="Key">The inbox key.</param>
/// <param name="Failure">What the store threw.</param>
public sealed record InboxSkipped(string Key, Exception Failure);

/// <summary>
/// The idempotent consumer: once an event's handlers have completed for a (topic, subscription,
/// message id), skips every redelivery of it inside a window. The key is recorded with the
/// <see cref="IInboxStore"/> before the handlers run, so a concurrent redelivery is skipped too.
/// Requests pass through untouched, because a request that is not answered leaves its caller
/// waiting for a timeout.
/// </summary>
/// <remarks>
/// <para>
/// A run that throws or is cancelled releases its key through
/// <see cref="IInboxStore.ReleaseAsync"/> before the original exception continues to the
/// transport, so the transport's redelivery runs the handlers again: delivery stays
/// at-least-once. The key covers the whole subscription, so a redelivery after one handler
/// failed also runs the handlers that had completed. An in-process retry works on either side
/// of this filter, but <c>UseRetry</c> registered after it retries inside one recorded run and
/// does not depend on the release succeeding.
/// </para>
/// <para>
/// With the window-only overload, what remains is a process that stops between recording the key and completing the
/// handlers, such as a crash or a kill. Nothing releases the key, so it stays until the window
/// ends, and a redelivery inside the window is acknowledged as a duplicate without running the
/// handlers: that event is lost. A release that fails, and a store that does not implement one,
/// lose a failed run's redeliveries the same way. The window also bounds how long a redelivery
/// is recognised and how much the store holds; a day covers a broker's redelivery horizon in
/// most deployments. A processing lease uses a separate in-progress state and defers a redelivery
/// until the claim completes or expires.
/// </para>
/// </remarks>
public sealed partial class InboxFilter : IFilter<ReceiveContext>
{
    // The delivery's token cannot bound the release: it may be the very cancellation being
    // handled. A few seconds covers a remote store's round trip under load, while keeping a slow
    // store from holding the transport's requeue or rewind, and on Kafka the partition, for long.
    private static readonly TimeSpan ReleaseTimeout = TimeSpan.FromSeconds(5);

    [LoggerMessage(
        3310,
        LogLevel.Debug,
        "Delivery {Key} was already handled inside the inbox window; its handlers were not run.",
        EventName = "InboxDuplicate"
    )]
    private static partial void LogDuplicate(ILogger logger, string key);

    private readonly IInboxStore _store;
    private readonly InboxOptions _options;
    private readonly ILeasedInboxStore? _leasedStore;
    private readonly TimeProvider _clock;
    private readonly ILogger<InboxFilter> _logger;

    /// <summary>Creates the filter over <paramref name="store"/> with <paramref name="window"/>.</summary>
    /// <exception cref="ArgumentOutOfRangeException">The window is not positive.</exception>
    public InboxFilter(IInboxStore store, TimeSpan window, ILogger<InboxFilter>? logger = null)
        : this(store, new InboxOptions { Window = window }, logger) { }

    /// <summary>Creates an inbox filter with explicit processing and outage behavior. A processing lease requires a store with atomic claim and completion support.</summary>
    public InboxFilter(
        IInboxStore store,
        InboxOptions options,
        ILogger<InboxFilter>? logger = null,
        TimeProvider? timeProvider = null
    )
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _store = store;
        _options = options;
        _clock = timeProvider ?? TimeProvider.System;
        if (options.ProcessingLease.HasValue)
            _leasedStore =
                store as ILeasedInboxStore
                ?? throw new ArgumentException(
                    "A processing lease requires an ILeasedInboxStore.",
                    nameof(store)
                );
        _logger = logger ?? NullLogger<InboxFilter>.Instance;
    }

    /// <summary>
    /// The inbox key for one delivery: <c>{topic.Length}:{topic}:{subscription.Length}:{subscription}:{messageId}</c>.
    /// </summary>
    /// <remarks>
    /// The topic and subscription are length-prefixed rather than joined with a bare separator,
    /// because both may contain <c>:</c>; without the prefix, <c>("a:b", "c")</c> and
    /// <c>("a", "b:c")</c> would share a key and one subscription's delivery would silence the
    /// other's. The message id is the sender's, so the framework rejects an empty one at decoding.
    /// </remarks>
    public static string KeyFor(EventReceiveContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        return KeyFor(context.Destination.Value, context.Subscription, context.MessageId);
    }

    /// <summary>Builds the key <see cref="KeyFor(EventReceiveContext)"/> builds, from its parts.</summary>
    public static string KeyFor(string topic, string subscription, Guid messageId)
    {
        ArgumentNullException.ThrowIfNull(topic);
        ArgumentNullException.ThrowIfNull(subscription);
        return $"{topic.Length}:{topic}:{subscription.Length}:{subscription}:{messageId:N}";
    }

    /// <inheritdoc />
    public async ValueTask SendAsync(ReceiveContext context, IPipe<ReceiveContext> next)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);
        if (context is not EventReceiveContext eventContext)
        {
            await next.SendAsync(context).ConfigureAwait(false);
            return;
        }

        var key = KeyFor(eventContext);
        var claimToken = Guid.NewGuid();
        InboxClaimStatus claim;
        try
        {
            if (_leasedStore is not null)
                claim = await _leasedStore
                    .ClaimAsync(
                        key,
                        claimToken,
                        _options.ProcessingLease!.Value,
                        context.CancellationToken
                    )
                    .ConfigureAwait(false);
            else
                claim = await _store
                    .TryRecordAsync(key, claimToken, _options.Window, context.CancellationToken)
                    .ConfigureAwait(false)
                    ? InboxClaimStatus.Acquired
                    : InboxClaimStatus.Completed;
        }
        catch (OperationCanceledException) when (context.CancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            if (_options.OnStoreUnavailable == InboxStoreUnavailableBehavior.Defer)
                throw Defer(eventContext, exception);
            var skipped = new InboxSkipped(key, exception);
            context.AddOrUpdatePayload(() => skipped, _ => skipped);
            _logger.LogWarning(
                InboxEvents.StoreUnavailable,
                exception,
                "The inbox store could not record delivery {Key}; the handlers run without deduplication.",
                key
            );
            await next.SendAsync(context).ConfigureAwait(false);
            return;
        }

        if (claim == InboxClaimStatus.Processing)
            throw Defer(eventContext);

        if (claim == InboxClaimStatus.Completed)
        {
            var duplicate = new InboxDuplicate(key);
            context.AddOrUpdatePayload(() => duplicate, _ => duplicate);
            HostLoomDiagnostics.InboxDuplicates.Add(
                1,
                new TagList
                {
                    { "messaging.destination.name", eventContext.Destination.Value },
                    { "messaging.consumer.group.name", eventContext.Subscription },
                }
            );
            LogDuplicate(_logger, key);
            return;
        }

        if (claim != InboxClaimStatus.Acquired)
            throw Defer(
                eventContext,
                new InvalidOperationException("The inbox store returned an unknown claim status.")
            );

        try
        {
            await next.SendAsync(context).ConfigureAwait(false);
        }
        catch
        {
            // Every failure, cancellation included: the key was recorded for a run that did not
            // complete, and keeping it would turn the transport's redelivery into a duplicate.
            await ReleaseAsync(key, claimToken).ConfigureAwait(false);
            throw;
        }

        if (_leasedStore is not null)
        {
            try
            {
                await _leasedStore
                    .CompleteAsync(key, claimToken, _options.Window, context.CancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException)
                when (context.CancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                // The completion may already be durable. Leave the claim intact for redelivery.
                throw Defer(eventContext, exception);
            }
        }
    }

    /// <inheritdoc />
    public void Probe(IProbeContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        var scope = context.CreateScope("inbox");
        scope.Set("window", _options.Window);
        if (_options.ProcessingLease is { } lease)
            scope.Set("processingLease", lease);
        scope.Set("store", _store.GetType().Name);
        scope.Set(
            "onUnavailable",
            _options.OnStoreUnavailable == InboxStoreUnavailableBehavior.Defer ? "defer" : "run"
        );
    }

    private ReceiveSuspendedException Defer(EventReceiveContext context, Exception? failure = null)
    {
        if (failure is not null)
            _logger.LogWarning(
                InboxEvents.StoreUnavailable,
                failure,
                "Inbox settlement is unavailable; delivery will be retried."
            );
        return new ReceiveSuspendedException(
            context.Destination,
            context.Subscription,
            _clock.GetUtcNow() + _options.RetryDelay
        );
    }

    /// <summary>
    /// Forgets <paramref name="key"/> after a run that did not complete, best-effort. A failure
    /// here is logged and swallowed, so the handlers' own exception is the one the transport sees.
    /// </summary>
    private async ValueTask ReleaseAsync(string key, Guid claimToken)
    {
        using var timeout = new CancellationTokenSource(ReleaseTimeout);
        try
        {
            await _store.ReleaseAsync(key, claimToken, timeout.Token).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            _logger.LogWarning(
                InboxEvents.ReleaseFailed,
                exception,
                "The inbox store could not release delivery {Key} after its handlers failed or were cancelled; a redelivery inside the window will be treated as a duplicate.",
                key
            );
        }
    }
}
