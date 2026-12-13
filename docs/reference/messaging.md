# Messaging runtime

The `HostLoom` package: contracts, registration, options, exceptions, and
the serialization boundary. Namespace: `HostLoom`.

```text
dotnet add package HostLoom
```

A transport package is also required — see the
[transports reference](transports.md).

## Contracts

| Contract | Member |
| --- | --- |
| `IRequest<out TResponse>` | marker; one expected response type |
| `IRequestHandler<in TRequest, TResponse>` | `ValueTask<TResponse> HandleAsync(TRequest request, CancellationToken cancellationToken)` |
| `IRequestBehavior<in TRequest, TResponse>` | `ValueTask<TResponse> HandleAsync(TRequest request, RequestHandlerDelegate<TResponse> next, CancellationToken cancellationToken)` |
| `IRequestClient<in TRequest, TResponse>` | `ValueTask<TResponse> GetResponseAsync(RequestAddress destination, TRequest request, TimeSpan? timeout = null, CancellationToken cancellationToken = default)` |
| `IStreamRequest<out TItem>` | marker; a sequence of items, delivered in process |
| `IStreamRequestHandler<in TRequest, TItem>` | `IAsyncEnumerable<TItem> HandleAsync(TRequest request, CancellationToken cancellationToken)` |
| `IStreamRequestClient<in TRequest, TItem>` | `IAsyncEnumerable<TItem> StreamAsync(RequestAddress destination, TRequest request, TimeSpan? timeout = null, CancellationToken cancellationToken = default)` |
| `IEvent` | marker |
| `IEventHandler<in TEvent>` | `ValueTask HandleAsync(TEvent @event, CancellationToken cancellationToken)` |
| `IPublishEndpoint` | `ValueTask PublishAsync<TEvent>(RequestAddress topic, TEvent @event, CancellationToken cancellationToken = default) where TEvent : class, IEvent` |

`RequestHandlerDelegate<TResponse>` is
`delegate ValueTask<TResponse> (CancellationToken cancellationToken)`.

`RequestAddress` is a `readonly record struct` over a `string Value`, with
an implicit conversion from `string` and `RequestAddress.FromString`.

## Registration

`AddHostLoom(this IServiceCollection, Action<HostLoomOptions>? configure = null)`
returns a `HostLoomBuilder`:

| Method | Effect and lifetimes |
| --- | --- |
| `AddMessageName<T>(string name, params string[] aliases)` | Names a request, response or event for sending and receiving. See [logical type names and rolling upgrades](wire-envelope.md#logical-type-names) |
| `AddHandler<TRequest, TResponse, THandler>(RequestAddress endpoint)` | handler **scoped**; makes `IRequestClient<TRequest, TResponse>` resolvable (**transient**) |
| `AddStreamHandler<TRequest, TItem, THandler>(RequestAddress endpoint)` | stream handler **scoped**, one scope per enumeration; makes `IStreamRequestClient<TRequest, TItem>` resolvable (**transient**) |
| `AddStreamClient<TRequest, TItem>()` | stream client **transient**; for an application that does not host the handler |
| `AddSubscriber<TEvent, THandler>(RequestAddress topic, string subscription = "default")` | handler **scoped** |
| `AddBehavior<TRequest, TResponse, TBehavior>()` | behavior **scoped**; additive — multiple behaviors run for one request |
| `AddRequestClient<TRequest, TResponse>()` | client **transient**; for applications with no local handler |
| `ConfigureReceivePipeline(Action<PipeBuilder<ReceiveContext>> configure)` | appends receive filters; callable repeatedly. `UseKillSwitch` pauses one destination when its failure ratio trips |
| `AddHealthChecks(string livenessName = "hostloom-live", string readinessName = "hostloom-ready")` | two checks tagged `live` / `ready` |
| `UseTransport<TBroker>()` | broker **singleton**; throws `InvalidOperationException` if a transport is already registered |
| `Services` | the underlying `IServiceCollection` |

`IMessageFlow` is scoped. Inside a delivery it exposes that delivery's
`ConversationId`, `InitiatorId`, and `MessageId`. Reading it outside a delivery
throws. A publish or request made on the delivery's context copies the
conversation. One made with no delivery starts a new conversation and sets no
initiator. A publish that hops to another thread without that context starts a
new flow.

Handlers, subscribers, and behaviors are scoped on purpose: every delivery
attempt runs in its own dependency-injection scope. Registering them as
singletons defeats that isolation — the `HLM0003`
[analyzer rule](analyzer-rules.md) reports it. Host startup also validates the
final effective registration for every request, stream, and event handler,
including registrations added after the builder call, and refuses singleton
handlers before opening any transport listener or subscription.

## Options

`HostLoomOptions`:

| Option | Default | Meaning |
| --- | --- | --- |
| `UseLegacyGenericMessageNames` | `false` | Send versioned generic names during [rolling upgrades](wire-envelope.md#rolling-upgrades) |
| `RequireProductionSecurity` | `false` | Reject internal fault details and enforce [broker security](transports.md#production-configuration) and [gateway authorization](websocket-gateway.md#registration) |
| `RequestTimeout` | 30 seconds | How long a client waits for a reply before failing; overridable per call via `GetResponseAsync`'s `timeout` parameter. The same duration is written on the request as `ExpiresAt`. For a stream it bounds only the wait for a listener to accept, not the gaps between items |
| `MaxFrameBytes` | 1,048,576 (1 MiB) | Positive, inclusive limit on encoded request, event, response and fault frames, checked before envelope decoding and before built-in request, event, and outbox sends perform broker or store I/O. Also used by the built-in transports, including raw frame handlers and correlated replies. Typed in-process streams have no frame |
| `IncludeFaultDetails` | `false` | Forward every handler exception's type name and message in the fault envelope. Off, a caller sees `HandlerFault` / "The request handler failed." for everything except a `RemoteFaultException`; the full exception is logged on the handling side either way |

The limit counts the whole encoded frame, including JSON metadata and Base64 expansion. To accept
larger frames, configure `MaxFrameBytes` on each receiver and requesting client. Manually constructed
brokers accept an optional `messagingOptions: Options.Create(new HostLoomOptions { MaxFrameBytes = ... })`
argument; their existing constructors use the default. Custom broker implementations still receive
the kernel's checks before requests, events and replies are decoded. Broker SDK/network receive
buffers are allocated before HostLoom sees the bytes; configure broker and SDK receive limits too
when bounding those allocations. See [oversized-frame handling](transports.md#oversized-frames).

## Exceptions

| Type | Raised when | Members |
| --- | --- | --- |
| `RemoteRequestException` | the remote handler failed, or the endpoint answered without running it; carries the fault from the wire | `string ErrorType` — `HandlerFault`, `HandlerNotFound`, `ResponseTypeMismatch`, `HandlerNotRun` (a receive filter such as `UseTerminal` or a `UseWhen` branch completed the request without running its handler, so there is no response), or the remote exception's type name when details were forwarded |
| `RemoteFaultException` (thrown by handlers, not raised by HostLoom) | a handler wants the caller to read its message; its type and message cross the wire verbatim, unlike any other exception | standard constructors; subclass it for typed faults |
| `RequestTimeoutException` (`: TimeoutException`) | no reply within the timeout | `RequestAddress Address`, `TimeSpan Timeout` |
| `MessagingTransportException` | the transport could not carry a request or event: the broker refused or lost the connection, rejected the publication, or its client library failed; whether the broker accepted the message is unknown, so a retry can deliver twice | `RequestAddress Address`; the client library's exception as `InnerException` |
| `MalformedEnvelopeException` | an envelope cannot be decoded, has no message id, has an unusable correlation, conversation, or initiator id, or lacks a name or fault field its kind requires ([validation](wire-envelope.md#identifier-and-name-validation)) | message only |
| `RequestExpiredException` | a request's `ExpiresAt` has passed. The handler does not run and no fault is sent. Kafka commits past the record, RabbitMQ rejects it without requeue, and an in-memory caller waits out its own timeout | `RequestAddress Destination`, `DateTimeOffset ExpiresAt` |
| `ReceiveSuspendedException` | the destination's kill switch has paused consumption. The handler did not start. A transport keeps the delivery and pauses that listener until `ResumeAt`. The in-memory transport waits out a paused request inside the caller's timeout, and fails a paused event publish so an outbox row stays pending | `RequestAddress Destination`, `string? Subscription`, `DateTimeOffset ResumeAt` |
| `NotSupportedException` | publishing through a transport without `IEventBroker`, or streaming through a transport without `IStreamRequestBroker`; a registered stream endpoint also fails host startup | — |

## Serialization boundary

`IMessageSerializer` serializes message bodies (the envelope itself is
encoded separately — see the [wire envelope](wire-envelope.md)):

```csharp
byte[] Serialize(object? value, Type type);
object? Deserialize(ReadOnlySpan<byte> payload, Type type);
// plus generic default-interface overloads
```

The default is `SystemTextJsonMessageSerializer`, registered with
`TryAddSingleton` — register your own `IMessageSerializer` before
`AddHostLoom` to replace it.

## Streams

`IStreamRequest<TItem>` is a request whose handler yields items instead of returning one
response. `AddStreamHandler` registers the handler on an endpoint. `StreamAsync` reads them.
The in-memory transport is the only one that delivers a stream. RabbitMQ and Kafka do not:
registering a stream endpoint fails host startup, and calling `StreamAsync` throws
`NotSupportedException` before it waits.

A stream does not use a wire envelope. The handler receives the caller's request instance and
the caller receives the instances the handler yields. Request behaviors and the receive
pipeline do not wrap it, because those complete one delivery and a stream completes when the
caller finishes reading. The handler is still resolved from a dependency-injection scope, and
that scope stays alive until the enumeration ends, then disposes.

The timeout covers the wait for a listener, including an address with none
(`RequestTimeoutException` on the transport's clock). It does not limit the time between
items. Cancelling the token passed to `StreamAsync`, or the token on the enumerating loop,
cancels the handler. An exception thrown by the handler reaches the caller unchanged.
Stopping the listener or disposing the transport ends an open stream with
`ObjectDisposedException`.

A message type is registered once. The same contract cannot be both an `IRequest<TResponse>`
handler and a stream handler.

```csharp
public sealed record ListCatalog(string Region) : IStreamRequest<string>;

builder.Services
    .AddHostLoom()
    .UseInMemory()
    .AddStreamHandler<ListCatalog, string, ListCatalogHandler>("catalog");

var client = host.Services.GetRequiredService<IStreamRequestClient<ListCatalog, string>>();
await foreach (
    var category in client.StreamAsync(
        "catalog",
        new ListCatalog("eu"),
        cancellationToken: stoppingToken
    )
)
{
    // the handler's items, in yield order
}
```

The runnable
[messaging example](https://github.com/kidoz/hostloom/tree/main/examples/HostLoom.Examples.Messaging)
includes a complete stream handler with `[EnumeratorCancellation]` and checks the yielded sequence.

## Receive context

Filters registered with `ConfigureReceivePipeline` observe:

| Type | Properties |
| --- | --- |
| `ReceiveContext` (abstract, `: PipeContext`) | `Destination`, `MessageId`, `MessageType`, `Message` |
| `RequestReceiveContext` | — |
| `EventReceiveContext` | adds `string Subscription` |

If a request waits in a filter and the kill switch trips before the request
reaches the handler pipeline, the switch can still refuse it. The transport
retains the request for retry. Once execution begins, a suspension from a
nested operation follows the normal request fault path.

After an event has decoded successfully, a `MalformedEnvelopeException` or
`RequestExpiredException` from its receive pipeline signals a processing
failure. The dispatcher wraps it in an `InvalidOperationException` and
preserves the cause in `InnerException`. Kafka rewinds the event for redelivery.
A malformed inbound envelope still follows the transport's malformed-record policy.

## Outbox

`UseOutbox<TStore>()` routes every `IPublishEndpoint.PublishAsync` through an
`IOutboxStore` instead of the transport, and starts a relay with the host that
publishes what the store holds. The endpoint encodes the same envelope a direct
publish would send, appends it from the caller's dependency-injection scope, and
wakes the relay. Publishing completes when the append does.

| `IOutboxStore` member | Contract |
| --- | --- |
| `AppendAsync(message, ct)` | store as pending, inside the caller's unit of work when the store has one |
| `ClaimAsync(batchSize, lease, ct)` | the oldest pending messages not under an unexpired lease, leased and in enqueue order; atomic against concurrent relays |
| `MarkPublishedAsync(claim, ct)` | never claimed again |
| `MarkFailedAsync(claim, error, nextAttemptAt, ct)` | record the error (the exception's type name, never its message), increment `Attempts`, release the lease, and hold the message back until `nextAttemptAt` |
| `MarkDeadLetteredAsync(claim, error, ct)` | move the message to a dead-letter state that no claim returns; keep it for an operator to requeue |

`OutboxMessage` carries `MessageId`, `Topic`, `MessageType`, the encoded
`Frame`, `EnqueuedAt`, `Attempts`, and `NextAttemptAt` (`null` when due at
once). `ClaimAsync` must skip a message whose `NextAttemptAt` has not passed.
Each claim returns an `OutboxClaim(Message, Token)`. To migrate a custom store,
add a nullable claim-token column. Assign a fresh GUID atomically with every lease
and compare both message ID and token in each mark update. Clear the token when
releasing a failed claim. Throw if the update matched no current claim. Existing
pending rows acquire a token on their next claim. Stop all ID-only relays before
enabling the new writers, since older binaries can still update by message ID alone.

Register the store scoped (the default)
when it writes through the same unit of work as the handlers, which is what
makes the outbox transactional; the relay resolves it from a scope of its own
per call. `UseInMemoryOutbox()` supplies a per-process store that joins no
transaction, for tests and single-process deployments. Its `Published` and `DeadLettered` lists
keep only the most recent `PublishedCapacity` and `DeadLetteredCapacity` messages respectively
(1,000 each by default; zero keeps none), so a long-running process holds neither every frame it
relayed nor every dead letter. To change either capacity, register a configured
`InMemoryOutboxStore` as a singleton before calling `UseInMemoryOutbox()`. An application has one outbox: a second
`UseOutbox` or `UseInMemoryOutbox` call throws `InvalidOperationException`
rather than ignoring its store, so put every option in one configure delegate.

The relay (`OutboxRelay`, also constructible with `new` for a manual relay)
drains when woken and every `Outbox:PollInterval` regardless, so a message
committed after the wake or appended by another process is still relayed.
Within a drain it claims `Outbox:BatchSize` messages under an
`Outbox:ClaimLease`, publishes each frame unchanged through the transport's
`IEventBroker`, and marks it. A publish that fails leaves the message pending
with the failure's type name and a `NextAttemptAt` computed from
`Outbox:RetryDelay` grown by `Outbox:RetryBackoffFactor` per attempt and
clamped to `Outbox:MaxRetryDelay` (the same arithmetic as
`RetryPolicy.Exponential`), and the drain stops there. The rest of the claimed
batch is neither tried nor charged an attempt. The relay holds it, up to
`Outbox:BatchSize` messages, under the claim it was taken with, and publishes
it, oldest first, as soon as a later publish succeeds, provided less than half
of `Outbox:ClaimLease` has run since the claim. This age check also applies before each publish in a fresh batch. The other half is left for that
publish and its mark to finish before another relay may claim the message. A
held message past that point, and everything a relay holds when it stops, goes
back to the store when its lease expires.

After a drain that ends on a failed publish, the hosted relay pauses before it
drains again and ignores wakes and the poll interval meanwhile. The pause uses
the same arithmetic per consecutive failed drain, so it starts at
`Outbox:RetryDelay` and grows to `Outbox:MaxRetryDelay`; a zero
`Outbox:RetryDelay` turns it off, leaving the relay to drain again when woken or
polled. `DrainAsync` on a manual relay drains at once. The first drain after a
failure claims a single message as a probe. The message that failed is due
again just as the pause ends, so when the probe claim returns it and another
message is due, the relay claims that one too and tries it first; if that
publish fails as well, the relay holds the message that failed before, untried,
with the rest. When nothing new is due, the probe is the oldest message the
relay holds. The first publish that succeeds ends the backoff, the held messages
go out, and the drain continues in full batches.

An outage therefore costs one attempt per failed drain, spread over the oldest
waiting messages, instead of one attempt per pending message per drain, and
the transport's recovery is noticed within `Outbox:MaxRetryDelay`. The backlog
goes out as soon as it is; only messages the relay has held for more than half
a lease wait for that lease to expire, at most half a lease longer. A long
enough outage can still dead-letter the oldest messages, since every failed
drain adds an attempt to one of them. A message that keeps failing while others
publish drops out of claims until its `NextAttemptAt`, so the messages behind it
keep flowing while it is retried and, in the end, dead-lettered. The relay logs
`OutboxPublishFailed` (3301) for each failed drain, and `OutboxRelayBackingOff`
(3306) and `OutboxRelayRecovered` (3307) once each when a backoff begins and
ends.

A message that fails `Outbox:MaxAttempts` times is dead-lettered: logged at
error, counted, and never claimed again until an operator requeues it in the
store (`InMemoryOutboxStore.Requeue` does this for the in-memory store). A
publish that succeeds but that the store fails to mark
is not a failed attempt, because the transport has the frame: the relay logs a warning
(`OutboxMarkPublishedFailed`, 3305), counts nothing, and leaves the message
under its claim lease. Delivery is at-least-once: that message, like one whose
relay died between publishing and marking, is published again by the next claim
after the lease.

| Key | Default |
| --- | --- |
| `Outbox:PollInterval` | 5 seconds |
| `Outbox:BatchSize` | 100 |
| `Outbox:ClaimLease` | 1 minute |
| `Outbox:MaxAttempts` | 10 |
| `Outbox:RetryDelay` | 5 seconds |
| `Outbox:MaxRetryDelay` | 5 minutes |
| `Outbox:RetryBackoffFactor` | 2 |

A transport without publish/subscribe fails the host at startup, as it does for
a subscription. Metrics: `hostloom.outbox.published`, `hostloom.outbox.failed`,
`hostloom.outbox.dead_lettered`, and `hostloom.outbox.lag`; log events in
`OutboxEvents` (3300 to 3307).

## Inbox

`UseInbox<TStore>(window)`, `UseInbox(provider => store, window)`, and
`UseInMemoryInbox(window)` append the `InboxFilter` to the receive pipeline at
that point in registration order. Before an event's handlers run, the filter
records `{topic.Length}:{topic}:{subscription.Length}:{subscription}:{messageId}`
(`InboxFilter.KeyFor`) with the `IInboxStore` for the window; a key already
present marks the delivery with an `InboxDuplicate` payload and skips the
handlers. The names are length-prefixed because either may contain `:`, and a
bare join would let two subscriptions share a key. The message id is the
sender's; the codec rejects an empty one before the filter sees it. Requests pass through untouched, because a
request that is not answered leaves its caller waiting for a timeout. An
application has one inbox: a second call to any of the three methods throws
`InvalidOperationException`, because a second filter over the same store would
take every delivery the first recorded for a duplicate and run no handler.

| `IInboxStore` member | Contract |
| --- | --- |
| `TryRecordAsync(key, claimToken, window, ct)` | atomically store the token with the window expiry when the key is absent or expired, returning true on insertion |
| `ReleaseAsync(key, claimToken, ct)` | atomically delete only a matching token. A missing key or different token completes successfully |

The filter generates a fresh GUID per delivery. To migrate a releasing store, save this
GUID as the record value and compare it in the delete operation. A separate read followed
by an unconditional delete can remove a replacement delivery's claim. Drain older consumers
before enabling token-aware release. Existing records without tokens suppress duplicates
until their original expiry.

`InMemoryInboxStore` implements both operations. The two-delegate
`InboxStore.FromClaim` overload accepts the same token-aware operations. The
single-delegate overload supports a record-only backend. A record-only store keeps
failed deliveries until expiry, so redelivery in that window skips the handlers.
For durable processing guarantees, coordinate an application-owned inbox with the
handler's transaction.

A store that throws from `TryRecordAsync` lets the handlers run with an
`InboxSkipped` payload on the context and a warning in the log: processing
twice is recoverable, dropping a delivery on an outage is not.

When the handlers throw or are cancelled after the key was recorded, the filter
calls `ReleaseAsync` and then rethrows the original exception unchanged, so the
transport can redeliver the event. A successful release lets the handlers run again.
A failed distributed release can leave the claim until expiry and suppress a redelivery;
this claim-before-handler composition does not guarantee at-least-once handler execution
across release failure, process crash, or concurrent delivery. The release runs with its own five-second token rather than the
delivery's, which may be the cancellation being handled; a release that fails is
logged as a warning (`InboxReleaseFailed`, 3312) and never replaces the
handlers' exception. The key covers the subscription, so a redelivery after one
handler failed also runs the handlers that had completed. An in-process retry
works on either side of the filter. Registered after `UseInbox`, `UseRetry`
retries inside one recorded run and does not depend on the release; registered
before it, every attempt passes through the filter and runs because the
previous attempt released the key.

What the inbox cannot cover is a process that stops between recording the key
and completing the handlers, such as a crash or a kill; a graceful shutdown
cancels the handlers and so releases. Nothing releases the key, so it stays
until the window ends, and the
transport's redelivery inside the window is acknowledged as a duplicate without
running the handlers. That event is lost. A release that fails, and a store
without `ReleaseAsync`, lose a failed run's redeliveries the same way. Size the
window with that in mind, and treat the inbox as absorbing duplicates of work
that completed, not as a record of work that started.

The filter reports itself in the receive-pipeline probe as `inbox` with its
window and store. Metric: `hostloom.inbox.duplicates`; log events in
`InboxEvents` (3310 to 3312).

### Processing leases and store outages

Pass an `InboxOptions` instance to `UseInbox` or `UseInMemoryInbox` to configure a
`ProcessingLease` independently of the deduplication `Window`. The store must implement
`ILeasedInboxStore`. It atomically claims an absent or expired key, defers redelivery while
another claim is live, and skips completed deliveries. Successful handlers extend retention
for the full window using their claim token. An uncertain completion defers redelivery.
Choose a lease longer than the longest handler run. A handler that outlives its lease can
overlap a replacement, so application side effects must tolerate repeated delivery.

Set `OnStoreUnavailable = InboxStoreUnavailableBehavior.Defer` to pause and retry on a
claim-store outage. The default runs handlers without deduplication. `RetryDelay` defaults
to one second. RabbitMQ requeues the event and Kafka rewinds the record. The in-memory
store retains claims for the life of its process. Upgrade all consumers of a subscription before
enabling processing leases. A legacy consumer can acknowledge a live claim as a duplicate.

## Cancellation and concurrency

- Every handler, behavior, and client method takes a `CancellationToken`;
  the API is `ValueTask`-based end to end. The `HLM0001`/`HLM0002`
  analyzers flag dropped tokens and sync-over-async.
- One dependency-injection scope per delivery attempt; the receive
  pipeline is composed once, so its stateful filters (breakers, rate
  limits) span deliveries.
- Handlers under the same subscription name share one delivery and one
  scope; distinct subscription names receive independent deliveries.
- Stopping the host stops every listener and subscription, cancelling the
  handlers still running, and waits no longer than the host's shutdown token
  (`HostOptions.ShutdownTimeout`). A handler that ignores its token can outlive
  that wait; the stop then finishes in the background and logs any failure.
  The in-memory transport waits up to five seconds for the handlers it
  cancelled when a listener or subscription stops or the transport is
  disposed, then logs a warning (`InMemoryHandlersAbandoned`, 1404) and
  returns.

## Example

```csharp
builder.Services
    .AddHostLoom(options => options.RequestTimeout = TimeSpan.FromSeconds(10))
    .UseInMemory()
    .AddHandler<GetGreeting, Greeting, GetGreetingHandler>("greetings")
    .AddBehavior<GetGreeting, Greeting, LoggingBehavior>();
```
