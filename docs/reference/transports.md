# Transports

Entry points, options, and topology mapping for the three transport
adapters. One transport is registered per application; a second
registration fails.

| Package | Entry point | Options type |
| --- | --- | --- |
| `HostLoom.Transport.InMemory` | `UseInMemory()` | — |
| `HostLoom.Transport.RabbitMq` | `UseRabbitMq(Action<RabbitMqOptions>?)` | `RabbitMqOptions` |
| `HostLoom.Transport.Kafka` | `UseKafka(Action<KafkaOptions>?)` | `KafkaOptions` |

A custom transport registers with
`UseTransport<TBroker>() where TBroker : class, IRequestBroker`.

## Production configuration

Set `options.RequireProductionSecurity = builder.Environment.IsProduction()` in the
`AddHostLoom` callback to enforce these checks in a hosted production application.
The switch defaults to `false`. Keep `IncludeFaultDetails` off. Applications still control
the messages they deliberately expose through `RemoteFaultException`.

- RabbitMQ requires an `amqps` URI with a non-guest username and a password.
  Production mode verifies the certificate against the broker hostname. Use a matching DNS
  name in the URI. Keep `AllowNamedReplyQueues` off. Supply the URI through a secret provider.
- Kafka requires `SaslSsl` with an explicit PLAIN or SCRAM mechanism and credentials, or
  `Ssl` with a client certificate and key or a keystore. Keep certificate and hostname
  verification enabled. Every producer and consumer is checked after `ConfigureClient`
  runs, including the reply consumer when first created. Keep `AllowAnyReplyTopic` off.
  List each caller's permitted reply topic in `AllowedReplyTopics`. An empty set denies
  all reply destinations.
- In-memory delivery has no network connection. Custom transports enforce their own policy.

These checks validate local configuration. Configure broker permissions separately and verify
the actual TLS connections and reply permissions in your deployment.

## RabbitMqOptions

| Option | Default | Meaning |
| --- | --- | --- |
| `Uri` | `amqp://guest:guest@localhost:5672/` | Broker connection URI |
| `ClientProvidedName` | `hostloom-{machine}-{pid}` | Connection name shown in the management UI |
| `PublishTimeout` | 30 seconds | Event publication deadline, including channel acquisition and confirmation |
| `MaxConcurrentPublishes` | 16 | Maximum outstanding publications on exclusively owned channels; also the number of abandoned publisher channels that may still be closing before a publication that needs a new channel waits for one |
| `PrefetchCount` | `16` | Unacknowledged deliveries per consumer |
| `RequestDispatchConcurrency` | `16` | Deliveries a request listener handles at once on its channel, 1 to `PrefetchCount` (unbounded when `PrefetchCount` is 0) |
| `EventDispatchConcurrency` | `1` | Deliveries an event subscription handles at once on its channel, 1 to `PrefetchCount`; above 1 a subscription no longer sees events in queue order |
| `DurableRequestQueues` | `true` | Request queues survive a broker restart |
| `DurableTopics` | `true` | Topic exchanges/queues are durable and event messages are persistent |
| `QueueNaming` | `RabbitMqQueueNaming.Version2` | Role-qualified hashed request/subscription names; explicit `Legacy` supports migration |
| `AllowNamedReplyQueues` | `false` | Answer a request whose `ReplyTo` names a declared queue. Off, only server-named queues (`amq.gen-…`), which HostLoom's own client uses, and direct reply-to addresses are answered: a client that sets `amq.rabbitmq.reply-to` reaches the listener as `amq.rabbitmq.reply-to.<token>`. Anything else, the bare pseudo-queue name included, is rejected as malformed before the handler runs |
| `DeadLetterExchange` | `null` | When set, request and subscription queues are declared with `x-dead-letter-exchange`, so rejected deliveries are routed there. Declare the exchange yourself; changing it on an existing queue fails the declaration |

## KafkaOptions

| Option | Default | Meaning |
| --- | --- | --- |
| `BootstrapServers` | `localhost:9092` | Broker bootstrap list |
| `ConsumerGroup` | `hostloom` | Stable group prefix shared by instances of the same logical service |
| `ResponseTopic` | `hostloom.responses` | Topic on which this client receives replies; provision retention ≥ the maximum request timeout, one topic per calling service |
| `ClientId` | `{machine}-{pid}-{random}` | Client identifier reported to the broker. Replicas may share one; the reply consumer group is named by a random per-instance id, not by this value |
| `EnableIdempotence` | `true` | Idempotent producer |
| `AllowedReplyTopics` | empty | Reply topics a request may name in `hostloom-reply-to`. Empty denies every request; add each caller's response topic. A header outside the set is rejected as malformed before the handler runs |
| `AllowAnyReplyTopic` | `false` | Explicitly bypass the allowlist for trusted request producers. Topic syntax is still validated. Enabling this permits the producer to direct replies using the handler service's credentials |
| `MaxRequestAge` | 5 minutes | Set `null` for unbounded replay. Otherwise, a request record whose Kafka timestamp is older than this is rejected as malformed (committed, never handled) |
| `SecurityProtocol` | `null` | `Plaintext`, `Ssl`, `SaslPlaintext`, or `SaslSsl`; unset leaves the client library's plaintext default |
| `SaslMechanism` | `null` | SASL mechanism; requires a SASL `SecurityProtocol` |
| `SaslUsername`, `SaslPassword` | `null` | SASL credentials; require a SASL `SecurityProtocol`, else the transport refuses to start rather than connect unauthenticated. The password is never logged or included in an exception |
| `SslCaLocation` | `null` | CA bundle that signs the brokers' certificates |
| `ConfigureClient` | `null` | `Action<ClientConfig>` run on every producer and consumer configuration after the options above, for client certificates, OAuth bearer, and tuning |

Kafka consumer groups use `hostloom.{version}.{role}.{digest}`, with `{version}` fixed to `v1`,
and role-qualified hashes over length-prefixed UTF-8 components.
`KafkaConsumerGroupNames.Request` and `KafkaConsumerGroupNames.Subscription` return their
physical names. Earlier dotted identities have different committed offsets; see
[consumer group identities](../how-to/use-kafka.md#consumer-group-identities) before upgrading
an existing deployment.

## Oversized frames

The built-in transports use `HostLoomOptions.MaxFrameBytes` (1 MiB by default). The limit is
inclusive and checked before raw request/event handlers run and before correlated replies are
returned or copied into an owned RabbitMQ reply buffer. An oversized frame is a
`MalformedEnvelopeException`, with these outcomes:

| Ingress | Outcome |
| --- | --- |
| In-memory request or publication | The call fails before copying the frame or invoking handlers |
| Kafka request or event | The record is committed past as malformed, without invoking handlers or rewinding; the next record can proceed |
| RabbitMQ request or event | The delivery is rejected without requeue, reaching `DeadLetterExchange` when configured |
| Correlated reply on any built-in transport | The waiting caller fails with `MalformedEnvelopeException`; its pending entry is removed and the reply consumer remains usable |

The dispatcher also bounds generated responses and faults. An oversized response or detailed
fault becomes a bounded framework fault; if even that envelope cannot fit the configured
limit, dispatch throws `MalformedEnvelopeException` rather than emitting an oversized frame.

Uncorrelated replies are ignored. Broker/network buffers precede these checks; the framework limit
does not replace broker or SDK receive-buffer limits. Encoded-size limits do not apply to typed
in-process streams, which have no wire envelope.

## Topology mapping

| Concept | In-memory | RabbitMQ | Kafka |
| --- | --- | --- | --- |
| Request address | direct dispatch | durable request queue | request topic |
| Reply path | direct | exclusive reply queue per client | `ResponseTopic`, unique consumer group per client instance |
| Correlation | in envelope | AMQP `CorrelationId` + `ReplyTo` | Kafka headers |
| Event topic | in-process channel | fanout exchange | Kafka topic |
| Subscription | named handler on the topic | durable V2 queue for the topic/subscription pair | consumer group |
| Cross-subscription order | unspecified | unspecified | unspecified |
| Ordering within a subscription | delivery order | queue order while `EventDispatchConcurrency` is 1 | per partition only (records produced without a key) |

Rationale for the differences: [transport semantics](../explanation/transports.md).

## Capabilities

| Capability | Contract | In-memory | RabbitMQ | Kafka |
| --- | --- | --- | --- | --- |
| Request/response | `IRequestBroker` | yes | yes | yes |
| In-process stream | `IStreamRequestBroker` | yes | no | no |
| Publish/subscribe | `IEventBroker` | yes | yes | yes |
| Broker health probe | `IBrokerHealthProbe` | local state | not yet | local startup state |

A transport without `IEventBroker` rejects publishing (throws) and fails
subscription registration at startup. A transport without `IStreamRequestBroker`
rejects `StreamAsync` before it waits and fails host startup when a stream
endpoint is registered. A transport without
`IBrokerHealthProbe` is treated as reachable by the readiness check —
RabbitMQ therefore cannot currently report a broker outage through this contract. Kafka
reports reply-consumer initialization failure and pending assignment; its probe does not
perform a broker connectivity check.

## Errors

Every transport reports the same outcomes with the same exception types, so a caller of
`IRequestClient`, `IPublishEndpoint`, `IRequestBroker.RequestAsync`, or
`IEventBroker.PublishAsync` handles them once. A handler failure reaches a request caller as
`RemoteRequestException`, and a reply that fails validation as `MalformedEnvelopeException`;
those come from the runtime on either side, not from the transport.

| Outcome | Request | Publish |
| --- | --- | --- |
| No reply within the timeout, which covers setup, publication, and waiting; also an address with no listener or one the transport cannot route to | `RequestTimeoutException` | — |
| The caller's token was cancelled; only the wait ends, the message may still be delivered and handled | `OperationCanceledException` carrying that token | same |
| The transport was disposed before or during the call | `ObjectDisposedException` | same |
| Any other transport failure; whether the broker accepted the message is unknown | `MessagingTransportException` with the client library's exception as `InnerException` and the address or topic as `Address` | same |

A completed publication means the transport accepted the event, not that a subscriber handled
it. A listener's handler token is cancelled only by stopping the listener or by the transport,
never by a caller that stopped waiting. Starting a listener or subscription is not covered by
this table: it fails host startup with the client library's own exception.

### In-memory

| Situation | Caller sees |
| --- | --- |
| Request to an address with no listener | `RequestTimeoutException` once the whole timeout has passed on the registered `TimeProvider` |
| Stream to an address with no listener | `RequestTimeoutException` once that same timeout has passed. The timeout does not bound the gaps between items after a listener accepts |
| The stream listener stops, or the transport is disposed, while the caller is reading | `ObjectDisposedException`. The handler's token is cancelled |
| The stream handler throws | That exception, unchanged. Items are not encoded, so there is no fault envelope |
| The listener stops while its handler is running | `RequestTimeoutException` once the whole timeout has passed; the handler's token is cancelled and no reply comes |
| The listener's frame handler throws, which the HostLoom dispatcher does only for a malformed frame | That exception, unchanged: nothing sits between the two |
| The transport is disposed while a request waits, bound or not | `ObjectDisposedException` at once |
| A subscriber fails | Nothing: the failure is logged and the publication stays accepted |
| A listener or subscription stops, or the transport is disposed, while a handler runs | The handler's token is cancelled and the stop waits up to five seconds for it; a handler still running then is logged (`InMemoryHandlersAbandoned`, 1404) and left running |

### RabbitMQ

| Situation | Caller sees |
| --- | --- |
| No reply before the request timeout, which covers connecting, declaring the reply queue, waiting for a publisher channel, the confirmation, and the reply | `RequestTimeoutException` |
| The broker returns a request as unroutable (no queue for the address) | `RequestTimeoutException` at the deadline, as for an unbound address |
| `PublishTimeout` elapses before an event's confirmation | `TimeoutException` with the cancellation inside |
| The broker nacks a publication | `MessagingTransportException` around `PublishException` |
| The connection or channel is closed, including while automatic recovery is still restoring a dropped connection | `MessagingTransportException` around `AlreadyClosedException` or another `OperationInterruptedException` |
| The broker cannot be reached when connecting | `MessagingTransportException` around `BrokerUnreachableException` |
| Any other client-library, socket, or I/O failure | `MessagingTransportException` around it |

A publication that was not confirmed never returns its channel to the pool; the channel is
closed in the background, so each of these returns at its deadline or failure, not after the
close.

Stopping a listener or subscription asks the broker to stop delivering to it, cancels the
handlers in flight, and waits up to five seconds for them with the channel still open. A
handler that honours its cancellation has its delivery requeued; one that finishes all the same
is answered and acknowledged, not run again. A handler still running after five seconds is
logged (`RabbitMqHandlersAbandoned`, 1406) and left running, and the channel closes without
it: the broker redelivers its delivery, and the reply or acknowledgement the handler attempts
later is logged as unsettled (`RabbitMqDeliveryUnsettled`, 1405) rather than as a rejection.
The stop does not wait for the broker's reply to the close, which runs in the background.

Disposing the transport waits at most five seconds for channels still closing
(`RabbitMqChannelsStillClosing`, 1403, when it stops waiting) and then at most two seconds for
the connection to close (`RabbitMqConnectionStillClosing`, 1407). Against a broker that does
not answer, disposal returns after about seven seconds, and the client library finishes
closing the connection in the background, which takes it about 25 seconds.

### Kafka

| Situation | Caller sees |
| --- | --- |
| The reply consumer is not assigned a partition of `ResponseTopic` within the request timeout | `RequestTimeoutException` whose inner `TimeoutException` names the response topic; nothing is produced |
| The deadline passes while producing the request or waiting for its reply | `RequestTimeoutException` |
| The reply consumer fails to start, for example its high-watermark query times out | `MessagingTransportException` around the client library's `KafkaException`; nothing is produced, the health probe reports it, and the next request retries the start |
| The producer cannot deliver a request | `MessagingTransportException` around `ProduceException` |
| The producer cannot deliver an event | `MessagingTransportException` around `ProduceException`. Publication has no deadline of its own: a produce that cannot be delivered fails when the producer's `message.timeout.ms` (five minutes by default, set through `ConfigureClient`) runs out |
| The transport is disposed while an event publication waits for its delivery report | `ObjectDisposedException` at once. Disposal still flushes the producer for up to five seconds, so the event may yet be delivered |
| A listener or subscription stops while handling a record | Its token is cancelled. The loop stops waiting for an unfinished asynchronous handler and leaves the record uncommitted for redelivery. A handler that ignores cancellation can keep running |

Each Kafka consumer disposal waits up to five seconds for cancellation, its loop, and native
cleanup. Blocking synchronous handlers, cancellation callbacks, or native cleanup can outlive that
bound; cleanup then continues in the background (`KafkaConsumerCleanupDeferred`, 1431), with the
consumer kept alive until the loop ends. A throwing cancellation callback is logged
(`KafkaConsumerCancellationFailed`, 1432) and does not bypass cleanup. Concurrent or repeated
disposal calls share the same wait. Broker disposal also flushes the producer for up to five
seconds; consumer bounds apply separately to each consumer.

## Behavioral differences worth knowing

- **In-memory publishing** awaits local deliveries for deterministic tests, but logs
  subscriber failures without propagating them to the publisher or triggering outbox retries.
  The request timeout starts before dispatch, including synchronous handler work.
  Timeout or caller cancellation ends the wait. Accepted work uses the listener lifetime token.
  Unbound requests wait for their timeout, and so does a request whose listener stops while
  its handler runs. This transport remains process-local and non-durable.
- **RabbitMQ events** publish with no routing key and without
  `mandatory`: an event with no subscribers is dropped, not an error.
  Publishing awaits broker confirmation; durable event messages are persistent.
  Confirmation establishes broker acceptance, not handler completion. An uncertain
  outcome can lead to duplicate delivery when the outbox retries.
- **RabbitMQ queue identity**: V2 request and event names have separate role prefixes
  and SHA-256 hashes of length-prefixed UTF-8 components. The public
  `RabbitMqQueueNames.Request` and `.Subscription` helpers give the physical names.
  See the [queue migration procedure](../how-to/use-rabbitmq.md#migrate-existing-queues)
  before changing an existing deployment.
- **Kafka replies**: every client instance consumes the response topic
  under a unique consumer group, starting at the end of the topic, and
  ignores replies it does not own; the first request waits, within its
  own timeout, for the reply consumer to be assigned partitions, so a
  restart never replays the retained response stream. Partition-affine
  reply routing is on the roadmap.
- **Kafka reply routing**: the `hostloom-reply-to` header is validated
  against Kafka's topic-name rules and `AllowedReplyTopics` before the
  handler runs. A reply that cannot be produced after the handler ran is
  logged with the exception type (`KafkaReplyUnroutable`, 1423) and the
  request is committed past, not re-run: the handler's side effects would
  repeat for an answer that still had nowhere to go.

Every log line a transport writes carries a stable event id: RabbitMQ and the in-memory
transport use 1401 to 1413, and Kafka uses 1421 to 1432. The
[observability reference](observability.md#transport-log-events) lists them.
- **RabbitMQ cancellation**: a delivery cancelled in flight (the listener
  is stopping, or the client library cancelled it) is nacked with requeue;
  every other failure is rejected without requeue, to
  `DeadLetterExchange` when one is set. A reply, acknowledgement, or
  rejection that a closing channel refuses is not a rejection: the delivery
  stays unacknowledged, the broker redelivers it, and the transport logs
  `RabbitMqDeliveryUnsettled` (1405) and counts it as requeued.
- **RabbitMQ consumer cancellation**: the broker cancels a consumer when
  its queue is deleted or becomes unavailable. The transport logs a
  warning (`RabbitMqConsumerCancelled`) and counts it in
  `hostloom.rabbitmq.consumers`. A listener or subscription then declares
  its queue again, with the topic exchange and binding for a subscription,
  and consumes it on a new channel. A failed attempt is logged
  (`RabbitMqConsumerRestoreFailed`) and retried after one second, doubling
  up to 30 seconds, until it succeeds or the listener stops. Messages that
  were in a deleted queue are gone, and so is whatever is sent before the
  queue is declared and bound again: event publication is not mandatory,
  so the broker confirms an event published in that gap and the fanout
  exchange, with no queue bound, drops it; a request sent then returns as
  unroutable and times out. The loss therefore lasts as long as the
  restoration does. A cancelled reply consumer is replaced by the next
  request; requests still waiting for a reply there time out.
