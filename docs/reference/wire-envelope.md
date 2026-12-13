# Wire envelope

Every message HostLoom puts on a transport travels inside an explicit
envelope. The envelope type itself is internal — this page documents the
format, which is the actual compatibility contract between services.

Receivers enforce `HostLoomOptions.MaxFrameBytes` before JSON/Base64 decoding. Built-in request,
event, and outbox senders enforce the same limit after encoding and before broker or store I/O, so
an oversized send fails locally with `MalformedEnvelopeException`. The default is 1,048,576 bytes
(1 MiB), inclusive, for the entire encoded envelope. Configure a larger positive limit on receivers
and requesting clients when needed; this does not alter the envelope format.
See [transport handling of oversized frames](transports.md#oversized-frames).

## Fields

| Field | Type | Meaning |
| --- | --- | --- |
| `MessageId` | GUID | Unique per message |
| `CorrelationId` | GUID, optional | Ties a response or fault back to its request |
| `ConversationId` | GUID, optional | Stable id of a chain of messages. A receiver that sends onward copies it. When the inbound frame has none, that onward message uses the inbound message id |
| `InitiatorId` | GUID, optional | Message id that caused this one, or its correlation id when that is set. Absent on a message that starts a flow |
| `ExpiresAt` | timestamp, optional | Absolute UTC time after which a request must not run. Events leave it unset |
| `Kind` | `Request` \| `Response` \| `Fault` \| `Event` | What this envelope carries |
| `MessageType` | string | Logical type name of the body |
| `ResponseType` | string | Logical type name of the expected response |
| `SentAt` | timestamp | When the sender serialized the envelope |
| `Body` | bytes | The serialized message payload |
| `Fault` | `{ ErrorType, Message }` | Present on `Kind = Fault` |

## Logical type names

By default HostLoom uses `{AssemblyName}:{Type.FullName}`. For closed generic contracts it
omits the version fields in assembly-qualified type arguments. Assembly names, namespaces,
culture and public key tokens still matter. The receiver accepts both forms and looks up a
local registration. It never loads an assembly named by a sender.

For an identifier independent of .NET naming, call
`AddMessageName<OrderPlaced>("orders.placed", "orders.placed.v1")` on the HostLoom builder
on both sides. The first name is sent, including through the outbox. Additional names are
inbound aliases. Automatic names remain readable. Register request and response types
separately. A successful response uses the validated response name the caller requested.
Names are case-sensitive and contain 1–256 ASCII letters, digits, dots, underscores or
hyphens. Duplicate names and aliases fail registration. A shared name requires compatible
serialized bodies.

### Rolling upgrades

1. Upgrade receivers first. While older receivers still consume generic messages, set
   `HostLoomOptions.UseLegacyGenericMessageNames = true` on upgraded senders and keep their
   contract assembly versions aligned with those receivers. Older receivers compare exact names.
2. Once every receiver understands both forms, turn off the legacy setting. Existing outbox
   frames can drain unchanged.
3. To introduce a custom name, register it on receivers before senders. An explicit name takes
   precedence over the legacy setting. Keep old custom names as aliases through the replay and
   outbox retention windows.

## Encoding

The envelope is encoded with `System.Text.Json` using web defaults
(camel-case names) and the `Kind` enum as a string. The **body** passes
through the configurable serialization boundary: `IMessageSerializer`,
whose default is `SystemTextJsonMessageSerializer`, replaceable through
dependency injection because it is registered with `TryAddSingleton`.

## Identifier and name validation

Decoding rejects an envelope whose `MessageId` is missing or the all-zero
GUID, one whose `CorrelationId`, `ConversationId`, or `InitiatorId` is present
but all-zero, and a `Response`
or `Fault` without a `CorrelationId`. Each is a `MalformedEnvelopeException`
raised before any handler runs: the message id is the sender's, and every
inbox key and reply correlation is built on it, so an empty one would let
unrelated deliveries collide.

Decoding also rejects, with the same exception, an envelope of any kind whose
`MessageType` is `null` or empty, a `Request` whose `ResponseType` is `null`
or empty, and a `Fault` whose `Fault` object has a `null` or empty
`ErrorType` or a `null` `Message`. The names are what the receiver resolves
registrations by, and the web defaults do not enforce nullable annotations, so
an explicit `null` would otherwise reach that lookup. An `Event` carries an
empty `ResponseType` by design, and neither a `Response`'s nor an `Event`'s
`ResponseType` is read. A `Fault` with no `Fault` object, or with an empty
`Message`, is still accepted; the caller sees the former as `ErrorType`
`Unknown`. Transports treat the exception as a poison frame rather than a
handler failure: Kafka commits past the record, and RabbitMQ rejects it
without requeue.

The three flow fields are omitted when they are null, so a frame that does not
use them keeps the previous bytes. A receiver that does not know the fields
ignores them. A new receiver treats a missing `ConversationId` as absent and,
when it sends a message because of that delivery, continues the chain from the
inbound message id. `ExpiresAt` is enforced only by an upgraded receiver.
RabbitMQ also sets the request's AMQP expiration to the client timeout, so the
broker can drop the message before an older consumer sees it. Kafka has no
native expiry; only an upgraded consumer commits past an expired request.

A request client sets `ExpiresAt` to the send time plus the effective timeout.
An expired request does not run its handler and does not produce a fault. The
caller reaches `RequestTimeoutException` from its own clock. Kafka commits past
the record. RabbitMQ rejects it without requeue. The in-memory transport leaves
the caller waiting for that timeout.

## Faults

A remote fault carries a **type and a message only — no stack trace**
crosses the wire. By default the type is `HandlerFault` and the message a
fixed "The request handler failed."; the real exception stays in the
handling side's log. The exception's own type name and message are sent
only when it is a `RemoteFaultException` (thrown by the handler for the
caller to read) or when `HostLoomOptions.IncludeFaultDetails` is on.
Requests the endpoint cannot route are answered with the stable types
`HandlerNotFound` and `ResponseTypeMismatch`, and a request a receive filter
completed without running its handler with `HandlerNotRun`, because there is
no response to send. On the caller's side a fault
surfaces as `RemoteRequestException`, whose `ErrorType` is that type. An
envelope that cannot be decoded raises `MalformedEnvelopeException`; a
reply that never arrives within the request timeout raises
`RequestTimeoutException`.

## What rides where

The envelope is transport-neutral; correlation additionally uses each
broker's native machinery:

- **RabbitMQ** — AMQP `CorrelationId` and `ReplyTo` properties.
- **Kafka** — correlation in record headers; replies on the configured
  response topic.
- **In-memory** — direct dispatch, same envelope, no wire.
