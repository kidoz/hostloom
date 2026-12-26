# HostLoom

[![Language](https://img.shields.io/badge/language-C%23-512BD4)](https://learn.microsoft.com/dotnet/csharp/)
[![.NET SDK](https://img.shields.io/badge/.NET%20SDK-11.0.100-512BD4)](https://github.com/kidoz/hostloom/blob/main/global.json)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](https://github.com/kidoz/hostloom/blob/main/LICENSE)

**HostLoom** is a Spring-inspired application framework for
.NET 10 and C# 14. It began as typed request/response messaging over
interchangeable transports, carried by a transport-neutral asynchronous
middleware pipeline, and now also covers caching, distributed locking, explicit
object mapping, structured logging, and composition diagnostics. Every slice is
a separate package, so an application takes only what it uses. The current state
implements:

- generic `IPipe<TContext>` and `IFilter<TContext>` composition, with typed
  context payloads, conditional branches, retry, circuit breaking, rate and
  concurrency limits, per-key partitioning, timeouts, intentional short-circuits, and immutable
  pipeline probes;
- dependency-injection pipeline registration with named stages, per-run filter
  resolution, feature toggles, startup validation, built-in per-filter metrics
  and tracing, and a deterministic test harness;
- explicit, compile-time-safe object maps with scoped dependency-injection dispatch and
  reflection-free, Native AOT-compatible map dispatch;
- a two-tier cache with per-key single-flight, cross-instance invalidation, and
  fail-open reads, and a distributed lock with leases, owner tokens, bounded
  retry, and lost-lease detection, backed by Redis or standalone Valkey;
- shared Redis or standalone Valkey token buckets for incoming ASP.NET Core endpoint policies
  and outgoing `HttpClient` calls, with bounded local waits for outgoing attempts;
- scheduled jobs on cron, fixed-rate, and fixed-delay triggers over
  `TimeProvider`, run sequentially per schedule and, when marked exclusive, on
  one instance at a time through the distributed lock;
- lease-based leader election over the distributed lock, one elector per role
  with a leadership token, leader-only schedules, and a leader-gated channel;
- typed `IRequest<TResponse>` contracts with handler, behavior, and client
  abstractions, and in-process `IStreamRequest<TItem>` streams on the in-memory
  transport;
- typed `IEvent` contracts published to a topic and fanned out to named
  subscriptions;
- a configurable receive pipeline wrapping handler execution on every transport;
- a transactional outbox with a hosted relay and an idempotent inbox filter,
  both over stores the application supplies or the in-memory references;
- one dependency-injection scope per delivery attempt;
- explicit wire envelopes carrying message id, correlation id, logical type
  name, timestamp, and remote faults;
- a configurable `System.Text.Json` serialization boundary;
- an OpenTelemetry-compatible `ActivitySource` and `Meter`, both named `HostLoom`;
- a structured logging provider with a bounded queue, a background writer,
  destructuring, and fail-closed masking of protected members;
- immutable explicit DI composition plans with passive probes, cardinality checks and application
  reports, plus a source generator for explicit/discovered registrations, guarded filters,
  lifetime-aware aliases and positional open generics;
- a composition ledger that reports registration decisions, including the
  components deliberately left out, once at host startup;
- compile-time analyzers `HLM0001`–`HLM0008` and `HLM0017`–`HLM0021` for asynchronous
  calls, dependency injection, mapping, cache keys and local actors;
- liveness and readiness health checks, and an execution-free pipeline probe;
- in-memory, RabbitMQ, and Kafka broker adapters;
- an authenticated raw-WebSocket RPC and live-subscription gateway with JSON,
  MessagePack, and Protocol Buffers subprotocols, GUID stream identifiers,
  application-level ping and pong frames, bounded per-connection memory, and
  explicit credit;
- a dependency-free ESM TypeScript client with JSON-v1 framing, validated welcome negotiation,
  observable connection state, an injectable WebSocket boundary, and correlated cancellable
  requests plus reconnecting, credit-managed subscriptions;
- .NET Generic Host startup with graceful endpoint disposal;
- deterministic tests for typed round trips, behavior ordering, and fault
  propagation, plus backend-neutral cache and lock conformance scenarios that
  the Redis suite replays against a real server.

Documentation lives under [`docs/`](docs/index.md): tutorials, how-to guides,
reference pages per package, and explanations of the architecture.

HostLoom is intentionally a small foundation, not a MassTransit
reimplementation. It borrows two durable ideas:
[GreenPipes](https://github.com/phatboyg/greenpipes)' composable asynchronous
pipeline becomes the transport-neutral `HostLoom.Pipelines` package, and
MassTransit's typed contracts, scoped consumers, correlation, faults, and
hosted transport lifecycle become a compact request runtime.

## Packages

Runtime packages target .NET 10, the compiler-hosted analyzer targets `netstandard2.0`, and all
packages are versioned together:

| Package | Purpose |
| --- | --- |
| `HostLoom.Analyzers` | Compile-time checks for asynchronous, DI, mapping, and caching usage |
| `HostLoom` | Typed request/response and event runtime |
| `HostLoom.Pipelines` | Transport-neutral asynchronous pipelines |
| `HostLoom.Pipelines.DependencyInjection` | Named stages, per-run resolution, and instrumentation |
| `HostLoom.Pipelines.Testing` | Deterministic pipeline test doubles and harnesses |
| `HostLoom.Transport.InMemory` | In-process request, stream, and event transport |
| `HostLoom.Transport.RabbitMq` | RabbitMQ request and fan-out event transport |
| `HostLoom.Transport.Kafka` | Kafka request and consumer-group event transport |
| `HostLoom.AspNetCore.WebSockets` | Authenticated WebSocket RPC and subscriptions |
| `HostLoom.AspNetCore.WebSockets.Testing` | In-process TestServer client for gateway tests |
| `HostLoom.Logging` | Allocation-free UTF-8 logging provider |
| `HostLoom.Composition` | Explicit DI plans and compile-time registration generator |
| `HostLoom.Composition.Testing` | Container-free composition equivalence, ordering and provenance assertions |
| `HostLoom.Diagnostics` | Composition ledger and startup report of registration decisions |
| `HostLoom.Mapping` | Explicit, compile-time-safe, AOT-friendly object mapping |
| `HostLoom.Mapping.DependencyInjection` | Scoped mapper dispatch and explicit map registration |
| `HostLoom.Conformance` | xUnit v3 contract checks for custom stores and transports |
| `HostLoom.Mapping.Testing` | Container-free mapper composition for tests |
| `HostLoom.Caching` | Two-tier cache contracts, in-process stores, single-flight, fail-open composition |
| `HostLoom.Caching.DependencyInjection` | Cache registration, options validation, warmup, health checks, and the `IDistributedCache` adapter |
| `HostLoom.Caching.Testing` | Container-free cache composition, recording and fault-injecting stores |
| `HostLoom.Caching.Pipelines` | Cache and deduplication filters for HostLoom pipelines |
| `HostLoom.Locking` | Distributed lock contracts, lease handles, retry policy, in-process provider |
| `HostLoom.Locking.DependencyInjection` | Lock registration, options validation, and health checks |
| `HostLoom.Locking.Testing` | Container-free lock composition, scripted, recording, and fault-injecting providers |
| `HostLoom.Locking.Pipelines` | Distributed-lock filter for HostLoom pipelines |
| `HostLoom.RateLimiting` | Asynchronous token-bucket limiter, in-process store, and backend-neutral contracts |
| `HostLoom.RateLimiting.DependencyInjection` | Named limiter profiles, store registration, options validation, and readiness |
| `HostLoom.AspNetCore.DataProtection` | ASP.NET Core key rings on a default or named Redis connection, with optional certificate encryption |
| `HostLoom.AspNetCore.RateLimiting` | Per-identity incoming MVC and Minimal API quotas over a named store profile |
| `HostLoom.RateLimiting.HttpClient` | Per-attempt outgoing HTTP handler with bounded local waiting |
| `HostLoom.Scheduling` | Cron, fixed-rate, and fixed-delay schedules over `TimeProvider`, sequential runs, guard contract |
| `HostLoom.Scheduling.DependencyInjection` | Schedule registration, per-run scopes, options validation, and hosting |
| `HostLoom.Scheduling.Locking` | One-instance-runs guard over the HostLoom distributed lock |
| `HostLoom.Scheduling.Testing` | Scripted schedule guard for tests |
| `HostLoom.Leadership` | Lease-based leader election over the distributed lock, one elector per role, leadership token, leader-gated channel |
| `HostLoom.Leadership.DependencyInjection` | Roles keyed by name, options validation, and hosting for electors |
| `HostLoom.Leadership.Testing` | Scripted `ILeadership` for leader-only consumers |
| `HostLoom.Scheduling.Leadership` | Runs exclusive schedules on the elected leader only |
| `HostLoom.NodeLeasing` | Lease-based node-ID leasing over the distributed lock, one elector per pool, assignment token |
| `HostLoom.NodeLeasing.DependencyInjection` | Pools keyed by name, options validation, and hosting for electors |
| `HostLoom.NodeLeasing.Testing` | Scripted `INodeLeasing` for node-ID consumers |
| `HostLoom.Generators` | Secure random strings, numeric codes, coupon codes, opaque tokens, and prefixed and GUID identifiers |
| `HostLoom.Generators.Testing` | Deterministic `IRandomSource` fakes for generator tests |
| `HostLoom.Valkey` | Standalone Valkey cache store, explicit invalidation, coordination locks, token-bucket rate limits, and health probes over ValkeyDotNet |
| `HostLoom.Redis` | Redis cache store, invalidation channel, lock provider, token-bucket rate limits, and health probes over shared connections |

The browser package source lives at
[`@hostloom/websocket-client`](clients/hostloom-websocket-client/README.md). It provides typed
JSON-v1 framing and payload helpers plus an injectable connection that reports `connected` only
after validated welcome negotiation. Its opt-in retry policy uses jittered exponential backoff,
refreshes credentials before retrying close code `1008`, and resubscribes logical subscription
handles after a new welcome. Requests are never replayed. The subscription API waits for
confirmation, buffers within initial credit until a listener exists, replenishes credit at a
configurable low watermark, and maps unsubscription and cancellation to the gateway lifecycle. It
has no runtime dependencies and is versioned separately from the .NET packages.

Browser-client releases use `websocket-client-vX.Y.Z` tags. The release workflow verifies and
uploads the exact npm tarball, then publishes it from the protected `npm` environment. After the
one-time registry bootstrap, npm trusted publishing uses GitHub OIDC and automatic provenance
without a stored write token; ordinary .NET `vX.Y.Z` releases remain independent.

Install only the runtime and transport needed by the application, for example:

```text
dotnet add package HostLoom.Transport.RabbitMq --version 0.23.0
```

The analyzer package is optional and has no runtime dependency:

```text
dotnet add package HostLoom.Analyzers
```

It reports an omitted available cancellation token (`HLM0001`), synchronous blocking over a
HostLoom async operation (`HLM0002`), singleton registration of handlers or behaviors that
should follow HostLoom's per-delivery scope (`HLM0003`), a destination member an explicit map never
assigns (`HLM0004`) and a map body whose completeness cannot be verified (`HLM0005`), the scoped
mapping dispatcher captured in a singleton (`HLM0006`), a secret interpolated into a cache or lock
key (`HLM0007`), and a get-or-create factory that ignores the cancellation token it was handed
(`HLM0008`), and a generic map whose completeness cannot be verified (`HLM0017`, informational).
For experimental local actors, the development build also warns about mutable messages
(`HLM0018`), `async void` work (`HLM0019`), discarded tasks that can access the actor
after its turn ends (`HLM0020`) and blocking calls inside handlers (`HLM0021`).
See the [analyzer rule reference](src/HostLoom.Analyzers/README.md).

## Quick start

```csharp
using HostLoom;
using HostLoom.Transport.RabbitMq;

var builder = Host.CreateApplicationBuilder(args);

builder.Services
    .AddHostLoom(options => options.RequestTimeout = TimeSpan.FromSeconds(10))
    .UseRabbitMq(options => options.Uri = new Uri("amqp://guest:guest@localhost:5672/"))
    .AddHandler<GetGreeting, Greeting, GetGreetingHandler>("greetings");

await builder.Build().RunAsync();

public sealed record GetGreeting(string Name) : IRequest<Greeting>;
public sealed record Greeting(string Text);

public sealed class GetGreetingHandler : IRequestHandler<GetGreeting, Greeting>
{
    public ValueTask<Greeting> HandleAsync(GetGreeting request, CancellationToken cancellationToken) =>
        ValueTask.FromResult(new Greeting($"Hello, {request.Name}!"));
}
```

A client-only application registers the contract without a local handler:

```csharp
builder.Services
    .AddHostLoom()
    .UseRabbitMq()
    .AddRequestClient<GetGreeting, Greeting>();

var client = services.GetRequiredService<IRequestClient<GetGreeting, Greeting>>();
var reply = await client.GetResponseAsync("greetings", new GetGreeting("Ada"), cancellationToken: stoppingToken);
```

## Process-local actors

The experimental actor kernel gives in-memory state one owner across asynchronous messages. Typed references support bounded sends and request/reply. The [catalog example](src/HostLoom.Actors/README.md) queries an actor through a HostLoom request handler. Separate [Native AOT checks](src/HostLoom.Actors/README.md#native-aot-feasibility-check) exercise the kernel and the generic host adapter.

## Publish and subscribe

A request addresses one handler and expects one reply. An event is published to a topic
and delivered to every *subscription* on it:

```csharp
builder.Services
    .AddHostLoom()
    .UseInMemory()
    .AddSubscriber<OrderPlaced, AuditHandler>("orders", subscription: "audit")
    .AddSubscriber<OrderPlaced, ShippingHandler>("orders", subscription: "shipping");

await publisher.PublishAsync("orders", new OrderPlaced("A-1"));

public sealed record OrderPlaced(string Reference) : IEvent;
```

Two subscription names on one topic each receive every event. Two handlers under the
*same* name share one delivery and one dependency-injection scope. A subscription that
has no handler for a published contract ignores it rather than failing.

Publish/subscribe is a separate transport capability, `IEventBroker`. Publishing through
a transport that lacks it throws, and registering a subscription against one fails at
startup rather than starting up looking subscribed while nothing is delivered.

Each transport maps a subscription onto its own fan-out primitive:

- **In-memory** — a named handler on the topic, delivered to in process.
- **RabbitMQ** — a **fanout exchange** per topic, and a durable V2 queue uniquely identifying
  the topic/subscription pair bound to it, so subscriptions accumulate their own backlog rather
  than competing for one queue. Events publish with no routing key and without
  `mandatory`, so an event nobody subscribes to is dropped instead of failing the publish.
- **Kafka** — the topic is a Kafka topic and each subscription is its own **consumer
  group**, so every group receives every record while instances sharing a group divide the
  partitions. Records are produced without a key, so ordering holds within a partition
  only.

## Receive pipeline

Filters registered with `ConfigureReceivePipeline` wrap handler execution for
every inbound delivery — requests and events alike — on every transport:

```csharp
builder.Services
    .AddHostLoom()
    .UseRabbitMq()
    .ConfigureReceivePipeline(pipe =>
    {
        pipe.UseRetry(RetryPolicy.Exponential(3, TimeSpan.FromMilliseconds(200), TimeSpan.FromSeconds(5)));
        pipe.UseCircuitBreaker(failureThreshold: 5, resetInterval: TimeSpan.FromSeconds(30));
    })
    .AddHandler<GetGreeting, Greeting, GetGreetingHandler>("greetings");
```

These filters see a handler failure as an exception, before it is encoded as a
fault envelope, which is what makes retry and circuit breaking apply to it. The
wire contract is unchanged: an exhausted retry or an open breaker still reaches
the caller as a `RemoteRequestException`. By default that fault is anonymous
(`HandlerFault`, "The request handler failed."); the exception is logged on the
handling side and its type and message cross the wire only when the handler threw
a `RemoteFaultException` for the caller to read, or when
`HostLoomOptions.IncludeFaultDetails` is on.

Each attempt runs in its own dependency-injection scope, so a retry never
inherits scoped state left behind by the attempt that failed. The pipeline is
composed once, so a circuit breaker or rate limiter shares state across every
delivery rather than resetting per message.

Retrying in process is a different thing from broker redelivery. This pipeline
never moves a broker offset; redelivery is the transport's concern.

A filter receives a `ReceiveContext`, which is a `RequestReceiveContext` or an
`EventReceiveContext`. Both carry `Destination`, `MessageType`, and `Message`;
the event form adds `Subscription`. One pipeline serves both, so a breaker
tripped by failing requests also rejects events — a single verdict on whether
this process should be taking work.

## Reliable delivery: outbox and inbox

A publish that runs after a database write can be lost between the two, and a broker that
redelivers after a crash hands the same event to a handler twice. Spring Modulith answers both
with an event publication registry and an idempotent consumer; HostLoom answers with an outbox on
the publishing side and an inbox on the receiving side, both transport-neutral:

```csharp
builder.Services
    .AddHostLoom()
    .UseRabbitMq()
    .UseOutbox<OrdersOutboxStore>()                  // IOutboxStore over the orders database
    .UseInbox<OrdersInboxStore>(TimeSpan.FromDays(1)) // IInboxStore over shared delivery claims
    .AddSubscriber<OrderPlaced, ShippingHandler>("orders", subscription: "shipping");
```

With the outbox on, `IPublishEndpoint.PublishAsync` encodes the same envelope a direct publish
would send and appends it to the `IOutboxStore` from the caller's scope, so a store that writes
through the handler's unit of work makes the event part of the business transaction. A relay
hosted with the application claims pending messages in batches, publishes each frame unchanged
through the transport, and marks it published; a publish that fails leaves the message pending
with the failure's type and a growing, clamped retry delay, and after `Outbox:MaxAttempts` the
message is dead-lettered in the store for an operator instead of claimed again. Delivery is
at-least-once, which is why the inbox exists: it records a length-prefixed
`{topic}:{subscription}:{messageId}` key with an `IInboxStore` before the handlers run and skips
a delivery it has seen inside the window. Handlers that throw or are cancelled release the key,
so the transport's redelivery runs them again. A process that crashes between recording the key
and finishing the handlers leaves the key in place, and that event's redelivery is then dropped
until the window ends. A store that cannot answer lets
the handlers run and flags the delivery, because processing twice is recoverable and dropping is
not. `UseInMemoryOutbox` and `UseInMemoryInbox` supply per-process stores for tests and
single-process deployments. See the [messaging reference](docs/reference/messaging.md#outbox).

## Raw WebSocket gateway

`HostLoom.AspNetCore.WebSockets` exposes an explicit subset of request operations and event
topics to WebSocket clients without SignalR:

```csharp
builder.Services
    .AddHostLoom(options => options.RequireProductionSecurity = builder.Environment.IsProduction())
    .UseRabbitMq(options => options.Uri = new Uri(
        builder.Configuration.GetConnectionString("RabbitMq")
            ?? throw new InvalidOperationException("Configure the RabbitMq connection.")))
    .AddWebSocketGateway()
    .AddHub("orders", hub =>
    {
        hub.AddRequest<GetOrder, OrderView>("get", "orders-api", "orders.read");
        hub.AddChannel<OrderChanged>("changed", "orders", e => e.CustomerId,
            subscription: "realtime-node-a", authorizationPolicy: TopicKeyPolicy.SubjectOnly);
    });

app.UseAuthentication();
app.UseAuthorization();
app.UseHostLoomWebSockets();
app.MapHostLoomWebSocketHub("/realtime");
```

`AddHub` is a registration-time facade that produces the public names `orders.get` and
`orders.changed` while preserving the existing gateway behavior. Direct `AddRequest`, `AddTopic`,
and `AddTopicSnapshot` registrations remain available; `AddChannelSnapshot` is their Hub
counterpart for snapshots.

The parameterless middleware helper uses a 20-second keep-alive interval and a 10-second Pong
timeout. An overload accepts ASP.NET Core `WebSocketOptions`; applications that already called
`UseWebSockets` omit the HostLoom helper instead of installing the middleware twice.

The endpoint accepts both the HTTP/1.1 upgrade and the HTTP/2 extended `CONNECT` that browsers can
use on an existing HTTP/2 connection. Behind a reverse proxy, preserve the HTTP/1.1 `Upgrade` and
`Connection` headers and the offered `Sec-WebSocket-Protocol`, apply trusted forwarded scheme/host
headers before the gateway, and set the proxy idle timeout above 60 seconds for the default
20-second keep-alive. Sticky sessions are not required when every replica receives every event
through a distinct broker subscription or a fan-out backplane; affinity does not repair a shared
load-balancing queue or consumer group. See the
[gateway protocol and operating notes](src/HostLoom.AspNetCore.WebSockets/README.md).

Clients negotiate `hostloom.msgpack.v1`, `hostloom.protobuf.v1`, or `hostloom.json.v1`.
JSON uses camelCase frame-kind values, omits null optional fields, and carries application payloads
as Base64-encoded bytes. Stream, session, and event identifiers are `Guid` values: JSON spells each
as 32 lowercase hexadecimal digits without separators, and the binary codecs carry the 16
big-endian bytes of RFC 4122, so all three subprotocols name one identifier. The client picks each
stream identifier, the all-zero value addresses the session rather than a stream, and identifiers
are never reused, so a late frame from a closed stream cannot be misrouted. A client `ping` is
answered by a `pong` echoing its stream, which gives a browser the liveness signal RFC 6455 Ping
and Pong frames cannot expose to it. The repository's dependency-free
[`@hostloom/websocket-client`](clients/hostloom-websocket-client/README.md) package now provides
TypeScript frame types, direction-aware JSON-v1 encoding and decoding, runtime validation, and
Base64 JSON payload helpers. Its injectable connection core negotiates the subprotocol, waits for a
valid welcome frame, exposes state and validated-frame observers, and supports explicit close plus
deferred manual reconnect and opt-in jittered exponential reconnect. Its request API correlates
responses and typed faults, enforces the advertised concurrency and encoded-message limits, and
supports `AbortSignal` cancellation without replay after connection loss. Its subscription API
waits for `subscribed`, replenishes credit at a low watermark after an event listener attaches,
acknowledges current-session progress, cleans up unowned subscription streams, maps cancellation
to `unsubscribe`, and resubscribes retained logical handles after a replacement welcome.
Authentication happens before upgrade and named ASP.NET Core policies are checked again for every
operation and subscription. One receive loop, one socket writer, a byte-bounded outbound queue,
concurrent-request limits, and subscription credit prevent a slow client from creating unbounded
per-connection work or memory.

Topic policies receive the client-selected subscription key. The built-in
`TopicKeyPolicy.SubjectOnly` policy restricts a keyed topic to the authenticated subject using the
configured subject claim type and exact ordinal matching. A policy that ignores the key is unsafe
for a multi-tenant keyed topic, because it approves whichever key the caller names. A `subscribe`
without a key is denied on a keyed topic unless its registration opts in with
`allowTopicWideSubscription: true`, so a keyless subscriber cannot become a cross-key wildcard by
accident. Every configured policy name is resolved when the host starts, and a policy handler
that throws denies the caller with `forbidden`.

Topics can also register a scoped `IWebSocketTopicSnapshotProvider<TEvent>`. Subscriptions receive
`subscribed`, snapshot events marked by `sequence = 0`, and then any live events buffered within
the existing connection limits while the snapshot was loading. Initialization is bounded by
`SnapshotInitializationTimeout`; a client that withholds credit gets `snapshot_stalled` instead of
holding the provider open. Frames above `MaximumMessageSize` never disconnect a session: live
events are dropped and counted, oversized snapshot values and responses fault only their stream.

Supplied browser origins are checked against the effective request origin by default. Native
clients may omit Origin; browser-only endpoints can reject a missing header, and cross-origin
applications can configure an exact allowlist.

Sessions are bounded by credential expiry and a 12-hour maximum (any longer configured lifetime
works too), and control-frame or request floods close with a policy violation under separate
per-second budgets. `IWebSocketSessionDirectory` exposes safe active-session snapshots while
`IWebSocketSessionControl` disconnects one session or every session for a subject after logout or a
role change. Host shutdown sends 1001 `server_shutdown` before broker subscriptions stop.

Gateway lifecycle, delivery, bounded-drop, queue-size, fault, and handler-level handshake metrics
are available from the `HostLoom.AspNetCore.WebSockets` meter. Its low-cardinality tags contain
only protocol, registered topic, and library-controlled reason or fault values—never session ids,
subjects, subscription keys, payloads, or credentials.

Stable structured log events `4100`–`4112` cover session lifecycle, rejected subscriptions,
slow-client aborts, handler-level handshake rejection, operation or snapshot failures, stalled
snapshots, authorization handler failures, expiry-timer failures, oversized responses,
unanswered close handshakes, and unexpected session failures.
Framework-controlled properties never include subscription keys, payloads, credentials, handshake
headers, caller-supplied close text, or remote fault messages.

Registered gateway requests create `hostloom.websocket.request` Server activities from the
`HostLoom.AspNetCore.WebSockets` source. The existing core request activity is a direct child,
providing same-process gateway-to-handler correlation without an OpenTelemetry package dependency;
cross-process broker correlation still requires future trace-header propagation.

`HostLoomWebSocketBuilder.Probe()` describes the configured options and routes during registration;
the DI-resolved `WebSocketGatewayProbe` provides the same immutable, execution-free description for
a protected debug endpoint. Its decisions can be copied explicitly into a composition ledger by an
application that references the optional `HostLoom.Diagnostics` leaf; the gateway package itself
does not take that dependency.

The initial subscription protocol is live and process-local: acknowledgements record progress but
do not provide replay, and gateway-generated event IDs are not broker offsets. Multi-node services
must choose distinct broker subscription names per node or add a fan-out/backplane according to the
broker's actual queue or consumer-group semantics. When every replica produces events only for its
own connected clients, follow the
[in-memory WebSocket gateway guide](docs/how-to/stream-process-local-events-to-websockets.md).

Codec encode/decode throughput and allocations are measured separately with BenchmarkDotNet:

```text
dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --filter "*WebSocketProtocol*"
```

The suite covers zero-byte, 256-byte, and 4 KiB payloads. A `--job Dry` run verifies benchmark
discovery and execution but is not statistically meaningful.

Bounded JSON fan-out to 1, 100, and 500 ready session queues has a separate, machine-guarded
regression baseline:

```text
just benchmark-websocket-fanout-check
```

It measures in-process registry dispatch, per-session envelope encoding, credit, and the bounded
queue cycle for a ready writer. It deliberately excludes socket and network I/O, so deployment
capacity still requires a real-socket load test.

## Health and metrics

`AddHealthChecks()` registers two checks, tagged `live` and `ready` so they map to
separate probe endpoints:

```csharp
builder.Services.AddHostLoom().UseRabbitMq().AddHealthChecks();

app.MapHealthChecks("/health/live", new() { Predicate = r => r.Tags.Contains("live") });
app.MapHealthChecks("/health/ready", new() { Predicate = r => r.Tags.Contains("ready") });
```

**Liveness never contacts the broker.** It answers "should this process be restarted",
and a broker outage answering yes turns one outage into a restart storm across every pod
that talks to it. Broker reachability belongs in readiness, which reports unhealthy when
endpoints are not listening or the transport says the broker is unreachable.

A transport reports reachability by implementing `IBrokerHealthProbe`. One that does not
is treated as reachable, because "cannot tell" must not read as "broken".

Metrics are published on a `Meter` named `HostLoom`, tagged by destination, message
type, and `hostloom.message.kind` (`request` or `event`): `hostloom.request.duration`,
`hostloom.request.active`, `hostloom.request.faults`, and `hostloom.request.retries`.

`HostLoomProbe` returns the receive pipeline's structure without executing it, which suits
a debug endpoint:

```csharp
app.MapGet("/diagnostics/pipeline", (HostLoomProbe probe) => probe.ReceivePipeline());
```

## Explicit object mapping

`HostLoom.Mapping` is a compile-time-safe alternative to runtime convention mapping. Each map is
an ordinary class, so constructors, required members, conversions, and nullability remain visible
to C# and code review. The core package is dependency-free; the DI adapter uses closed generic
registrations without assembly scanning, reflection-based member mapping, expression compilation,
or runtime code generation:

```csharp
using HostLoom.Mapping;
using HostLoom.Mapping.DependencyInjection;

builder.Services.AddHostLoomMapping(mapping =>
    mapping.Add<CustomerMapper>());

public sealed class CustomerMapper : IMapper<Customer, CustomerDto>
{
    public CustomerDto Map(Customer source) => new(source.Id, source.Name.Trim());
}
```

The pair is read from the interface the map class already declares, so a registration restates
nothing and the file that registers a map needs no `using` for the contracts it maps between. A
generic map class is closed through a factory overload, which is what registers many pairs from one
class.

Inject `IMapper<Customer, CustomerDto>` into a component that needs one pair — that is the shape to
reach for, and the fastest. Orchestration code coordinating several pairs can inject the scoped
`IMapper` dispatcher and write `mapper.From(customer).To<CustomerDto>()`. Map classes are transient
by default, and a missing pair throws `MappingNotFoundException` naming both types and what the
source *is* registered to map to. Duplicate pairs fail at registration; `TryAdd<TMapper>()` — with
an explicit-pair and a `TryAddUpdate` counterpart — is the tolerance a host needs when several
builders compose one shared registration, leaving a pair already registered by the same map class,
and its lifetime, in place while still rejecting a different map for the same pair.

Sequences and null are extension methods whose names carry the policy — `MapMany` rejects a null
source, `MapManyOrEmpty` treats it as empty, `MapOrNull` maps one value through null — so every
place that depends on null tolerance stays greppable, where a convention mapper decides it once and
invisibly. `HostLoom.Analyzers` reports a destination member a map never assigns (`HLM0004`) and a
map body it cannot verify (`HLM0005`), which is what keeps a forgotten member from shipping as
silent data loss.

When the caller already holds the destination — an entity a persistence context is tracking — an
update map, `IUpdateMapper<TSource, TDestination>`, writes into that instance through `MapInto`
instead of replacing it, so identity and the members the source does not carry are retained. It is
registered with `AddUpdate`, coexists with the creation map for the same pair, is injected as the
closed contract, and is a deliberate partial write the completeness analyzers do not check.

Mapping is deliberately synchronous and performs no I/O. Fetch and enrich data outside a map, use
distinct destination types for distinct semantic views, and write database projections directly
as `IQueryable.Select` expressions. All three mapping packages enable the .NET SDK Native AOT and
trimming analyzers.

## Caching and locking

`HostLoom.Caching` is a two-tier cache: an in-process tier in front of an optional distributed
tier, per-key single-flight, a best-effort cluster-wide lease, cross-instance invalidation, and
fail-open behaviour when the store misbehaves. `HostLoom.Locking` is a distributed lock with
leases, owner tokens, a retry policy, and lost-lease detection; it is coordination, not
correctness, for persisted state. Both are kernels that compose with `new`; their
`DependencyInjection` packages register default unkeyed services and independently configured
named profiles resolved as keyed services. `HostLoom.Redis` supplies both backends, sharing one
connection within a profile and isolating connections between profiles:

```csharp
builder.Services
    .AddHostLoomCaching(caching => caching.Namespace = "catalog")
    .UseRedis(redis => redis.Configuration = "redis:6379")
    .UseSystemTextJson(new JsonSerializerOptions { TypeInfoResolver = CatalogJsonContext.Default })
    .AddHealthChecks();

builder.Services
    .AddHostLoomLocking(locking => locking.Namespace = "catalog")
    .UseRedis()
    .AddHealthChecks();
```

```csharp
public sealed class CatalogService(ICache cache, IDistributedLock locks)
{
    public ValueTask<Catalog?> GetAsync(string region, CancellationToken ct) =>
        cache.GetOrCreateAsync(
            $"catalog:{region}", region,
            static (region, token) => LoadAsync(region, token),
            new CacheEntryOptions(TimeSpan.FromMinutes(10)) { Tags = ["catalog"] }, ct);

    public ValueTask RefreshAsync(CancellationToken ct) =>
        locks.ExecuteWithLockAsync("catalog:refresh", RebuildAsync, cancellationToken: ct);
}
```

The primary `ICache` API uses absolute expiration. The optional Microsoft
`IDistributedCache`/`IBufferDistributedCache` adapter supports explicitly opted-in sliding
expiration with generation-checked renewal on the in-memory, Redis, and Valkey stores. Leadership,
node-ID pools, and exclusive schedules can bind to an exact named lock profile.

A distributed-store failure never reaches a consumer as an exception from a read or a
get-or-create: the cache serves from the in-process tier and the factory, records a `degraded`
outcome, and logs one warning per key per interval. The lock throws a typed
`LockProviderUnavailableException` instead, because a lock that cannot be taken must not pretend
it was. See the [caching](docs/reference/caching.md) and [locking](docs/reference/locking.md)
references, [Cache and lock over Redis](docs/how-to/use-redis.md), and
[Keep serving when the cache backend is down](docs/how-to/cache-and-lock-fail-open.md).

BenchmarkDotNet comparisons cover HostLoom against Microsoft `HybridCache` and FusionCache for
cache paths, and against Medallion `DistributedLock.Redis` for Redis locking. The deterministic
HostLoom-only cases have a committed, machine-checked 10% regression gate. See the
[benchmark guide](benchmarks/HostLoom.Benchmarks/README.md).

## HTTP rate limiting

For incoming MVC and Minimal API requests, register a named HostLoom profile with
`.UseRedis(...).AddTenantRateLimitPolicy("tenant_id")` and apply
`[EnableRateLimiting("orders-read")]` with the same profile name. Use
`AddEndpointRateLimitPolicy` for an application-defined partition selector and rejection handler.
See [incoming endpoint policies](docs/reference/rate-limiting.md#incoming-endpoint-policies) for middleware order and exemptions.

`HostLoom.RateLimiting` supplies an asynchronous token-bucket `RateLimiter`, an in-process store,
and backend-neutral contracts. Redis and standalone Valkey stores share one quota across service
instances using `{namespace}:rate:{key}` keys and server-time Lua decisions. Named profiles compose
through `HostLoom.RateLimiting.DependencyInjection`; `HostLoom.RateLimiting.HttpClient` adds a
transient handler that acquires once per physical HTTP attempt:

```csharp
builder.Services
    .AddHostLoomRateLimiting("catalog-api", options =>
    {
        options.Namespace = "catalog";
        options.TokenBucket = new TokenBucketRateLimitPolicy
        {
            TokenLimit = 100,
            TokensPerPeriod = 100,
            ReplenishmentPeriod = TimeSpan.FromSeconds(1),
        };
    })
    .UseRedis();

builder.Services
    .AddHttpClient("catalog", client => client.BaseAddress = new Uri("https://catalog.example"))
    .AddHostLoomRateLimit("catalog-api", options =>
    {
        options.MaxWait = TimeSpan.FromSeconds(2);
        options.QueueLimit = 32;
    });
```

Register the handler after retry or hedging handlers to charge every attempt. Waiting is bounded
per handler pipeline, not globally ordered. Local exhaustion throws `RateLimitExceededException`;
backend denial throws `RateLimiterUnavailableException`; real downstream responses, including 429,
pass through unchanged. `OnUnavailable = Deny` is the default, with explicit degraded `Allow` as
the alternative. The handler never disposes the shared limiter. See the
[rate-limiting reference](docs/reference/rate-limiting.md) for manual composition, options,
failure semantics, and the asynchronous-replication limit during failover.

## Scheduling

`HostLoom.Scheduling` runs jobs on cron, fixed-rate, and fixed-delay triggers, the three shapes
Spring's `@Scheduled` offers, over a `TimeProvider` so tests advance a clock instead of sleeping.
Each schedule is one sequential loop: a run never overlaps the previous run in the same process, a
late run starts at once without replaying what it missed, and an exception ends the run as `Failed`
while the schedule continues. A schedule marked `Exclusive` claims itself through a guard before
every run and is skipped when another instance holds the claim; `HostLoom.Scheduling.Locking`
supplies that guard over the distributed lock, the way ShedLock guards a Spring scheduled method.

```csharp
builder.Services
    .AddHostLoomLocking(locking => locking.Namespace = "catalog")
    .UseRedis();

builder.Services
    .AddHostLoomScheduling()
    .UseDistributedLock()
    .AddSchedule<RebuildCatalogJob>(
        "catalog:rebuild",
        ScheduleTrigger.Cron("0 0 2 * * *"),
        options => { options.Exclusive = true; options.Timeout = TimeSpan.FromMinutes(30); })
    .AddSchedule<SyncInventoryJob>(
        "inventory:sync",
        ScheduleTrigger.FixedDelay(TimeSpan.FromSeconds(30)));
```

```csharp
public sealed class RebuildCatalogJob(CatalogService catalog) : IScheduledJob
{
    public ValueTask ExecuteAsync(ScheduledRun run, CancellationToken cancellationToken) =>
        catalog.RebuildAsync(cancellationToken);
}
```

A job is resolved from a fresh dependency-injection scope for every run, so it takes scoped
dependencies through its constructor like a request handler. The token it receives is cancelled
when the host stops, when the schedule's timeout elapses, or when an exclusive claim is lost.

A schedule without `Exclusive` runs on every instance, each on its own clock. An `Exclusive`
schedule takes a shared lease before each local run and skips when busy. The retained claim
suppresses nearby attempts, but fixed-rate starts and fixed-delay completions remain local:
there is no shared occurrence stream, durable history, or exactly-once execution. Lease loss
and backend failover require idempotent jobs that honour cancellation. The kernel composes
with `new` and reports state through `SchedulingProbe`; see the
[scheduling reference](docs/reference/scheduling.md) and
[schedule coordination guide](docs/how-to/schedule-on-one-instance.md).

## Leader election

`HostLoom.Leadership` elects one leader for a role among the instances of a service, the
lease-based election that Kubernetes controllers and Spring Integration's leader initiator use,
over the HostLoom distributed lock. A candidate tries to take the lease `leader:{role}`, the leader
renews it on its own cadence. A refused renewal or an expired lease steps the instance back
to candidate. A transient renewal failure preserves the current lease and term while renewal
is retried, no later than the lease deadline. `ILeadership` is what consumers inject: `IsLeader`, `Term`, a
`LeadershipToken` cancelled when leadership ends, `WaitForLeadershipAsync`, and `OnChange`.

```csharp
builder.Services
    .AddHostLoomLeadership()
    .AddRole("reconciler");

builder.Services
    .AddHostLoomScheduling()
    .UseLeader("reconciler")                 // exclusive schedules run on the leader only
    .AddSchedule<RebuildCatalogJob>("catalog:rebuild", ScheduleTrigger.Cron("0 0 2 * * *"),
        options => options.Exclusive = true);
```

```csharp
public sealed class ReconcilerLoop(ILeadership leadership) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            await leadership.WaitForLeadershipAsync(stoppingToken);
            var leadershipToken = leadership.LeadershipToken;
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(
                stoppingToken, leadershipToken);
            try
            {
                await RunWhileLeaderAsync(linked.Token);
            }
            catch (OperationCanceledException) when (leadershipToken.IsCancellationRequested)
            {
                // Lost this term; wait to lead again.
            }
        }
    }
}
```

`LeaderChannel<T>` gates a producer on the role: every instance writes to it, a leader's items
reach the reader, and a follower's are accepted and discarded, so a warm standby keeps its state
current without acting. Drops are counted on the meter by reason and summarised in the log once
per interval.

The guarantee is the lock's: at most one leader per role while clocks and the backend behave, a
window bounded by the lease plus clock skew in which a cut-off leader may still believe it leads,
and no fencing. A graceful stop hands over at once; a crash hands over at lease expiry. See the
[leadership reference](docs/reference/leadership.md) and
[Run one leader among replicas](docs/how-to/run-one-leader.md).

## Logging

`HostLoom.Logging` is a structured `Microsoft.Extensions.Logging` provider: a bounded queue
with a dedicated background writer, typed JSON fields from ordinary `ILogger` template holes
and from the allocation-free `LogFast` interpolated path, Serilog-compatible `{@...}`
destructuring with fail-closed `[NotLogged]`/`[LogMasked]` protection, scopes, enrichers,
and health metrics on the `HostLoom.Logging` meter. It is Native AOT compatible; a native app
preserves the types it destructures with `Destructuring.Preserve<T>()`.

```csharp
builder.Logging.AddHostLoomLogging(builder.Configuration.GetSection("HostLoom:Logging"));
```

This writes to standard output in the format configuration names; overloads taking an
`ILogSink` or a sink factory write elsewhere.

Level filtering is standard MEL configuration and runs before the provider — HostLoom does
no level filtering of its own. Migrating from Serilog's section, `MinimumLevel:Default`
becomes `Logging:LogLevel:Default` and each `MinimumLevel:Override:<prefix>` becomes
`Logging:LogLevel:<prefix>`. A `WriteTo` console sink with `CompactJsonFormatter` becomes
`"Formatter": "Clef"`. Of the `Enrich` entries, `FromLogContext` and `WithThreadId` have no
counterpart to set, because scopes and the thread id are always captured; `WithMachineName` is
`AttachMachineName`, on by default; custom enrichers are added in code. Provider options bind
from `HostLoom:Logging`; a code callback, when supplied, applies after configuration, and
invalid values, unknown formatter names, and code-only options such as `Enrichers` fail at host
startup:

```json
{
  "Logging": { "LogLevel": { "Default": "Information", "Npgsql": "Warning" } },
  "HostLoom": {
    "Logging": {
      "QueueCapacity": 8192,
      "QueueFullPolicy": "DropBelowWarning",
      "EnqueueTimeout": "00:00:02",
      "ShutdownTimeout": "00:00:05",
      "ServiceName": "checkout",
      "Formatter": "Clef",
      "MaxMessageLength": 16384,
      "MaxTextFieldLength": 8192,
      "Destructuring": { "MaxDepth": 5, "MaxStringLength": 4096 }
    }
  }
}
```

Before the host exists, `HostLoomBootstrapLogger` writes the same event shape synchronously
to stdout — same formatter, masking policy, timestamps, and static fields — with a minimum
level supplied at construction. Dispose it once the hosted provider is up; it retains
nothing, so the hand-off neither replays nor duplicates events.

## Composition plans

`HostLoom.Composition` bundles an incremental generator that turns bounded registration rules into
explicit DI plans. Probe intent before creating a provider, apply cardinality and collision policies,
and compare registration semantics with the optional `HostLoom.Composition.Testing` package.

See the [reference](docs/reference/composition.md),
[migration guide](docs/how-to/migrate-composition.md), and
[composition model](docs/explanation/composition-plans.md). The
[performance evidence](docs/reference/composition-performance.md) reports plan/provenance overhead,
optional ledger cost and added compiler time, with numeric budgets on the documented reference host.

## Composition diagnostics

Registration builds a plan and executes nothing, so the moment a branch is taken is the
one moment with no logger, no bound options, and no filter configuration — which is why
composition logging so often ends up as a static `Log.Debug` call that fires before the
real sinks and levels exist. `HostLoom.Diagnostics` inverts that: registration records
its decisions into a ledger, and the whole plan is reported once at startup, through the
application's own logging stack.

```csharp
using HostLoom.Diagnostics;

public static IServiceCollection AddOrderPublishing(
    this IServiceCollection services, OrderOptions options)
{
    if (options.Kafka.Enabled)
    {
        services.AddSingleton<IOrderPublisher, KafkaOrderPublisher>();
        services.RecordComposition("OrderPublisher", "Kafka", "Orders:Kafka:Enabled=true");
    }
    else
    {
        services.AddSingleton<IOrderPublisher, InProcessOrderPublisher>();
        services.RecordComposition("OrderPublisher", "InProcess", "Orders:Kafka:Enabled=false");
    }

    if (options.Outbox is null)
    {
        services.RecordSkippedComposition("Outbox", "no Orders:Outbox section bound");
    }

    return services;
}
```

`AddCompositionDiagnostics()` turns on the report; without it nothing is written, so a
library can record unconditionally. The opt-in may appear anywhere in the composition
root, because the report is taken when the host starts rather than when diagnostics are
switched on:

```csharp
builder.Services.AddCompositionDiagnostics();
```

```text
info: HostLoom.Diagnostics.Composition
      HostLoom composition: OrderPublisher=Kafka | Outbox=(skipped) | Scheduler=Quartz
```

One `Information` line carries the whole manifest, because a composition question is
asked when production misbehaves — exactly when a `Debug` line has already been filtered
out. `Debug` adds one line per decision with its reason and the registration method that
recorded it, captured automatically from the call site. A component recorded twice with
choices that disagree raises a `Warning` naming both, without guessing which one the
container resolved. Everything is written under the
`HostLoom.Diagnostics.Composition` category, so standard `Logging` configuration raises,
lowers, or silences it.

Recording a component that was skipped is the part worth the discipline: a log that only
reports what was registered cannot answer "what is missing", because the branch that did
nothing wrote nothing. Nothing else recovers that.

Use it selectively. A branch whose input is already visible in configuration rarely earns
an entry; the ones that do are components deliberately left out, and branches whose
mapping from configuration to registration is not a direct toggle. Nothing enforces the
calls, so an entry left behind by a branch that changed will misreport — keep each one
next to the registration it describes, and prefer no entry to a stale one.

The report is a plan, not a validation, and it is not the cheapest tool for every
question. Keep `ValidateOnBuild` and `ValidateScopes` on in development for unresolvable
dependencies, `ValidateOnStart` on options for settings that are absent or invalid, and
`((IConfigurationRoot)builder.Configuration).GetDebugView(…)` for which provider supplied
which value. Each of those is one line and stays correct on its own; the ledger is the
one that asks something of you in return.

The package stands alone and no other package depends on it, so an application that never
references it carries nothing. Pipeline topology is not recorded here — pipeline
registration logs each resolved topology itself when the host starts.

`CompositionLedger` and its `Snapshot()` are public, so a test can assert on what
registration decided instead of capturing log output to observe it.

## Transports

A request address is a logical name; each adapter maps it onto its own honest
transport topology.

- `.UseInMemory()` — deterministic in-process delivery, for tests and local
  composition.
- `.UseRabbitMq(...)` — the address becomes a durable request queue. Each
  client opens an exclusive reply queue and correlates replies through the
  AMQP `CorrelationId` and `ReplyTo` properties. Listeners answer only
  server-named reply queues unless `AllowNamedReplyQueues` is set, and route
  rejected deliveries to `DeadLetterExchange` when one is configured.
- `.UseKafka(...)` — the address becomes a request topic. Replies go to
  `KafkaOptions.ResponseTopic` and correlation travels in Kafka headers. The
  response topic must be provisioned with enough retention for the maximum
  request timeout. TLS and SASL are configured through the typed security
  options or `ConfigureClient`; a handler service must list its callers' response topics
  in `AllowedReplyTopics`. The default empty set denies every request. Trusted deployments
  can explicitly opt into unrestricted routing with `AllowAnyReplyTopic`.

The Kafka adapter gives every client instance a unique response consumer group
that starts at the end of the response topic, so each instance sees new
responses only and ignores those it does not own. That is correct for an
initial implementation but not the final high-scale topology; partition-affine
reply routing is on the roadmap.

RabbitMQ defaults to `RabbitMqQueueNaming.Version2`, with separate hashed identities for
request and event queues. Existing deployments must follow the
[queue migration procedure](docs/how-to/use-rabbitmq.md#migrate-existing-queues), or explicitly
select `Legacy` until ready. Durable event messages are persistent and publication awaits
broker confirmation before the outbox relay retires a record. Confirmation proves broker
acceptance, not handler completion; uncertain outcomes can still cause duplicate delivery.


RabbitMQ and Kafka are not hidden behind an identical topology because they do
not have identical semantics. RabbitMQ naturally supports an exclusive reply
queue and AMQP correlation. Kafka is a durable partitioned log, so
request/reply is an application protocol built from request topics, response
topics, keys, headers, retention, and consumer groups. HostLoom keeps the
application API common while letting each adapter own its transport protocol.

## Generic pipelines

`HostLoom.Pipelines` is the GreenPipes-inspired foundation and has no
dependency on messaging or a broker. Filters execute in registration order and
decide whether to invoke the next stage:

```csharp
using HostLoom.Pipelines;

var pipeline = Pipe.Create<CommandContext>(pipe =>
{
    pipe.UseConcurrencyLimit(32);
    pipe.Use(async (context, next) =>
    {
        var stopwatch = context.GetOrAddPayload(() => Stopwatch.StartNew());
        await next.SendAsync(context);
        Console.WriteLine(stopwatch.Elapsed);
    }, "timing");
    pipe.UseWhen(
        context => context.Audited,
        branch => branch.UseExecute(context => WriteAudit(context)));
});

await pipeline.SendAsync(new CommandContext(cancellationToken));
var structure = PipelineProbe.Inspect(pipeline);

sealed class CommandContext(CancellationToken cancellationToken) : PipeContext(cancellationToken)
{
    public bool Audited { get; init; }
}
```

Use `UseTerminal` for an intentional short circuit. Context payloads are lazy
and thread-safe, and can be retrieved through an implemented interface.
`PipelineProbe.Inspect` returns an immutable tree suitable for health endpoints
and diagnostics.

Resilience is composed the same way, from filters rather than from a separate
policy engine:

```csharp
pipe.UseRetry(RetryPolicy.Exponential(3, TimeSpan.FromMilliseconds(200), TimeSpan.FromSeconds(5)).WithJitter(0.2));
pipe.UseCircuitBreaker(failureThreshold: 5, resetInterval: TimeSpan.FromSeconds(30));
pipe.UseRateLimit(limit: 100, interval: TimeSpan.FromSeconds(1));
```

`UseRetry` re-invokes the rest of the pipeline, exposing the attempt as a
`RetryAttempt` payload and never retrying cancellation. `UseCircuitBreaker`
throws `CircuitBreakerOpenException` once the downstream has failed
`failureThreshold` times in a row, then admits one trial call per
`resetInterval`. `UseRateLimit` shapes throughput by waiting rather than
throwing. All of them accept a `TimeProvider`, so their timing is testable
without real waiting.

`UseTimeout` bounds the remainder of the pipeline for contexts deriving from
`PipeContext` — a compile-time constraint, because the filter swaps a linked
token into the context for the duration of the downstream call. Filters that
honour `context.CancellationToken` stop promptly, the run fails with
`PipelineTimeoutException`, and caller cancellation is always rethrown as
cancellation, never misreported as a timeout:

```csharp
pipe.UseTimeout(TimeSpan.FromMinutes(5));
```

### Registered pipelines with stages

`HostLoom.Pipelines.DependencyInjection` turns a pipeline into a first-class
registration: named stages in declared order, filters resolved transient from a
per-attempt scope so they take repositories and loggers through constructors, and
per-filter feature toggles evaluated on every attempt. `WithRetry` re-runs the
whole pipeline in a new scope with fresh filters, so a retry never inherits the
failed attempt's scoped state:

```csharp
using HostLoom.Pipelines.DependencyInjection;

builder.Services.AddPipeline<IndexingContext>("document-indexing", pipeline => pipeline
    .WithTimeout(TimeSpan.FromMinutes(5))
    .WithRetry(RetryPolicy.Exponential(2, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(30)))
    .Stage("analyze", stage => stage
        .AddFilter<WordCountFilter>(filter => filter.WithName("word_count"))
        .AddFilter<SentenceCountFilter>(filter => filter
            .EnabledWhen(sp => sp.GetRequiredService<IOptionsMonitor<Flags>>().CurrentValue.SentenceCount)))
    .Stage("summarize", stage => stage.AddFilter<ReadingTimeFilter>())
    .Stage("store", stage => stage.AddFilter<StoreDocumentFilter>()));

var runner = provider.GetRequiredKeyedService<IPipelineRunner<IndexingContext>>("document-indexing");
await runner.RunAsync(new IndexingContext(batch, cancellationToken: stoppingToken));
```

Every pipeline is validated when the host starts — duplicate names and filters
with missing constructor dependencies fail startup instead of the first run —
and its resolved topology is logged and exposed as `runner.Topology`. Each
filter is automatically wrapped with a duration histogram, a failure counter,
and a tracing span (meter and `ActivitySource` both named
`HostLoom.Pipelines`); the recorded duration is the filter's own work with
downstream time subtracted, so the slow filter is visible wherever it sits.
`WithoutInstrumentation()` opts a pipeline out.

`HostLoom.Pipelines.Testing` completes the loop with `CapturePipe` (a recording
stand-in for `next`), `RecordingFilter`, `FaultFilter`, and harnesses that
capture the outcome of a send instead of throwing:

```csharp
await using var harness = await PipelineHarness.CreateAsync<IndexingContext>("document-indexing", services =>
{
    services.AddSingleton<IDocumentStore>(fakeStore);
    services.AddPipeline<IndexingContext>("document-indexing", Configure);
});

var result = await harness.RunAsync(new IndexingContext(batch));
Assert.True(result.Completed);
```

## Requirements

- [.NET SDK 11.0.100](https://dotnet.microsoft.com/download/dotnet/11.0) builds the repository. The tests and examples target .NET 10 and require the [ASP.NET Core 10 runtime](https://dotnet.microsoft.com/download/dotnet/10.0).
- A RabbitMQ or Kafka broker only when those transports are used;
  `HostLoom.Pipelines` and the in-memory transport have no external
  dependencies

## Build and verify

```text
dotnet restore HostLoom.slnx --locked-mode
dotnet build HostLoom.slnx -c Release --no-restore
dotnet test --solution HostLoom.slnx -c Release --no-restore
```

Unit tests are grouped by package family. Use `dotnet test --solution HostLoom.Core.slnf`
for the core, analyzer and integration projects, or `dotnet test --solution HostLoom.Experimental.slnf`
for DataGrid and local actors. `HostLoom.slnx` includes both groups.

After changing a dependency, regenerate the NuGet lock files. The Native AOT samples have one
lock per publish RID because the native compiler package is platform-specific. On macOS ARM64,
the following commands update both the Linux x64 CI locks and the local locks, then verify
the local graph.

```sh
dotnet restore HostLoom.slnx --force-evaluate -p:NETCoreSdkPortableRuntimeIdentifier=linux-x64
dotnet restore HostLoom.slnx --force-evaluate
dotnet restore HostLoom.slnx --locked-mode
```

Packing validates the public package surface against version 0.23.0. Update
`PackageValidationBaselineVersion` in `Directory.Build.targets` after each release.
A new package enters baseline comparison after its first publication.

Formatting is enforced with [CSharpier](https://csharpier.com/), pinned as a
local tool:

```text
dotnet tool restore
dotnet csharpier format .
```

[just](https://github.com/casey/just) wraps the same commands; run `just` to
list every recipe:

```text
just format
just build
just test
```

Python tooling uses Python 3.14+ and [uv](https://docs.astral.sh/uv/), with development
dependencies locked in `uv.lock`. [Ruff](https://docs.astral.sh/ruff/configuration/) handles
formatting, imports, lint rules and required function annotations;
[ty](https://docs.astral.sh/ty/configuration/) checks types. Both are configured in
`pyproject.toml` for project-owned scripts under `scripts/` and `benchmarks/`.

```sh
uv sync --locked
just python-format
just python-check
```

`python-check` checks formatting without changing files, runs Ruff and ty, and tests the
composition, chaos, data-grid and worker monitor tools. It runs offline.

The suite above is deterministic and in-process. The RabbitMQ and Kafka adapters
and the Redis cache and lock backend are additionally exercised against real
servers, which `docker-compose.yml` provides:

```text
docker compose up -d
dotnet test tests/HostLoom.IntegrationTests/HostLoom.IntegrationTests.csproj -c Release
docker compose down -v
```

Those tests skip themselves when the server ports are closed, so the standard
gate stays green without Docker — and a skipped result is reported as skipped
rather than passed, because without a server they prove nothing.

The browser client is a separate npm package with its own gate, which runs
formatting, linting, compilation, type-checking, tests, and the packaged
contents:

```text
cd clients/hostloom-websocket-client
npm ci
npm run verify
```

## Repository map

```text
src/HostLoom/                    messaging kernel
  Abstractions/                  request, handler, behavior, client, broker contracts
  Configuration/                 AddHostLoom builder and DI registration
  Diagnostics/                   the HostLoom ActivitySource
  Exceptions/                    remote fault and request timeout types
  Runtime/                       dispatcher, receive pipeline, executor, client, endpoint
  Serialization/                 System.Text.Json serialization boundary
  Wire/                          envelope, logical type names, codec
src/HostLoom.Analyzers/          Roslyn usage analyzers and rule documentation
src/HostLoom.Composition/        explicit DI plans and bundled compile-time generator
src/HostLoom.Composition.Testing/ container-free registration assertions
src/HostLoom.Diagnostics/        composition ledger, report, and startup reporter
src/HostLoom.Logging/            bounded-queue structured logging provider and formatters
src/HostLoom.Mapping/            dependency-free explicit mapping contracts
src/HostLoom.Mapping.DependencyInjection/ scoped dispatch and closed map registration
src/HostLoom.Mapping.Testing/    container-free mapper composition for tests
src/HostLoom.Caching/            two-tier cache kernel: contracts, in-process stores, serializer, TieredCache
src/HostLoom.Caching.DependencyInjection/ cache registration, validation, warmup, health checks
src/HostLoom.Caching.Testing/    container-free cache composition, recording and faulting stores
src/HostLoom.Caching.Pipelines/  cache and deduplication filters for generic pipelines
src/HostLoom.Locking/            distributed lock kernel: contracts, retry policy, in-process provider
src/HostLoom.Locking.DependencyInjection/ lock registration, validation, health checks
src/HostLoom.Locking.Testing/    container-free lock composition, scripted, recording, faulting providers
src/HostLoom.Locking.Pipelines/  distributed-lock filter for generic pipelines
src/HostLoom.RateLimiting/       token-bucket kernel, in-process store, and lease contracts
src/HostLoom.RateLimiting.DependencyInjection/ named limiter registration and readiness
src/HostLoom.AspNetCore.DataProtection/ ASP.NET Core keys in Redis with optional certificate encryption
src/HostLoom.AspNetCore.RateLimiting/ incoming MVC and Minimal API rate-limit policies
src/HostLoom.RateLimiting.HttpClient/ per-attempt outgoing HTTP handler and bounded waits
src/HostLoom.Generators/         dependency-free secure random strings, codes, tokens, and identifiers
src/HostLoom.Generators.Testing/ deterministic seeded/scripted random sources and a numeric test sequence
src/HostLoom.Valkey/             standalone Valkey cache, invalidation, locks, rate limits, and connection owner
src/HostLoom.Redis/              Redis store, invalidation, locks, rate limits, and owned connection
src/HostLoom.Pipelines/          transport-neutral middleware pipelines
  Contexts/                      pipe context and thread-safe typed payloads
  Filters/                       delegate, execute, conditional, concurrency, timeout, instrumented, terminal
  Pipes/                         composition, builder, composer
  Diagnostics/                   immutable pipeline probes, pipeline meter and activity source
src/HostLoom.Pipelines.DependencyInjection/ named-stage pipeline registration, runner, startup validation
src/HostLoom.Pipelines.Testing/  capture pipe, recording and fault filters, harnesses
src/HostLoom.Transport.InMemory/ deterministic in-process broker
src/HostLoom.Transport.RabbitMq/ request queues and exclusive reply queues
src/HostLoom.Transport.Kafka/    request/response topics with header correlation
src/HostLoom.AspNetCore.WebSockets/ raw Kestrel WebSocket RPC and subscriptions
src/HostLoom.AspNetCore.WebSockets.Testing/ TestServer gateway integration client
clients/hostloom-websocket-client/ dependency-free browser client for the JSON-v1 protocol
docs/                            tutorials, how-to guides, reference, and explanations
benchmarks/HostLoom.Benchmarks/    cache, lock, codec, and logging benchmarks
benchmarks/HostLoom.Mapping.Benchmarks/ object mapping comparisons and strategy measurements
benchmarks/HostLoom.Composition.Benchmarks/ phased runtime and incremental build measurements
benchmarks/HostLoom.Redis.Benchmarks/ real-Redis cache and lock comparisons
examples/HostLoom.Examples.Pipelines/ runnable pipeline tour: DI stages, manual and standalone composition
examples/HostLoom.Examples.CachingAot/ Native AOT sample for caching and locking
examples/HostLoom.Examples.LoggingAot/ self-checking Native AOT sample for logging
examples/HostLoom.Examples.MappingAot/ self-checking Native AOT sample for object mapping
examples/HostLoom.Examples.GeneratorsAot/ self-checking Native AOT sample for the generators
tests/HostLoom.Messaging.Tests/  pipeline, round-trip, behavior, and fault tests
src/HostLoom.Conformance/        packable store and transport contract suites for xUnit v3
tests/HostLoom.IntegrationTests/ RabbitMQ, Kafka, and Redis against real servers
tests/HostLoom.Analyzers.Tests/  compiler-level analyzer tests
```

## Roadmap toward a Spring-like framework

1. Harden messaging: delivery policies, retry/dead-letter behaviors,
   cross-process trace-context propagation, and source-generated contract
   manifests. The transactional outbox and the idempotent inbox exist; a
   database-backed outbox store is the application's, with the contract and
   the in-memory reference shipped.
2. Close the two topology gaps this README names: partition-affine Kafka reply
   routing, and a WebSocket fan-out backplane with replayable subscriptions.
3. Add starter packages and conditional auto-configuration over
   `Microsoft.Extensions.*`.
4. Add validation, transactions, persistence conventions, HTTP problem details,
   security, and observability starters.
5. Add a CLI/template and AOT-safe compile-time registration.

## Security

See the [security policy](SECURITY.md) for supported versions and private reporting.

## License

HostLoom is licensed under the [Apache License, Version 2.0](LICENSE).

Copyright (c) 2026 Aleksandr Pavlov.
