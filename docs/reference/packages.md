# Packages

Runtime packages target .NET 10; the compiler-hosted analyzer targets
`netstandard2.0`. All packages are versioned together — the release
workflow derives the version from the git tag, and the latest release is
recorded in `CHANGELOG.md`.

| Package | Purpose |
| --- | --- |
| `HostLoom.Conformance` | xUnit v3 provider contract suites. See [Verify a custom inbox or outbox store](../how-to/implement-a-store.md). |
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
| `HostLoom.Composition` | Explicit DI plans, passive reports and compile-time registration generator |
| `HostLoom.Composition.Testing` | Container-free composition equivalence, ordering and provenance assertions |
| `HostLoom.Diagnostics` | Composition ledger and startup report of registration decisions |
| `HostLoom.Mapping` | Explicit, compile-time-safe, AOT-friendly object mapping |
| `HostLoom.Mapping.DependencyInjection` | Scoped mapper dispatch and explicit map registration |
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
| `HostLoom.Valkey` | Standalone Valkey cache, explicit invalidation, coordination locks, token-bucket rate limits, and health probes over ValkeyDotNet |
| `HostLoom.Redis` | Redis cache store, invalidation channel, lock provider, token-bucket rate limits, and health probes over shared connections |
| `HostLoom.Analyzers` | Compile-time checks for asynchronous, DI, mapping, and caching usage |

Install only the runtime and transport the application needs:

```text
dotnet add package HostLoom.Transport.RabbitMq
```

The analyzer package is optional and has no runtime dependency:

```text
dotnet add package HostLoom.Analyzers
```

## Browser package

The repository contains the separately versioned ESM package
[`@hostloom/websocket-client`](https://github.com/kidoz/hostloom/tree/main/clients/hostloom-websocket-client).
It provides dependency-free TypeScript types, validation, and encoding for `hostloom.json.v1`, plus
Base64 UTF-8 JSON payload helpers. Its injectable connection core validates subprotocol and welcome
negotiation, exposes connection-state and server-frame observers, sends validated client frames,
and supports explicit close plus opt-in jittered exponential reconnect. Its request API allocates
stream identifiers, correlates responses and typed remote faults, enforces the welcome-advertised
concurrency limit, maps `AbortSignal` to a cancel frame, and never replays a request. Its
subscription API waits for gateway confirmation, automatically replenishes credit at a configurable
low watermark after an event listener attaches, maps cancellation to `unsubscribe`, and
resubscribes retained logical handles after a replacement welcome. Close code `1008` retries only
after the configured credential-refresh callback succeeds. The package uses an independent
`websocket-client-vX.Y.Z` release stream. Its GitHub workflow verifies and uploads the immutable
tarball before publishing it from the protected `npm` environment through npm trusted publishing;
only the first publication requires a temporary bootstrap token because npm cannot attach an OIDC
publisher to a package that does not yet exist.

The package's conformance tests consume the schema and exact fixtures from
`HostLoom.AspNetCore.WebSockets` instead of copying the wire contract.

## Dependency edges

- [`HostLoom.Composition`](composition.md) provides the explicit plan runtime and depends only on
  `Microsoft.Extensions.DependencyInjection.Abstractions`. It does not reference diagnostics,
  hosting or the messaging core. Its NuGet bundles the generator as a compiler-only analyzer asset
  and supplies project-directory build props. `HostLoom.Composition.Testing` optionally depends on
  that package alone and adds container-free assertions, without a test framework dependency.

- `HostLoom` depends on `HostLoom.Pipelines`; each transport depends on
  `HostLoom`.
- `HostLoom.Pipelines.DependencyInjection` depends on `HostLoom.Pipelines`;
  `HostLoom.Pipelines.Testing` depends on both.
- `HostLoom.Diagnostics`, `HostLoom.Logging`, and the `HostLoom.Mapping.*`
  trio are independent of the messaging core and usable on their own.
- `HostLoom.Caching` and `HostLoom.Locking` are kernels that reference only
  `Microsoft.Extensions.Logging.Abstractions` and compose without a container;
  each `*.DependencyInjection` package depends on its kernel plus the
  Microsoft dependency-injection, options, hosting, and health-check
  abstractions. None of the four references the messaging core,
  `HostLoom.Pipelines`, or `HostLoom.Diagnostics`, and the two kernels never
  reference each other.
- `HostLoom.Caching.Testing` and `HostLoom.Locking.Testing` depend on their
  kernel only, as `HostLoom.Mapping.Testing` does.
- `HostLoom.Scheduling` is a kernel with the same single reference as caching
  and locking; `HostLoom.Scheduling.DependencyInjection` adds the Microsoft
  dependency-injection, options, and hosting abstractions;
  `HostLoom.Scheduling.Testing` depends on the kernel only.
  `HostLoom.Scheduling.Locking` depends on `HostLoom.Locking`,
  `HostLoom.Scheduling`, and `HostLoom.Scheduling.DependencyInjection`, as
  `HostLoom.Redis` depends on `DependencyInjection` packages for its `Use*`
  extension; the scheduling and locking kernels never reference each other.
- `HostLoom.Leadership` references `HostLoom.Locking`, a kernel-to-kernel
  edge, because leadership is a use of a lock rather than a peer of it;
  `HostLoom.Leadership.DependencyInjection` adds the Microsoft dependency-injection,
  options, and hosting abstractions; `HostLoom.Leadership.Testing` depends on the
  kernel only. `HostLoom.Scheduling.Leadership` depends on `HostLoom.Leadership`,
  `HostLoom.Scheduling`, and `HostLoom.Scheduling.DependencyInjection`.
- `HostLoom.NodeLeasing` references `HostLoom.Locking`, the second
  kernel-to-kernel edge, for the same reason: leasing an ID is a use of a lock.
  `HostLoom.NodeLeasing.DependencyInjection` adds the Microsoft
  dependency-injection, options, and hosting abstractions;
  `HostLoom.NodeLeasing.Testing` depends on the kernel only.
- `HostLoom.Caching.Pipelines` depends on `HostLoom.Pipelines` and
  `HostLoom.Caching`; `HostLoom.Locking.Pipelines` on `HostLoom.Pipelines`
  and `HostLoom.Locking`. Neither references a `DependencyInjection` package
  or the messaging core.
- [`HostLoom.AspNetCore.DataProtection`](../how-to/share-data-protection-keys.md) uses `HostLoom.Redis` and Microsoft's StackExchange.Redis Data Protection repository. The web application can supply a certificate for key encryption at rest.
- [`HostLoom.RateLimiting`](rate-limiting.md) depends on
  `System.Threading.RateLimiting` and logging abstractions, with no container or backend SDK.
  `HostLoom.RateLimiting.DependencyInjection` adds registration, options, and health checks;
  `HostLoom.RateLimiting.HttpClient` depends on the kernel and `Microsoft.Extensions.Http`.
  `HostLoom.AspNetCore.RateLimiting` references the rate-limiting DI package and the ASP.NET Core shared framework.
- [`HostLoom.Generators`](generators.md) is dependency-free (pure BCL) and independent of the
  messaging core; `HostLoom.Generators.Testing` depends on it alone and adds the deterministic
  `IRandomSource` fakes, without a test framework dependency.
- `HostLoom.Valkey` depends on the caching, locking, and rate-limiting `DependencyInjection`
  packages and `ValkeyDotNet` 1.2.0. SDK types stay in this adapter. Its Native AOT sample executes
  serialized L2, leases, token-bucket limits, and explicit invalidation against a real standalone
  server.
- `HostLoom.Redis` depends on the caching, locking, and rate-limiting `DependencyInjection`
  packages for its `UseRedis` extensions, and on `StackExchange.Redis`; its stores, channel,
  providers, and rate-limit store keep public constructors, so they compose without a container as
  the kernels do.

## AOT compatibility

`HostLoom.Diagnostics`, `HostLoom.Composition`, `HostLoom.Composition.Testing`, `HostLoom.Mapping`,
`HostLoom.Mapping.DependencyInjection`, `HostLoom.Mapping.Testing`,
`HostLoom.Caching`, `HostLoom.Caching.DependencyInjection`,
`HostLoom.Caching.Testing`, `HostLoom.Caching.Pipelines`, `HostLoom.Locking`,
`HostLoom.Locking.DependencyInjection`, `HostLoom.Locking.Testing`,
`HostLoom.Locking.Pipelines`, `HostLoom.RateLimiting`,
`HostLoom.RateLimiting.DependencyInjection`, `HostLoom.Scheduling`,
`HostLoom.Scheduling.DependencyInjection`, `HostLoom.Scheduling.Locking`,
`HostLoom.Scheduling.Testing`, `HostLoom.Scheduling.Leadership`, `HostLoom.Leadership`,
`HostLoom.Leadership.DependencyInjection`, `HostLoom.Leadership.Testing`,
`HostLoom.NodeLeasing`, `HostLoom.NodeLeasing.DependencyInjection`,
`HostLoom.NodeLeasing.Testing`, and
`HostLoom.Logging` enable the .NET SDK Native AOT and trimming analyzers
(`IsAotCompatible=true`), as do `HostLoom.Generators`, `HostLoom.Generators.Testing`,
and `HostLoom.Valkey`.
`examples/HostLoom.Examples.CachingAot` publishes with `PublishAot=true`
and exercises named cache/lock profiles, a serialized cache round trip through a source-generated
`JsonSerializerContext`, and opted-in sliding renewal and inactivity expiry, so the caching and
locking packages are verified under Native AOT rather than only analyzed. The Valkey sample also
executes named composition, serialized L2, a real conditional sliding renewal, leases,
token-bucket rate limits through named and container-free composition, and explicit invalidation
against a standalone server.
`examples/HostLoom.Examples.GeneratorsAot` does the same for the generators:
it constructs the generator kernels directly in the native binary and checks their outputs.
The generator package has no dependency-injection adapter.
`examples/HostLoom.Examples.LoggingAot` does the same for logging: it binds options from
configuration, destructures preserved and masked types, and exits non-zero when its output
differs. Destructuring reads members by reflection, so a native app preserves the types it
writes with `{@...}` through `DestructuringOptions.Preserve<T>()`. `HostLoom.Redis` does not claim
`IsAotCompatible`: StackExchange.Redis is not annotated for trimming, and the
package states that rather than asserting a compatibility it cannot verify.

## Toolchain

| Item | Value |
| --- | --- |
| Target framework | `net10.0` (analyzers: `netstandard2.0`) |
| Language version | C# 14 |
| SDK pin | 11.0.100 (pinned in `global.json`) |
| License | [Apache-2.0](https://github.com/kidoz/hostloom/blob/main/LICENSE) |

The routine .NET pull-request/main workflow and release workflow publish and execute all six
native samples: caching, logging, mapping, generators, composition, and standalone Valkey.
The release workflow additionally executes the packed composition verifier's native mode.
These samples cover their declared paths; packages with only `IsAotCompatible` analysis do
not gain executed native coverage by association. The messaging kernel and Redis adapter
make no general Native AOT claim.

## Release boundaries

`HostLoom.Core.slnf` builds and tests the released package families and their supporting
projects. `HostLoom.Experimental.slnf` tests the opt-in prototypes separately. The
[local actors](https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Actors) are
process-local and non-packable. Actor identity and state last only within one process.
Neither experimental family claims Native AOT support.

After packing, CI and release builds run
`python3 scripts/check-package-boundaries.py --packages artifacts/packages`. The check
requires every source project to belong to one group, verifies core project references,
and checks the package set, dependencies and included assemblies for experimental code.

## Experimental DataGrid

The `HostLoom.DataGrid*` projects are non-packable prototypes and are excluded from the NuGet
inventory above. Bootstrap a fixed group of one, two, or three voters. The corresponding
majorities for elections, writes, and strong reads are one, two, and two. Only the three-voter
group can continue serving requests after losing one voter. See the
[kernel source guide](https://github.com/kidoz/hostloom/tree/main/src/HostLoom.DataGrid) for configuration and recovery boundaries.
Their public runtime, storage, transport, and client contracts are documented
in the [runtime source guide](https://github.com/kidoz/hostloom/tree/main/src/HostLoom.DataGrid.Runtime).
The [resource inventory](https://github.com/kidoz/hostloom/blob/main/src/HostLoom.DataGrid.Runtime/RESOURCE_LIMITS.md)
distinguishes queued, executing, and retained ownership; logical byte quotas are not heap limits.
The [experimental cache store](https://github.com/kidoz/hostloom/tree/main/src/HostLoom.DataGrid.Caching)
can be used with an explicit cache profile. The opt-in local tier follows committed key changes
when the client has the map's observation grant. Workload acceptance and production packaging
still require feasibility evidence and explicit targets.
