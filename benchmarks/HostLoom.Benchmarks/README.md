# HostLoom benchmarks

BenchmarkDotNet suites for caching, distributed locking, WebSocket envelope codecs, and logging.
Run them from the repository root on an otherwise idle machine.

## In-memory rate-limit partitions

Run `dotnet run -c Release --project benchmarks/HostLoom.Benchmarks -- --rate-limit-churn`
to compare uncapped and capped stores. The [individual trials](RateLimitChurn.csv) also
include a separate build of the original kernel at `c10af35` using the uncapped workload
with the new constructor and capacity metadata checks removed.

One closed-loop caller preloads 50,000 partitions, then attempts 100,000 distinct new keys.
With time frozen the capped store refuses all new keys and the uncapped stores admit them.
With rolling expiry, time advances 2 ms per key and a spent bucket expires after 100 seconds.
One key expires per attempt, so all implementations admit every key at 50,000 live partitions.
The uncapped periodic sweep can retain expired entries between sweeps.

| Workload | Store | Final live keys | B/attempt | p95 (ns) | p99 (ns) |
| --- | --- | ---: | ---: | ---: | ---: |
| Frozen | Original | 150,000 | 484.8 | 250 | 375 |
| Frozen | Uncapped | 150,000 | 484.8 | 291 | 375 |
| Frozen | Capped | 50,000 | 440 | 250 | 375 |
| Rolling | Original | 50,000 | 416 | 209 | 375 |
| Rolling | Uncapped | 50,000 | 416 | 250 | 375 |
| Rolling | Capped | 50,000 | 472 | 459 | 625 |

These are medians across five trials after one warm-up per case on an Apple M4 Max,
macOS 27.3 arm64, .NET 10.0.14, Release, workstation GC and default JIT settings.
Latency samples cover individual `AcquirePartitionAsync` calls through lease construction.
Allocation uses the caller thread counter over the loop. Input keys are precomputed.
The harness checks admissions, refusal reasons and final counts outside the timed calls.
The ordered index costs 56 additional bytes per rolling admission here. Frozen refusals
and successful insertions do different work. These local measurements exclude contention,
network calls and HTTP processing.

## Local catalog actors

Run `dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --actor-catalog` to compare the local actor prototype with a private bounded channel. Four producers each offer bursts of 64 observations every 2 ms. Each owner has capacity 64. The payload is a 16-byte value holding an index, an item count and a timestamp. Handlers either complete synchronously or suspend once with `Task.Yield()`. Each case warms up for eight waves and measures three trials of 80 waves, alternating implementation order. The runner checks the number of processed observations and the catalog item total against admitted work after drain.

A local Apple M4 Max run on macOS arm64 with .NET 10.0.15 and workstation GC produced these medians. Each measured trial offered 20,480 messages in about 160 ms. Delay is sampled per admitted observation from immediately before sending to the start of the handler. The p99 column is the median of the three trial p99s.

| Owners | Turns | Actor completions/s | Channel completions/s | Actor / channel rejected | Actor / channel p99 delay |
|---:|---|---:|---:|---:|---:|
| 1 | Synchronous | 44,979 | 41,349 | 64.18% / 67.58% | 227 / 81 µs |
| 1 | Suspended | 37,799 | 35,836 | 70.38% / 71.94% | 315 / 130 µs |
| 16 | Synchronous | 127,121 | 127,902 | 0% / 0% | 88 / 79 µs |
| 16 | Suspended | 127,459 | 127,833 | 0% / 0% | 175 / 125 µs |

The runner also reports actual offered rate, p50 delay, process-wide managed allocations per completion and an approximate retained-memory delta for 1,024 idle owners. Rates include the producer timers and final drain. The single-owner latency distribution covers only the admitted fraction. The 16-owner rows reached the offered rate, so their maximum throughput remains unmeasured.

### Startup and idle memory

The [startup benchmark](ActorStartup.md) measures system construction,
spawning and the first reply separately in fresh Release processes. It
reports live managed bytes and process working set after every actor has
answered once, then verifies shutdown. [Raw trials](ActorStartup-2026-12-13.csv)

### Steady-state request latency

The [ask benchmark](ActorAsk.md) compares one, eight and 32 closed-loop
callers against one or eight actors. It reports successful reply rates,
individual request latency percentiles, process-wide managed allocations
and full-mailbox refusals. [Run A](ActorAsk-2026-12-13-a.csv) ·
[Run B](ActorAsk-2026-12-13-b.csv)

### Sustained sends

The [unpaced tell benchmark](ActorTell.md) varies producer count, actor
count and mailbox capacity. It tracks offers, admissions, refusals and
completed turns. Completion throughput includes the final drain. Run it
with `dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --actor-tell`.

### Single-mailbox overload and recovery

The [fixed arrival schedule](ActorOverload.md) raises the target rate
from 20,000 to 4,000,000 messages/s and returns to 20,000. It separates
missed send times from full-mailbox refusals and measures queue delay,
gaps between completions and recovery. Run it with
`dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --actor-overload`.

The [single-mailbox contention profile](../actor-contention/README.md)
compares one and eight producers at matched offer rates. It builds two
isolated copies of the actor kernel to measure the cost of timing lock
entry and reader scheduling.
The [ownership study](../actor-contention/ownership/README.md) uses the
macOS thread CPU clock to estimate how much of a long lock entry the
reader spends off CPU while producers accept or refuse sends.
The [producer yield comparison](../actor-contention/yield/README.md)
measures what happens to completed sends and reader pauses when a
producer calls `Thread.Yield()` once after `Full` without retrying.
The [handler entry study](../actor-contention/yield/Delay.md) reports
p50, p99 and p99.9 from scheduled send to handler entry for admitted
messages and checks how often shorter pauses coincide with lower delay.
The [timely entry comparison](../actor-contention/yield/Timely.md)
counts every scheduled send, separating late entries, missed arrivals
and full-mailbox refusals across nine time cutoffs.

### Independent actors under load

The [isolation replay](../actor-contention/isolation/README.md) measures
one low-rate actor alone, beside a burst on a second mailbox and beside
the same burst with a slow asynchronous turn. It reports scheduled
sends, admissions, refusals, missed sends and handler entry delay by
actor and phase.

### Serial worker monitor

The [offline replay](../worker-monitor/README.md) shows how a slow
notification delays later workers in a registry scan. It validates
snapshot changes and reports time to notification completion from both
poll start and worker observation. The [per-worker dispatch tests](../worker-monitor/README.md#bounded-per-worker-dispatch)
compare local actors with bounded channels on the same source schedule.
They check progress under a held send, queue refusal and shutdown drain.
The [failure checks](../worker-monitor/README.md#notification-failures-and-handler-faults)
show how a handler fault affects queued updates and subsequent admission.
The [replacement checks](../worker-monitor/README.md#replacing-a-failed-worker)
cover a discarded snapshot that stays current and one overtaken by a newer version.
The [removal checks](../worker-monitor/README.md#removal-and-return-during-recovery)
distinguish an interrupted scan from confirmed absence and verify a return
with the same snapshot.
The [drain checks](../worker-monitor/README.md#return-while-a-worker-is-draining)
cover a worker returning while its previous instance still has queued work.
The [failed drain cases](../worker-monitor/README.md#fault-during-worker-drain)
check that the scanner can resume with fresh data without repeating a send
whose outcome is uncertain.

### Turn tracing

Run `dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --actor-tracing`
to compare the same catalog bursts with no actor listener, all samples
declined and all turns recorded. Every mode starts a W3C activity on each
producer. The runner checks span counts against completed turns after drain.
[Tracing measurements and raw trials](ActorTracing.md)

Run `dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --actor-trace-storage`
to measure send allocations and retained queue memory with shared or
distinct producer contexts. This command forces garbage collection.
[Full mailbox comparison and traffic results](ActorTraceStorage.md)

## Regional catalog refresh

The refresh pilot compares a per-region actor with a per-region semaphore on the same asynchronous file reads. It covers overlapping callers, source failures, and reading the published version after a timeout. [Workload, results and example](CatalogRefreshPilot.md)

The capacity replay schedules arrivals from a CSV trace and compares mailbox sizes with the semaphore baseline. [Replay instructions and measured results](CatalogCapacityReplay.md)

For cross-host ownership, a separate Docker fixture compares Orleans and Akka.NET during a peer partition. [Cross-host actor recovery trial](../actor-cluster/README.md)

## Inbox actor pilot

The inbox pilot compares the shipped in-memory delivery-claim store with an actor-owned claim dictionary. It exercises redelivery, cancellation, expiry, overload and shutdown. [Workload, measurements and adoption decision](ActorInboxPilot.md)

## Caching and locking

The process-local comparison covers an L1 hit and a real 100-caller miss stampede for HostLoom,
Microsoft `HybridCache`, and FusionCache:

```text
dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --filter "*CacheLibrary*"
```

The HostLoom-only tracked suite covers an L1 hit, an in-memory serialized L2 hit, a 100-caller
miss, a 100-key bulk read, and in-memory lock acquire/release and execute-with-lock:

```text
dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --filter "HostLoom.Benchmarks.CachingBenchmarks.*" "HostLoom.Benchmarks.LockingBenchmarks.*"
```

Observation-only suites measure warm default versus keyed cache/lock resolution and absolute
versus opted-in sliding Microsoft-adapter operations. The adapter workload uses a 64-byte payload
and the in-memory distributed store, with setup and first resolution outside timing. Instrumented
setup verifies that absolute reads perform one `get`, sliding reads one `get` plus one conditional
`refresh`, absolute writes one `set`, and sliding writes one `set` plus one legacy-entry `remove`.
Benchmark timing disables the counters while retaining the
same store decorator. These suites are outside the committed regression baseline:

```text
dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --job Short --inProcess --exporters json --artifacts artifacts/locking-caching-performance --filter "*ProfileResolutionBenchmarks*" "*DistributedCacheAdapterBenchmarks*"
```

On 2026-10-29, BenchmarkDotNet 0.15.8 measured all eight cases on an Apple M4 Max with the .NET
10.0.403 SDK and 10.0.14 runtime on macOS arm64. `Error` is half of the 99.9% confidence interval
from the three-iteration `ShortRun`; these small samples are observations, not capacity estimates.

| Case | Mean | Error | Allocated |
| --- | ---: | ---: | ---: |
| Default cache resolution | 5.827 ns | 0.0839 ns | 0 B |
| Named cache resolution | 8.274 ns | 1.5648 ns | 0 B |
| Default lock resolution | 5.959 ns | 0.3106 ns | 0 B |
| Named lock resolution | 9.134 ns | 0.5928 ns | 0 B |
| Absolute adapter read | 117.00 ns | 1.525 ns | 248 B |
| Sliding adapter read | 222.42 ns | 4.800 ns | 384 B |
| Absolute adapter write | 62.30 ns | 2.402 ns | 216 B |
| Sliding adapter write | 349.89 ns | 16.829 ns | 536 B |

The full reports are under `artifacts/locking-caching-performance/results/`. These in-memory
results exclude Redis or Valkey commands, serialization of application values, and network work.
No numeric acceptance budget exists for these suites, so they are neither a performance pass nor
a replacement for the committed regression baseline.

The Redis project measures warmed L2 hits for HostLoom, `HybridCache`, and FusionCache, plus
uncontended acquire/release for HostLoom and Medallion `DistributedLock.Redis`. It defaults to
`localhost:6379`; set `HOSTLOOM_BENCHMARK_REDIS` to a StackExchange.Redis configuration string for
another endpoint. The project verifies Redis with `PING` and fails setup when it is unavailable.

```text
dotnet run --project benchmarks/HostLoom.Redis.Benchmarks -c Release -- --filter "*"
```

For cache comparisons, each library uses System.Text.Json and the corresponding local tier is
disabled in the Redis suite. The process-local suite leaves each library's shipped L1 and
single-flight implementation in place. For locking, both libraries share one multiplexer and the
same uncontended key lifecycle. HostLoom automatic extension is disabled; Medallion keeps its
normal lease-loss behavior, so the benchmark measures the public production paths rather than
internal Redis primitives.

`HybridCache`, FusionCache, and `DistributedLock.Redis` are benchmark-only dependencies. Both
benchmark projects are non-packable, and no project under `src/` references a comparison library.

### Regression gate

The committed cache/lock baseline is intentionally separate from cross-library and Redis results:
only deterministic in-process HostLoom scenarios gate changes. Run the fixed BenchmarkDotNet
`ShortRun` and enforce the 10% ceiling for both mean time and allocated bytes with:

```text
just benchmark-cache-lock-check
```

The checker rejects missing/added cases, a different BenchmarkDotNet job, or a different CPU,
architecture, runtime, or BenchmarkDotNet version. That prevents results from incomparable
machines from silently replacing a performance signal. After an intentional performance change,
rerun on the baseline machine and review the diff produced by:

```text
just benchmark-cache-lock-update
```

The JSON reports under `BenchmarkDotNet.Artifacts/` are transient. The compact reviewed baseline
under `benchmarks/baselines/` is the historical result committed to the repository.

## WebSocket protocols

```text
dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --filter "*WebSocketProtocol*"
```

The encode and decode suites compare JSON, MessagePack, and protobuf-net for zero-byte, 256-byte,
and 4 KiB application payloads. `MemoryDiagnoser` reports managed allocations alongside throughput.

### Bounded fan-out regression gate

The fan-out suite publishes one already-serialized 256-byte application payload to 1, 100, and 500
ready topic subscribers using `hostloom.json.v1`. Each subscriber performs the stream-specific
envelope encode, consumes one credit, and writes to its own one-frame, 64 KiB bounded outbound
queue. The ready writer immediately drains the frame and restores credit. Each measured invocation
runs 256 publish-and-drain cycles and BenchmarkDotNet normalizes the result per published event,
which reduces noise without allowing the bounded queue to accumulate work.

Run the fixed `ShortRun` and enforce the 10% ceiling for mean time and allocated bytes with:

```text
just benchmark-websocket-fanout-check
```

The checker also rejects any measured exception rate; caught exceptions are still hot-path work and
must not disappear inside aggregate timing or allocation columns.

After an intentional performance change, rerun on the baseline machine and review the update:

```text
just benchmark-websocket-fanout-update
```

The environment guard rejects results from a different CPU, architecture, runtime, BenchmarkDotNet
version, or job. This is an in-process ready-writer regression signal: it includes bounded queue
enqueue, dequeue, and credit restoration but excludes socket I/O, browser processing, network
latency, reconnects, and multi-node broker delivery. It therefore does not establish the
real-socket p99 capacity target by itself.

## Mapping

Mapping comparisons and strategy suites have their own
[benchmark project and guide](../HostLoom.Mapping.Benchmarks/README.md).

## Logging

```text
dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --filter "*Logging*"
```

`LoggingBenchmarks` measures HostLoom's own paths, including the formatter-only background
half. Two suites compare HostLoom with Serilog as an application reaches both, through
`Microsoft.Extensions.Logging.ILogger` and a `LoggerFactory`:

- `LoggingSerilogComparisonBenchmarks` times one call per shape (two scalars, a destructured
  contract, a masked DTO, eleven enriched properties, a scope, an exception, a collection hole,
  a disabled level). Serilog runs with Serilog.Extensions.Logging, `CompactJsonFormatter`,
  Destructurama attribute masking, and a sink that does per event what Serilog.Sinks.Console does
  with a formatter configured; a second Serilog variant sits behind Serilog.Sinks.Async. HostLoom
  runs with `ClefLogFormatter` and `QueueFullPolicy.Block`, and cleanup fails if it dropped a
  record, so no timing counts discarded work. Sinks discard their output: stdout I/O is excluded.
  The timings cover the calling thread only; the allocation columns count every thread.
- `LoggingSerilogThroughputBenchmarks` has 1 or 8 threads log 2,000 records each and ends an
  operation only when the sink has received all of them, so background formatting and contention
  are inside the timing. Its results are per 2,000 records per thread: divide by `Threads` for a
  per-record figure.

BenchmarkDotNet refuses to generate its build when another `HostLoom.Benchmarks.csproj` exists
below the repository root, as it does in a local `artifacts/` source snapshot. Add `--inProcess`
to measure inside the already-built Release binary instead.

## Dry runs

For a quick build-and-discovery smoke run rather than statistically meaningful results:

```text
dotnet run --project benchmarks/HostLoom.Benchmarks -c Release -- --job Dry --filter "*Logging*"
```

For the Redis smoke run, use the Redis benchmark project and the same `--job Dry` option. A
reachable real Redis endpoint is still required.

A dry job runs one cold-start iteration per benchmark, so its timings are dominated by JIT and are
not comparable. The allocation columns are still meaningful.

Do not treat a dry run, virtualized CI result, or one developer machine as a capacity claim. Run the
full job on deployment-like hardware and benchmark complete sessions separately before choosing
production connection and queue limits.

## Composition startup and compiler measurements

The separate [composition executable](../HostLoom.Composition.Benchmarks/README.md) measures first
calls, isolated runtime phases, optional ledger work and incremental/clean compiler costs. Its
reviewed baseline and gate are independent of these BenchmarkDotNet suites.
