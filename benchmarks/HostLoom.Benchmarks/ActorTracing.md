# Local actor tracing overhead

For the subsequent change to producer context storage, see the
[snapshot sharing comparison](ActorTraceStorage.md).

With 16 catalog owners and yielding handlers, reusing the tracing state
machine reduced median managed bytes per completion by 44.7% when sampling
declined the turn and 23.0% when recording it. All offers completed in
these cases. See the [matched runs](#matched-runs-on-2026-12-12) for the
comparison. The experimental kernel's maximum throughput and external
collector costs remain unmeasured.

## Reproduce the comparison

Run from the repository root on an otherwise idle machine. Use a fresh
process for each run, without a profiler or another tracing listener.

```sh
dotnet build benchmarks/HostLoom.Benchmarks -c Release -p:RestoreLockedMode=true
dotnet run -c Release --project benchmarks/HostLoom.Benchmarks --no-build --no-restore -- --actor-tracing > tracing-a.csv
dotnet run -c Release --project benchmarks/HostLoom.Benchmarks --no-build --no-restore -- --actor-tracing > tracing-b.csv
```

The [catalog runner](ActorCatalogComparison.cs) sends the same 16-byte
observations as `--actor-catalog`. Four independent producers each start a
W3C activity and offer 64 messages per 2 ms timer tick for 80 waves. They
never wait for replies. Each trial offers 20,480 messages, distributed by
index across one or 16 owners with 64 mailbox positions each. A full
mailbox refuses an offer without retry. A handler adds the item count
synchronously or yields once before adding it.

The [tracing runner](ActorCatalogComparison.Tracing.cs) uses a fresh actor
system per trial. Each mode gets one unreported 80-wave warmup per case.
The 12 measured rounds run all six mode orders twice.

| Mode | Actor listener | Expected stopped spans |
| --- | --- | --- |
| Disabled | No listener on `HostLoom.Actors` | None |
| Declined | Sample every turn with `ActivitySamplingResult.None` | None |
| Recorded | Return `AllDataAndRecorded` and count stopped consumer spans in memory | One per completion |

The timed interval starts after owner initialization and listener setup.
It includes producer activity creation, timers, sends, listener callbacks,
and drain through system disposal. The in-memory sink counts spans without
retaining them. It performs no serialization or network I/O. Both listener
modes check for a parent and count sampling callbacks. Recording additionally
checks span kind, recording flag and error status. After drain the runner
checks counts and item totals against admissions and validates trace totals.
Any mismatch fails the run.

## Reusing the tracing state machine

### Allocation profile

A separate .NET runtime allocation profile covered five 80-wave trials
per case with 16 owners. An in-process `EventListener` sampled
`GCAllocationTick` object types and sizes from `Microsoft-Windows-DotNETRuntime`
at verbose level with the GC keyword. With a W3C producer and sampling
declined, the synchronous and yielding cases both showed 48-byte
`ActorTrace` objects. Yielding also showed a 128-byte handler state machine
with tracing on or off. Tracing added a 168-byte state machine for the
wrapper around that handler. These sizes apply to the catalog message and
reply types in this build. Sample counts do not measure total allocations.

The [trace wrapper](../../src/HostLoom.Actors/ActorTrace.cs) now uses
`PoolingAsyncValueTaskMethodBuilder` to reuse its state machine. The mailbox
awaits the result once. A direct call to the handler when sampling declined
failed the [alternating samples test](../../tests/HostLoom.Actors.Tests/ActorTraceTests.cs).
An `AsyncLocal` set synchronously by the handler reached the next sampling
callback. Keeping the asynchronous boundary preserves isolation. Pooling
can still allocate on a miss and does not remove producer context capture.

### Matched runs on 2026-12-12

The comparison used macOS 27.2.1 arm64, Apple M4 Max, 16 logical CPUs,
48 GiB RAM, SDK 11.0.100, .NET 10.0.14, workstation GC and default JIT
settings. The four unprofiled processes ran in this order.

1. [Original A](ActorTracingPool-2026-12-12-base-a.csv)
2. [Pooled A](ActorTracingPool-2026-12-12-pool-a.csv)
3. [Pooled B](ActorTracingPool-2026-12-12-pool-b.csv)
4. [Original B](ActorTracingPool-2026-12-12-base-b.csv)

To repeat the comparison, build the benchmark in Release at `305444e09d54`
and with the builder attribute on `ActorTrace.ReceiveAsync`. Keep separate
outputs. Use a temporary copy of the original benchmark directory and
select the matching `HostLoom.Actors.dll` and symbols before each
`dotnet HostLoom.Benchmarks.dll --actor-tracing` invocation. Skip the first
two comment lines when reading each CSV.

Each cell shows the original and pooled medians across 24 trials per
version. Delay runs from send to handler entry for admitted messages.
The p99 column is the median of trial p99s.

| Owners | Turn | Mode | B/completion | Completions/s | Refused % | p99 µs |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 16 | Yield | Disabled | 134.8 → 134.7 | 127,580 → 127,667 | 0.00 → 0.00 | 136.5 → 110.4 |
| 16 | Yield | Declined | 349.2 → 193.1 | 127,491 → 127,547 | 0.00 → 0.00 | 155.9 → 141.9 |
| 16 | Yield | Recorded | 677.1 → 521.1 | 127,548 → 127,387 | 0.00 → 0.00 | 267.8 → 171.7 |
| 16 | Sync | Disabled | 15.5 → 15.4 | 127,691 → 127,666 | 0.00 → 0.00 | 74.3 → 76.2 |
| 16 | Sync | Declined | 62.0 → 61.8 | 127,832 → 127,721 | 0.00 → 0.00 | 89.0 → 82.9 |
| 16 | Sync | Recorded | 387.4 → 387.5 | 127,639 → 127,631 | 0.00 → 0.00 | 126.1 → 113.4 |
| 1 | Yield | Disabled | 131.0 → 131.0 | 34,820 → 35,102 | 72.55 → 72.53 | 111.9 → 99.2 |
| 1 | Yield | Declined | 471.7 → 307.4 | 34,809 → 34,925 | 72.62 → 72.62 | 143.4 → 130.8 |
| 1 | Yield | Recorded | 802.8 → 637.8 | 34,652 → 34,481 | 72.81 → 73.01 | 156.5 → 167.8 |
| 1 | Sync | Disabled | 2.1 → 2.2 | 50,096 → 49,703 | 60.28 → 60.66 | 58.1 → 49.6 |
| 1 | Sync | Declined | 130.7 → 135.6 | 47,371 → 45,998 | 62.63 → 63.98 | 76.0 → 61.1 |
| 1 | Sync | Recorded | 478.5 → 481.2 | 41,469 → 40,544 | 67.53 → 68.09 | 85.6 → 75.6 |

With 16 yielding owners and sampling declined, the middle 50% of trials
went from 349.0–349.8 to 192.9–194.5 bytes per completion. The median
increment over disabled tracing fell from about 214 to 58 bytes. The
synchronous case still paid about 46 bytes per completion above disabled.
These are process-wide allocations, including the producers. Retained
pool memory was outside the measurement.

All 16-owner offers completed. The single-owner mailbox refused more
than half of offers, and allocation per completion includes the cost of
those refusals. The single-owner synchronous declined case saw 2.9% fewer
median completions/s and 1.35 percentage points more refusals. Timing also
varied with tracing disabled. For example, the middle half of 16-owner
yielding p99s spanned 124–254 µs before pooling and 62–132 µs after it
with no listener. These trials establish an allocation reduction on
yielding turns. Throughput and latency effects remain inconclusive.

Across 576 trials both versions reconciled admissions, executed turns and
item totals. The original recorded 1,288,249 spans and the pooled version
recorded 1,274,268. Each count matched completions in its recorded trials.
No declined trial emitted a span.

## Original results from 2026-12-12

[Run A](ActorTracing-2026-12-12-a.csv) and [run B](ActorTracing-2026-12-12-b.csv)
used the actor runtime at `f20ee2712dd0` with the benchmark sources linked
above. The machine was an Apple M4 Max with 16 logical CPUs and 48 GiB RAM,
running macOS 27.2.1 arm64, SDK 11.0.100 and .NET 10.0.14 in Release with
workstation GC and default JIT settings. Skip the two lines beginning with
`#` when reading each CSV.

The table reports independent medians over all 24 trials per row.
Parentheses show the middle 50% of trials using inclusive quartiles.
Each trial's p50 and p99 measure individual completed messages from just
before the send to handler entry, including admission, queueing and trace
startup. Refused messages have no latency sample. Allocations use
process-wide managed bytes over the timed interval, including producer
and refusal costs. Bytes per offer make those costs visible under overload.

| Owners | Turn | Mode | Offers/s | Completions/s | Refused % | p50 µs | p99 µs | B/completion | B/offer |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Sync | Disabled | 125,968 | 48,377 (34,403–51,182) | 56.32 | 11.0 | 49.8 (36.6–350.4) | 2.0 | 0.9 |
| 1 | Sync | Declined | 123,563 | 43,534 (37,901–48,094) | 59.80 | 15.8 | 102.6 (52.8–252.0) | 121.9 | 48.9 |
| 1 | Sync | Recorded | 121,316 | 39,290 (37,075–40,496) | 63.94 | 20.4 | 208.9 (73.8–1,377.8) | 464.3 | 167.2 |
| 1 | Yield | Disabled | 127,661 | 34,707 (34,466–35,351) | 72.59 | 25.2 | 67.6 (64.0–80.4) | 131.1 | 35.9 |
| 1 | Yield | Declined | 127,680 | 34,433 (34,028–35,066) | 72.74 | 30.0 | 96.2 (80.2–175.1) | 472.0 | 128.9 |
| 1 | Yield | Recorded | 127,736 | 34,051 (33,668–34,182) | 73.25 | 33.3 | 103.8 (91.2–272.1) | 805.2 | 215.4 |
| 16 | Sync | Disabled | 127,836 | 127,836 (127,662–128,038) | 0.00 | 11.1 | 47.1 (43.8–48.9) | 14.6 | 14.6 |
| 16 | Sync | Declined | 127,797 | 127,797 (127,468–127,939) | 0.00 | 13.6 | 51.9 (47.6–54.0) | 61.8 | 61.8 |
| 16 | Sync | Recorded | 127,760 | 127,760 (127,651–127,941) | 0.00 | 18.7 | 62.4 (56.8–67.7) | 387.1 | 387.1 |
| 16 | Yield | Disabled | 127,667 | 127,667 (127,466–127,791) | 0.00 | 28.9 | 61.2 (57.5–66.3) | 134.7 | 134.7 |
| 16 | Yield | Declined | 127,723 | 127,723 (127,497–127,932) | 0.00 | 33.3 | 69.3 (64.4–86.5) | 349.2 | 349.2 |
| 16 | Yield | Recorded | 127,558 | 127,558 (127,328–127,695) | 0.00 | 38.8 | 98.8 (75.2–405.4) | 677.3 | 677.3 |

Across 288 measured trials, 5,898,240 offers produced 3,946,878 completions
and 1,951,362 refusals. The listener saw 2,613,613 sampling requests.
All 1,295,031 recorded-mode completions produced a stopped span. The
declined mode produced none.

- **Sixteen owners.** Recording raised median p99 delay from 47.1 to
  62.4 µs for synchronous turns (32%) and from 61.2 to 98.8 µs for yielding
  turns (61%). The yielding tail varied substantially. Allocation readings
  were steadier. For yielding turns, the two runs' recorded medians were
  677.5 and 676.9 bytes per completion.
- **One owner.** Bursts exceeded the mailbox capacity in every mode.
  Background compilation and indexing coincided with irregular timer
  delivery early in run A. For synchronous turns with tracing disabled,
  median offers/s were 72,648 in A and 127,715 in B. Recorded throughput
  relative to disabled changed direction between runs (+8.6% and −22.6%).
  The isolated throughput cost for this case is inconclusive. Both runs
  are included above. With yielding turns the combined median completion
  rate fell 1.9% and refusals rose 0.66 percentage points when recording.

For a service that samples few traces, include the declined mode in
allocation measurements. The [trace implementation](../../src/HostLoom.Actors/ActorTrace.cs)
captures a parent before admission and evaluates sampling at turn start.
The table measures their combined cost with the rest of the workload.
The [allocation profile](#allocation-profile) above separates the main object types.
