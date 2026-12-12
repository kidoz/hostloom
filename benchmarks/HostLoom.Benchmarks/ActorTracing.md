# Local actor tracing overhead

With 16 catalog owners, all three modes completed every offer at roughly
128,000 messages/s. Recording spans increased median managed allocations
by about 373 bytes per synchronous completion and 543 bytes per yielding
completion. Even when the listener declined every sample, the increases
were about 47 and 215 bytes respectively. These observations apply to the
experimental local actor kernel at the offered rate. Maximum throughput
and external collector costs remain unmeasured.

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

## Results from 2026-12-12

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
Separating those costs requires a focused allocation profile.
