# Steady-state local actor requests

With 32 callers and mailbox capacity 64, distributing requests across
eight independent actors raised median throughput from 885,759 to
1,648,946 replies/s. Median request latency fell from 32.31 to 7.94 µs.
The tail behaved differently. The median trial p99 was 98.69 µs for one
actor and 119.71 µs for eight. The p99 ranges overlapped and the ordering
reversed between processes. These runs show no consistent p99 advantage
for either configuration.

The one-message mailbox illustrates why refusal counts matter. With one
actor and 32 callers, the median trial refused **97.94%** of attempts.
The 2.06 µs p50 describes only the calls that got replies. A caller that
needs every request to succeed should measure its own admission policy
and workload before choosing a mailbox capacity.

## Measurements on 2026-12-13

[Process A](ActorAsk-2026-12-13-a.csv) and [process B](ActorAsk-2026-12-13-b.csv)
ran consecutively on an Apple M4 Max with 16 logical CPUs and 48 GiB RAM,
macOS 27.2.1 ARM64, SDK 11.0.100 and .NET 10.0.14. Both used workstation
GC and default JIT and tiering settings. The actor kernel was unchanged
from `3bc442abe908`. There was no hosting adapter, I/O in the handler,
telemetry listener or external service.

Each value below is the median of 16 trial values across both processes.
The p50, p95 and p99 columns summarize per-trial percentiles. All trials
are included. The two processes made 33,554,432 measured attempts.
There were 27,514,580 verified replies and 6,039,852 full-mailbox refusals.
There were no stopped sends, timeouts, handler faults or incomplete drains.

### Mailbox capacity 64

All 25,165,824 requests received replies. Even 32 callers could not
fill a mailbox of 64 with one request outstanding per caller. Bytes per
attempt and bytes per reply are identical here.

| Actors | Callers | Replies/s | p50 µs | p95 µs | p99 µs | Bytes/reply |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 578,732 | 1.52 | 3.00 | 3.73 | 557.99 |
| 8 | 1 | 559,777 | 1.60 | 3.00 | 3.54 | 559.96 |
| 1 | 8 | 897,820 | 7.96 | 13.21 | 25.27 | 472.79 |
| 8 | 8 | 1,454,450 | 3.62 | 11.31 | 40.44 | 515.84 |
| 1 | 32 | 885,759 | 32.31 | 58.42 | 98.69 | 472.28 |
| 8 | 32 | 1,648,946 | 7.94 | 66.10 | 119.71 | 496.29 |

With 32 callers, throughput ranged from 584,274 to 1,019,203 replies/s
for one actor and 1,285,823 to 1,871,360 for eight. Trial p99 ranged
from 67.67 to 230.08 µs for one actor and 97.50 to 159.58 µs for eight.
Splitting work across actors requires independent state. This comparison
does not justify splitting a single ordering boundary.

### Mailbox capacity 1

| Actors | Callers | Replies/s | p50 µs | p95 µs | p99 µs | Bytes/attempt | Bytes/reply | Full % |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 32 | 6,471 | 2.06 | 760.00 | 2,802.38 | 488.56 | 23,813.18 | 97.94 |
| 8 | 32 | 392,198 | 0.75 | 10.90 | 268.69 | 519.56 | 1,104.68 | 52.76 |

The single actor returned 88,354 replies and refused 4,105,950 attempts.
Its trial p99 ranged from 377 µs to 52.95 ms. Eight actors returned
2,260,402 replies and refused 1,933,902 attempts. Their refusal rate
ranged from 23.60% to 59.73%. These are high-variance pressure tests.
They establish no production throughput limit.

## Reproduce the measurement

From the repository root, build once and run two fresh processes on an
otherwise idle machine without a profiler. Each CSV starts with an
environment comment, then a header and 64 measured rows.

```sh
dotnet build benchmarks/HostLoom.Benchmarks -c Release -p:RestoreLockedMode=true
mkdir -p artifacts
for run in a b; do
  dotnet benchmarks/HostLoom.Benchmarks/bin/Release/net10.0/HostLoom.Benchmarks.dll --actor-ask > "artifacts/actor-ask-$run.csv"
done
```

The [runner](ActorAsk.cs) uses the public `IActorRef.AskAsync` path. Each
process warms all eight cases once, then rotates their order through eight
measured rounds. Every trial creates a new system and primes each actor
with one checked ask. Callers wait behind a common start signal. They split
262,144 attempts evenly and visit actors round-robin. The starting actor
is the caller index modulo the actor count. Each handler increments a local
counter and returns the request and actor numbers. The caller checks both.

Each caller has at most one outstanding request and a ten-second timeout.
It proceeds immediately to the next request after a reply or refusal.
There are no retries. This closed loop slows arrivals when replies take
longer. It cannot predict latency under a fixed external arrival rate.
Concurrency is a limit on outstanding requests. Scheduling and callers
finishing at different times can reduce the actual number in flight.

- **Latency** runs from just before the call until the caller observes
  the reply, including queueing and continuation scheduling. The runner
  sorts individual successful durations and selects the nearest rank
  (round the sample count times the quantile up). A refusal contributes
  no latency sample.
- **Throughput** counts successful replies per second from releasing
  callers through the last caller finishing. Startup, priming, shutdown,
  sorting and output are outside this interval.
- **Allocation** uses the change in `GC.GetTotalAllocatedBytes(precise: true)`
  across the caller workload. It includes managed allocations on all
  threads, including caller continuations and refusal exceptions. The
  runner preallocates sample arrays before timing. Both denominators use
  the same total, so bytes per reply include the cost of unsuccessful
  attempts. The [idle benchmark](ActorStartup.md) measures retained
  memory separately.
- **Checks** require one reply or full-mailbox refusal per attempt.
  Unexpected stops, timeouts, faults, mismatched replies or an incomplete
  drain fail the run. After shutdown the handler counts must equal replies
  plus priming calls. The snapshot must agree on refusals and show no
  remaining actors, work, discards or other errors.
