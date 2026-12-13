# Sustained local actor sends

A fast offer loop can leave a single actor processing very little work.
With eight producers and a mailbox capacity of 64, one actor completed a
median **58,116 turns/s** while the producers attempted **29.57 million
sends/s**. The mailbox refused **99.81%** of attempts. Even at capacity
1,024 the median refusal rate was 99.76%.

Eight independent actors with the same producer count and capacity 64
completed a median **3.12 million turns/s**. Their median refusal rate was
1.04%, with individual trials ranging from 0.07% to 63.34%. Dividing
state across actors changes the ordering boundary. These results only
apply where independent ownership is possible.

This test deliberately sends as fast as possible. The offered rate
changes with contention and with how often sends fail. Use completed
turns and refusal rates together. The results establish neither a safe
input rate nor a production capacity limit.

## Measurements on 2026-12-13

The [runner](ActorTell.cs) used the actor kernel at `967046925215` on
an Apple M4 Max with 16 logical CPUs and 48 GiB RAM. Both processes used
macOS 27.2.1 ARM64, SDK 11.0.100, .NET 10.0.14, workstation GC and default
JIT and tiering settings.

The initial pair of runs overlapped with unrelated tests. For example,
with eight producers, eight actors and capacity 64, median completions/s
fell from 3,061,376 in [run A](ActorTell-2026-12-13-a.csv) to 875,064 in
[run B](ActorTell-2026-12-13-b.csv). Both files are retained for context.
The results below use the full replacement pair,
[run C](ActorTell-2026-12-13-c.csv) and [run D](ActorTell-2026-12-13-d.csv).

Before each repeat, three consecutive CPU samples taken three seconds
apart showed less than three logical CPUs in use across the machine.
Sampling continued during each run. No competing test or compiler activity
was detected in those samples, but other background work fluctuated.
The median sampled load outside the benchmark was about 1.1 logical CPUs
in C and 2.5 in D, with peaks of 10.2 and 8.6. The machine was shared.

All **144 measured trials** in C and D passed. Of 1,204,121,728 offers,
75,265,773 were accepted and completed, and 1,128,855,955 returned
`Full`. There were no stopped sends, discards or faults. The totals
combine different offered rates and workloads.

Each column below shows its own median over 12 trials. The rates have
different time intervals. The full percentage uses each trial's raw
counts before rounding. All observations are included.

| Actors | Producers | Capacity | Offers/s | Completions/s | Full % | Bytes/offer | Bytes/completion |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 1 | 32,325,006 | 9,228 | 99.9713 | 0.0209 | 69.406 |
| 1 | 1 | 64 | 32,887,634 | 60,634 | 99.8148 | 0.0005 | 0.316 |
| 1 | 1 | 1,024 | 31,440,130 | 76,460 | 99.7708 | 0.0043 | 1.756 |
| 1 | 8 | 1 | 29,709,572 | 1,253 | 99.9958 | 0.0037 | 87.628 |
| 1 | 8 | 64 | 29,574,146 | 58,116 | 99.8076 | 0.0022 | 1.151 |
| 1 | 8 | 1,024 | 29,419,565 | 70,080 | 99.7590 | 0.0046 | 1.915 |
| 8 | 1 | 1 | 1,587,144 | 1,341,028 | 14.6756 | 74.8007 | 87.773 |
| 8 | 1 | 64 | 1,464,648 | 1,376,032 | 2.2254 | 80.5865 | 82.918 |
| 8 | 1 | 1,024 | 1,423,166 | 1,423,043 | 0.0000 | 81.2099 | 81.505 |
| 8 | 8 | 1 | 3,715,214 | 2,349,406 | 37.3857 | 33.0566 | 55.266 |
| 8 | 8 | 64 | 3,185,780 | 3,119,692 | 1.0448 | 22.0741 | 22.338 |
| 8 | 8 | 1,024 | 3,150,372 | 3,118,964 | 0.0000 | 22.0540 | 22.169 |

## Interpreting the spread

- All 72 single-actor trials refused at least 99.54% of offers. With
  eight producers and capacity 64, completion throughput ranged from
  33,076 to 93,958 turns/s. The benchmark cannot separate the effects of
  scheduling, contention and arrival rate. A fixed-rate test with a
  recovery phase would help determine when the actor falls behind.
- For eight actors and eight producers, capacities 64 and 1,024 had
  nearly identical median completion rates. At capacity 1,024, eight
  trials had no refusals but the worst refused 85.06%. A zero median
  can hide substantial overload.
- The small bytes/offer figures for one actor reflect millions of
  refusals in the denominator. The allocation measurement covers the
  whole process. It cannot attribute a cost to an individual successful
  send or a refusal.

## Reproduce the measurement

Start at the repository root on an otherwise idle machine without a profiler.
Build once and run two fresh processes. Each file begins with an environment
comment, a CSV header and 72 measured trials.

```sh
dotnet build benchmarks/HostLoom.Benchmarks -c Release -p:RestoreLockedMode=true
mkdir -p artifacts
for run in c d; do
  dotnet benchmarks/HostLoom.Benchmarks/bin/Release/net10.0/HostLoom.Benchmarks.dll --actor-tell > "artifacts/actor-tell-$run.csv"
done
```

The [runner](ActorTell.cs) warms all 12 cases once per process, then
rotates the order through six measured rounds. Each trial creates a
fresh actor system and primes every reader with a checked ask of zero.
The synchronous handler counts positive integers and accumulates their
sum. There is no host adapter, I/O, external service or tracing listener.

One or eight dedicated producer threads wait at a common barrier so the
thread pool remains available for actor readers. Producers send unique
positive integers round-robin across one or eight actors. Each starts at
its index modulo the actor count. They call `TryTell` in a tight loop
without retry or delay, checking a shared 500 ms deadline every 64 offers.
The runner records actual elapsed time, including scheduling delays.

- **Offers/s** uses all attempts from barrier release until the producers
  finish. Each producer records admissions and full or stopped refusals.
- **Completions/s** uses the actors' own counts over the interval from
  barrier release through `ActorSystem.StopAsync`. This includes the time
  to drain admitted work and complete shutdown.
- **Allocated bytes** uses the process-wide change in
  `GC.GetTotalAllocatedBytes(precise: true)` across the same interval
  through shutdown. It includes producer and runtime overhead, mailbox
  growth and cleanup. The same total is divided by offers and by completed
  turns. See [idle memory](ActorStartup.md) for retained bytes.
- **Verification** reconciles counts and sums per actor against the
  producers' accepted messages. Every producer must offer work. The
  final snapshot must match the full-mailbox count and show zero actors,
  queued or executing turns, stopped sends, discards, faults and timeouts.

For a paced workload, see the [catalog comparison](README.md#local-catalog-actors).
For request/reply traffic, see the [ask benchmark](ActorAsk.md).
