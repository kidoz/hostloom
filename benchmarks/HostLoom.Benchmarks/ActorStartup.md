# Local actor startup and idle memory

At 10,000 actors with a mailbox capacity of 64, the median spawn loop
took **18.70 ms**. The first ask to the last actor took another **2.30 ms**.
The idle population added **2.03 KiB of live managed memory per actor**
relative to an empty system. This includes the handles retained by the caller.

Changing capacity from 1 to 1,024 had little effect on idle memory. The
10,000-actor medians differed by less than 1 KiB of managed memory across
the entire process. Each actor received one message and had an empty
mailbox when measured. A backlog can retain payloads and queue storage.
Use the [full mailbox trial](ActorTraceStorage.md) to examine that case.
These observations establish no capacity limit or production sizing rule.

## Reproduce the run

Use an otherwise idle machine. From the repository root, build once and
run the [matrix](run-actor-startup.sh) with Bash. The command writes a
new CSV and leaves the [recorded trials](ActorStartup-2026-12-13.csv) intact.

```sh
dotnet build benchmarks/HostLoom.Benchmarks -c Release -p:RestoreLockedMode=true
mkdir -p artifacts
bash benchmarks/HostLoom.Benchmarks/run-actor-startup.sh > artifacts/actor-startup.csv
```

Each of nine rounds runs all 15 cases in separate processes, rotating the
starting case. Expect 135 data rows and one header. To inspect one case,
run the built DLL with `--actor-startup <actor-count> <mailbox-capacity>`.

```sh
dotnet benchmarks/HostLoom.Benchmarks/bin/Release/net10.0/HostLoom.Benchmarks.dll --actor-startup 1000 64
```

## Measurements

On 2026-12-13 the [runner](ActorStartup.cs) used the actor kernel at
`3bc442abe908` on an Apple M4 Max with 16 logical CPUs and 48 GiB RAM,
macOS 27.2.1 ARM64, SDK 11.0.100 and .NET 10.0.14. The Release build used
workstation GC and default JIT and tiering settings. No host adapter,
external service or telemetry listener participated.

Each cell shows the median of nine observations. Time is in milliseconds.
Memory columns are whole-process readings. An empty system has no first reply.

| Actors | Capacity | System ms | Spawn ms | First reply ms | Live managed KiB | Working set MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1 | 5.72 | 0.00 | — | 107.91 | 44.70 |
| 0 | 64 | 5.76 | 0.00 | — | 107.92 | 44.70 |
| 0 | 1,024 | 5.57 | 0.00 | — | 107.92 | 44.66 |
| 1 | 1 | 5.66 | 2.08 | 3.04 | 117.48 | 46.25 |
| 1 | 64 | 5.06 | 1.88 | 2.84 | 117.48 | 46.20 |
| 1 | 1,024 | 4.96 | 1.90 | 2.78 | 117.48 | 46.23 |
| 100 | 1 | 5.00 | 1.96 | 3.89 | 330.86 | 46.95 |
| 100 | 64 | 5.77 | 2.29 | 3.86 | 330.87 | 46.94 |
| 100 | 1,024 | 6.03 | 2.11 | 3.89 | 330.80 | 46.92 |
| 1,000 | 1 | 5.81 | 2.79 | 3.81 | 2,164.84 | 49.30 |
| 1,000 | 64 | 5.90 | 2.79 | 3.65 | 2,164.85 | 49.30 |
| 1,000 | 1,024 | 5.56 | 2.65 | 3.65 | 2,164.79 | 49.30 |
| 10,000 | 1 | 5.56 | 18.83 | 2.29 | 20,442.11 | 77.78 |
| 10,000 | 64 | 5.44 | 18.70 | 2.30 | 20,441.40 | 77.75 |
| 10,000 | 1,024 | 5.49 | 19.13 | 2.34 | 20,441.54 | 77.92 |

At capacity 64 and 10,000 actors, spawn ranged from 18.10 to 20.19 ms,
first reply from 2.13 to 2.34 ms and working set from 77.7 to 78.6 MiB.
The spawn ranges overlap across all three capacities. The trials do not
establish a faster capacity. All observations, including outliers, are
in the [CSV](ActorStartup-2026-12-13.csv).

## What the runner measures

1. **System** times construction of an `ActorSystem` with a fixed maximum
   of 10,000 actors. Process launch, runtime initialization before the timer
   and allocation of the caller's handle array are outside the interval.
2. **Spawn** times sequential calls to `Spawn` with a new counter per actor.
   Readers can run concurrently with later calls. The timer ends when the
   final handle returns. An empty case times an empty loop.
3. **First reply** runs from the end of the loop until the caller observes
   the last actor's first reply. Cold code generation and scheduling can
   overlap with spawn. This sample cannot predict steady-state ask latency.
4. **Idle memory** follows one successful ask per actor, a 100 ms settling
   delay and a check for the expected population with no pending work or
   errors. The [memory helper](ActorBenchmarkMemory.cs) runs two blocking,
   compacting collections with a finalizer wait between them. It subtracts
   fragmentation from the final heap size. The runner then samples
   `Environment.WorkingSet`, which also includes runtime and native pages.
   Neither reading measures peak memory or cumulative allocations.
5. **Drain** checks that every handle completed successfully and all
   snapshot counters returned to zero after shutdown. All 299,727 actors
   across 135 processes answered and drained.

For capacity 64, subtracting the empty-system median of 110,512 bytes
from 20,931,992 bytes and dividing by 10,000 gives 2,082 bytes per actor.
Using the difference between 1,000 and 10,000 actors gives 2,079 bytes
per additional actor. These estimates include shared runtime costs and
the single integer counter. Applications with larger state need their
own measurements.
