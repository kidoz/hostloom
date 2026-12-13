# Single-mailbox overload and recovery

**The actor kept processing messages under overload and cleared earlier
work within 49 µs of the rate drop in all 16 measured replays.** With
eight producers, the longest observed gap between completions when a
message was already waiting reached 3.81 ms during peak load.

At a target of 2 million messages/s, one producer and eight producers
achieved similar median offer rates of 1.67 and 1.70 million/s. Their
median full-mailbox rates were **0.51% and 44.11%** respectively.
Eight producers had more refusals and fewer completions in each of the
eight paired trials. In the closest pair by offer rate (run C, trial 2),
one producer attempted 1,634,716/s and eight attempted 1,627,308/s.
The mailbox refused 0.05% and 23.40% of those calls respectively.

The producer count changes both contention and scheduling. The
[mailbox](../../src/HostLoom.Actors/ActorCell.cs) uses the same lock for
admission and dequeue. These measurements do not identify which callers
held the lock or when the reader was runnable. A separate
[contention profile](../actor-contention/README.md) measures how much
of each long gap the reader spent entering the lock or resuming after a yield.

## Recovery after the peak

The target returned from 4 million to 20,000 messages/s without restarting
the actor. Earlier work finished in a median **2.15 µs with one producer**
and **20.95 µs with eight**. This measures clearance of pre-drop requests,
including any still in the admission call. It does not measure instantaneous
mailbox depth.

All 16 replays then met the [recovery check](#two-recovery-measurements)
within 5.02 ms. The check itself takes at least 4.95 ms. It detects a
short sequence of timely completions, so it cannot resolve small differences
in recovery speed. Across the entire return phase, producers missed 164 of
80,000 scheduled sends and the mailbox refused four more. Median queue p99
fell from 250.80 to 69.75 µs for eight producers and from 42.80 to 20.55 µs
for one.

## Measurements on 2026-12-13

The Release build used the actor kernel at `40725b9f0fd3`, SDK 11.0.100,
.NET 10.0.14, workstation GC and default JIT and tiering settings on an
Apple M4 Max with 16 logical CPUs and 48 GiB RAM, macOS 27.2.1 ARM64.

[Run A](ActorOverload-2026-12-13-a.csv) overlapped with unrelated tests.
It is retained separately. The following results use every measured phase
in [run B](ActorOverload-2026-12-13-b.csv) and [run C](ActorOverload-2026-12-13-c.csv).
CPU samples taken every two seconds detected no competing tests or builds
in either repeat. Other background work continued on this shared machine.

Of 30,560,000 scheduled arrivals, producers missed 8,049,073. Of the
22,510,927 sends attempted, 3,938,671 returned `Full`. All 18,572,256
accepted IDs completed exactly once. No work remained after shutdown.

Each cell is the median of eight replay values. The gap column summarizes
the longest confirmed busy gap in each phase. Missed percentages use
scheduled arrivals and full percentages use attempts. A displayed zero
can hide refusals in individual trials. The independent medians need not
balance. All times in the last three columns are in microseconds.

| Producers | Target/s | Offered/s | Missed % | Full % | Completed/s | Queue p50 µs | Queue p99 µs | Max busy gap µs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 20,000 | 19,986 | 0.07 | 0.00 | 19,986 | 7.70 | 20.85 | 0.35 |
| 1 | 100,000 | 99,658 | 0.34 | 0.00 | 99,658 | 1.40 | 6.80 | 1.75 |
| 1 | 500,000 | 495,586 | 0.88 | 0.07 | 495,260 | 1.15 | 2.70 | 14.48 |
| 1 | 1,000,000 | 976,558 | 2.34 | 0.11 | 974,916 | 0.90 | 4.90 | 76.48 |
| 1 | 2,000,000 | 1,666,724 | 16.66 | 0.51 | 1,663,444 | 0.95 | 32.65 | 146.88 |
| 1 | 4,000,000 | 2,808,064 | 29.80 | 1.88 | 2,686,494 | 1.25 | 42.80 | 165.35 |
| 1 | 20,000 (return) | 19,964 | 0.18 | 0.00 | 20,002 | 7.70 | 20.55 | 0.77 |
| 8 | 20,000 | 19,984 | 0.08 | 0.00 | 19,984 | 10.90 | 57.15 | 1.21 |
| 8 | 100,000 | 99,806 | 0.19 | 0.00 | 99,806 | 1.75 | 49.30 | 30.50 |
| 8 | 500,000 | 493,898 | 1.22 | 0.13 | 493,130 | 1.50 | 16.30 | 56.41 |
| 8 | 1,000,000 | 969,646 | 3.04 | 1.06 | 957,542 | 1.70 | 45.05 | 397.75 |
| 8 | 2,000,000 | 1,695,648 | 15.22 | 44.11 | 1,013,530 | 59.95 | 100.45 | 268.14 |
| 8 | 4,000,000 | 2,026,370 | 49.34 | 65.63 | 698,502 | 80.35 | 250.80 | 643.59 |
| 8 | 20,000 (return) | 19,986 | 0.07 | 0.00 | 20,246 | 10.95 | 69.75 | 9.46 |

At the peak target, eight producers missed a median 49.34% of scheduled
arrivals. Among the calls they made, the refusal rate ranged from 36.21%
to 70.19%. Completion rates ranged from 659,744 to 1,061,392/s. The high
miss rate limits comparisons at this target. These results do not set a
capacity limit for an application.

## Reproduce the replay

Use the repository root and an otherwise idle machine. Build once. Run the
[benchmark](ActorOverload.cs) in fresh processes. Each CSV has an environment
comment, a header and 56 measured rows.

```sh
dotnet build benchmarks/HostLoom.Benchmarks -c Release -p:RestoreLockedMode=true
mkdir -p artifacts
for run in a b; do
  dotnet benchmarks/HostLoom.Benchmarks/bin/Release/net10.0/HostLoom.Benchmarks.dll --actor-overload > "artifacts/actor-overload-$run.csv"
done
```

Each process warms both producer counts, then runs four measured pairs,
alternating which count goes first. A replay uses one actor, a mailbox
capacity of 64, one checked priming ask and seven consecutive 250 ms
phases. The same actor stays alive across the rate changes. Its synchronous
handler records the ID and increments a counter.

### What the counters mean

One or eight dedicated threads share a start time. Each scheduled arrival
has a unique integer ID. Threads take turns in ID order on the schedule,
with no coordination between sends. Each thread spins until its assigned
time and calls `TryTell` once if the next aggregate arrival is still in
the future. A late thread skips the expired interval. It never issues a
catch-up burst or retries refusals.

- **Missed** counts scheduled arrivals the producer did not attempt.
  The denominator is all scheduled arrivals. At 4 million/s the interval
  is only 250 ns. A busy producer, scheduling delay or contention in the
  previous call can all reduce the actual offer rate.
- **Full** counts attempted sends refused by the mailbox. The denominator
  is actual offers. The runner fails on a stopped send.
- **Completions** follow the clock at the end of each turn. The runner
  listens for `hostloom.actors.queue_delay` on the kernel meter. The
  [reader](../../src/HostLoom.Actors/ActorCell.cs) records this measurement
  synchronously after the handler returns. It measures time from admission
  to turn start. It excludes time waiting to enter the admission lock.
  The listener records the ID, delay and completion timestamp. This adds
  overhead compared with the [unpaced benchmark](ActorTell.md).
- **Queue delay** uses nearest-rank percentiles of individual observations
  grouped by completion phase. An offer belongs to its scheduled phase.
  A completed turn can belong to a later phase. The final row's `tail`
  counts completions after the observation window. Shutdown joins pending
  work and checks each admitted ID exactly once, along with the refusal
  count and the final empty actor system.
- **Busy gap** is the longest time between consecutive completion samples
  when the next message's successful `TryTell` had already returned by
  the previous sample. This conservative test excludes idle intervals and
  can miss a queued message if the producer was delayed before recording
  its return. Gaps belong to the phase in which they end. Blank means
  there was no qualifying pair.

### Two recovery measurements

Both clocks start when the target returns to 20,000/s.

1. **Backlog clearance** ends with the last completion for an ID scheduled
   before the rate drop. Zero means all that work had already finished.
2. **Recovery** requires 100 consecutive scheduled arrivals after clearance
   to complete within 1 ms each of their scheduled times. A miss, refusal
   or late completion breaks the sequence. The recorded time includes
   the confirming sequence itself, which spans at least 4.95 ms. A blank
   indicates that no such sequence was observed in the return phase.

The sequence length and 1 ms threshold are benchmark choices. A short
successful sequence cannot establish that the rest of the phase met the
same latency target.
