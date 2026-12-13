# Where does the mailbox reader spend time?

**With eight producers, the reader spent 83–86% of long gaps between
queued turns entering the dequeue lock.** In controls with similar actual
offer rates, eight producers completed 22–25% fewer messages per second
than one. The profile locates a delay. A thread can be suspended while
entering the lock, so the timings alone cannot tell how long a producer
held it.

Keep the kernel unchanged. Next, correlate long lock entries with
producer ownership and reader scheduling on a quiet machine. Check
whether accepted or refused sends hold the lock during those gaps.
Measure the cost of collecting this evidence against the same controls.

## Results on 2026-12-13

The [overload replay](../HostLoom.Benchmarks/ActorOverload.md) motivated
a focused comparison at capacity 64 and a target of 2 million sends/s.
The following medians use only pairs within 3% of each other by actual
offers/s. The last column is the median of the individual changes in
completions/s. Each cell with an arrow goes from one to eight producers.

| Set and build | Pairs | Offers/s, millions | Completions/s, millions | Full | Paired change |
| --- | ---: | ---: | ---: | ---: | ---: |
| A/B control | 5 | 1.601 → 1.593 | 1.599 → 1.178 | 0.03% → 25.58% | −21.81% |
| C/D control | 5 | 1.544 → 1.512 | 1.496 → 1.100 | 0.90% → 25.83% | −24.81% |
| A/B profile | 5 | 1.531 → 1.509 | 1.426 → 0.710 | 8.60% → 53.65% | −49.12% |
| C/D profile | 4 | 1.667 → 1.679 | 1.536 → 0.832 | 5.98% → 49.35% | −46.24% |

Every matched control pair completed fewer messages/s with eight producers.
The decrease ranged from 18.05% to 45.47%. The small samples and different
rate distributions limit comparisons across rows.

Across **all 96 measured trials**, producers missed 26,730,862 scheduled
sends. Of 69,269,138 attempts, 18,689,635 returned `Full`. All 50,579,503
admitted IDs ran exactly once. Every mailbox drained without a fault.

### Timing in the matched profiles

A busy pair requires the next message's `Accepted` timestamp to be at or
before the previous handler's timestamp. This conservative test can miss
work that was already queued before the sender recorded the result.
A long gap is at least 10 µs between those handler entries, a diagnostic
cutoff chosen to isolate stalls. Both handlers simply record the ID and
time and return the input synchronously.

| Set | Producers | Admission entry p99 | Dequeue entry p99 | Idle resume p99 | Yield p99 | Long gaps / elapsed | Lock entry / long gaps | Yield / long gaps |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A/B | 1 | 2.08 µs | 1.58 µs | 3.83 µs | 4.96 µs | 2.52% | 56.33% | 3.18% |
| A/B | 8 | 23.13 µs | 6.54 µs | 69.83 µs | 13.92 µs | 19.97% | 83.14% | 2.87% |
| C/D | 1 | 1.71 µs | 1.50 µs | 1.38 µs | 3.83 µs | 0.28% | 60.71% | 9.43% |
| C/D | 8 | 20.67 µs | 4.27 µs | 17.08 µs | 11.69 µs | 8.07% | 85.71% | 3.92% |

Time shares divide summed durations across the selected trials. Even
with eight producers, long gaps took only 8–20% of elapsed time. The
lock entry share applies to that subset. Shorter delays, other work in
the reader loop and scheduling elsewhere remain unclassified. Idle
resumes contributed zero time to long busy gaps, as expected from the
queued-work check. The idle p99 describes a different population.

The [probes](Probe.cs) use the monotonic stopwatch clock. Each p99 is
the median of trial p99s, using nearest rank within a trial.

- Each producer samples every 64th `TryTell`, including refusals. Time
  runs from just before entering the shared lock to the existing timestamp
  inside it. The producer saves the sample after leaving the lock.
- The reader times entry to this lock for each successful dequeue. The
  interval ends before reading the message.
- Idle resume runs from signaling the reader to returning from the wait.
  Yield time spans `Task.Yield()` after each batch of 64. Both timings
  attach to the next turn. Counts and percentiles include positive durations
  only. The files contain 340,003 positive yield samples for 340,484
  expected batch boundaries with a following turn. A separate four-trial
  check counted all 39,907 expected yield calls, including 16 zero-duration
  readings. The original files cannot verify each zero individually.

### Measurement cost and background activity

Pairing control and profile trials separately at each producer count
gives the following change in completions/s when probes are enabled.
These estimates include process and scheduler variation. Use the controls
for throughput and treat the timing breakdown as diagnostic.

| Set | Producers | Pairs | Median change | Range |
| --- | ---: | ---: | ---: | ---: |
| A/B | 1 | 10 | −4.17% | −19.14% to +0.83% |
| A/B | 8 | 6 | −19.29% | −43.21% to −7.24% |
| C/D | 1 | 5 | −5.25% | −7.90% to +10.51% |
| C/D | 8 | 6 | −5.78% | −33.02% to +13.44% |

[Background CPU samples](2026-12-13/background.csv) taken about once
per second sum process CPU excluding the benchmark, with 100% per core.
The last column counts recognizable test, compiler and build processes
within that total. They overlapped the end of control B. We repeated
the comparison in reverse build order. Other tests or builds also ran
during profile D. All four matched profile pairs in C/D came from C.
Both sets retain every trial. This shared workstation cannot establish
a production capacity limit.

## Reproduce

The measurements used revision `c2e7b3d46a68` with the harness in this
directory, Apple M4 Max, 16 logical CPUs, 48 GiB, macOS 27.2.1 ARM64,
.NET SDK 11.0.100, .NET 10.0.14, Release JIT defaults and workstation GC.
There were no external services or metric listeners.

From the repository root, run with Bash, patch, the pinned SDK and uv.
[build.sh](build.sh) copies the actor sources and locked project inputs
under a fresh directory in `artifacts`. Both executables include the
same [driver](Program.cs) and buffers. Only the profile copy receives
[timing.patch](timing.patch). The checkout and solution stay unchanged.

```bash
set -e
bench=benchmarks/actor-contention
root=$(bash "$bench/build.sh")
for run in control-a profile-a profile-b control-b profile-c control-c control-d profile-d; do
  mode=${run%-*}
  dotnet "$root/$mode/src/HostLoom.Actors/bin/Release/net10.0/HostLoom.Actors.dll" "$mode" > "$root/$run.csv"
done
uv run --locked python "$bench/summarize.py" "$root" a b
uv run --locked python "$bench/summarize.py" "$root" c d
```

Each process warms up both shapes once, then alternates their order
over six trials. Each trial starts a fresh actor, checks a priming ask
and distributes a million scheduled sends round-robin across dedicated
producer threads. Producers skip expired 500 ns intervals without retry.
Offers/s uses the scheduled half second. Completions/s includes drain
through `StopAsync`. The driver checks the stopped snapshot, refusal
count, turn count and each admitted ID before printing a row.

[The analysis script](summarize.py) prints all-trial summaries, selected
pairs and matched results. It sorts by offers/s and pairs in order without
reuse within each comparison. The larger rate must be at most 1.03 times
the smaller. It maximizes pair count, then minimizes the sum of absolute
rate differences. Pair IDs combine process suffix and trial number.
Replace `"$root"` in the analysis commands with `"$bench/2026-12-13"`
to analyze the recorded processes in launch order.

- A/B includes [control A](2026-12-13/control-a.csv), [profile A](2026-12-13/profile-a.csv), [profile B](2026-12-13/profile-b.csv) and [control B](2026-12-13/control-b.csv).
- C/D includes [profile C](2026-12-13/profile-c.csv), [control C](2026-12-13/control-c.csv), [control D](2026-12-13/control-d.csv) and [profile D](2026-12-13/profile-d.csv).
