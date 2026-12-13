# Does overload on one actor delay another?

**The burst usually increased p99 delay on the low-rate actor.** Its
handler kept running during every 50 ms asynchronous wait on the busy
actor. The two mailboxes made independent progress, but their producers
and handlers shared CPU time. This replay cannot separate producer load,
runtime scheduling and mailbox costs.

## Results on 2026-12-13

Four of ten processes (b, d, g and j) met the background CPU criteria.
The tables cover their 24 matched trials. Each p99 is the median of
trial p99s for admitted sends. The timely share counts entries within
100 µs across **all scheduled sends** in the row. Missed sends expired
at the producer. The mailbox refused sends marked `Full`. Every admitted
ID completed exactly once.

### Low-rate actor

Each row covers 120,000 scheduled sends. The middle phase runs for the
same duration in all three scenarios.

| Scenario | Phase | p99 (µs) | Within 100 µs | Missed | Full | Completed |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Alone | Before | 21.17 | 99.87% | 3 | 0 | 119,997 |
| Alone | During | 22.71 | 99.70% | 28 | 135 | 119,837 |
| Alone | After | 21.27 | 99.98% | 0 | 0 | 120,000 |
| Burst | Before | 22.58 | 99.75% | 25 | 0 | 119,975 |
| Burst | During | 29.56 | 98.89% | 36 | 412 | 119,552 |
| Burst | After | 18.67 | 99.97% | 8 | 0 | 119,992 |
| Slow | Before | 21.71 | 99.84% | 21 | 0 | 119,979 |
| Slow | During | 30.79 | 98.60% | 59 | 302 | 119,639 |
| Slow | After | 18.13 | 99.79% | 17 | 99 | 119,884 |

Within each trial, subtract the alone p99 from the loaded p99, then
take the median of those differences. During the burst, p99 rose by
7.23 µs (higher in 22 of 24 pairs). With the slow turn it rose by
8.96 µs (21 of 24). Comparing slow directly with burst gave +1.35 µs
(13 of 24). During the observed waits of 50.40–52.06 ms, the low-rate
handler started 1,007–1,040 turns per wait.

After the burst, p99 exceeded the paired baseline in only three trials
without the wait and four with it. Recovery varied. Even among qualifying
processes, [process j](2026-12-13/isolation-j.csv) recorded middle-phase
p99s as high as 7.53 ms alone, 8.50 ms with the burst and 6.99 ms with
the slow turn. It accounted for 869 of the 948 low-rate refusals across
all phases. This also explains why pooled shares can move more than the
typical trial. The median paired change in the timely share during the
burst was −0.01 percentage points without the wait and −0.21 with it.

### Busy actor

Each row covers 12 million scheduled sends in the middle phase. The
busy mailbox filled in every trial. Actual offers averaged 1.51 million/s
without the wait and 1.61 million/s with it. More sends reached the
mailbox with the wait, yet fewer completed.

| Scenario | p99 (µs) | Within 100 µs | Missed | Full | Completed |
| --- | ---: | ---: | ---: | ---: | ---: |
| Burst | 116.38 | 57.90% | 2,954,560 | 1,973,463 | 7,071,977 |
| Slow | 112.71 | 45.54% | 2,367,204 | 4,071,726 | 5,561,070 |

### Sensitivity and decision

Across all ten processes, the median paired increases during the burst
were 8.15 µs without the wait and 9.96 µs with it. The low-rate handler
started at least 469 turns during each of the 60 waits. All 2,692,993
admissions on the low-rate actor and 30,536,540 on the busy actor drained
exactly once.

Keep the current runtime defaults. The added wait had an inconsistent
effect on the other actor's p99. For a worker monitor, measure time from
poll start to notification completion by worker position before deciding
whether independent mailboxes help. Handler entry alone cannot establish
notification freshness.

## What the replay compares

The [driver](../Isolation.cs) uses a fresh process-local actor system per
scenario with capacity 64 per mailbox. The low-rate actor always has a
dedicated producer scheduling 20,000 sends/s. Each phase lasts 250 ms,
so the actor has 5,000 scheduled IDs before, during and after the burst.
The actor stays alive across all three phases.

| Scenario | What happens in the middle phase |
| --- | --- |
| Alone | Only the low-rate actor runs. |
| Burst | Eight producers schedule 500,000 sends to a second actor at a combined 2 million/s. Both handlers reply synchronously. |
| Slow | The same burst runs. The busy actor awaits a 50 ms delay on its first admitted message, then handles later messages synchronously. |

Each process warms all three scenarios, then runs six trials, one per
ordering of the scenarios. The producer threads share a start barrier.
Burst producers sleep until roughly 1 ms before the burst and then wait
for their assigned send times. Producers skip expired intervals without
catching up or retrying refused IDs. Each actor receives a priming ask
outside the schedule. The busy actor receives no scheduled sends in the
outer phases. Its queued work can run into the last phase.

A message belongs to the phase of its **scheduled** arrival even if it
reaches the handler later. Each handler records the entry timestamp by
ID and rejects duplicate delivery. After graceful stop, the driver
checks that the set of handled IDs equals the set admitted for each
actor, and checks the stopped system snapshot against both refusal counts.
The extra columns on slow, busy rows give the wait start relative to
the burst, the observed wait duration and the number of low-rate
handler entries between the two timestamps.

Delay runs from scheduled arrival to handler entry. The per-trial p99
uses nearest rank among admitted IDs. The 50 µs, 100 µs and 1 ms cutoffs
use all scheduled IDs, including missed sends and `Full` refusals.
These measures exclude work after entry, including the busy handler's
own wait. The cutoffs are descriptive and carry no application guarantee.

## Reproduce

From the repository root with Bash, the pinned SDK and uv, run

```bash
bench=benchmarks/actor-contention
root=$(bash "$bench/build.sh" control)
bash "$bench/ownership/run.sh" "$root" isolation-{a,b,c,d,e,f,g,h,i,j}
uv run --locked python -B "$bench/summarize_isolation.py" "$root" --quiet
```

For the [recorded processes](2026-12-13/), replace `"$root"` in the
last command with `"$bench/isolation/2026-12-13"`. Omit `--quiet` to
include all processes. The [summary](../summarize_isolation.py) applies
the existing [background CPU criteria](../ownership/README.md#reproduce-on-macos)
to the [samples](2026-12-13/background.csv). Brief interference on the
shared host can escape these samples. If the runner times out waiting
for quiet, pass only the remaining process names on the next invocation.

The run used actor sources at `1973d76555a8` plus this harness, Apple
M4 Max, 16 logical CPUs, macOS 27.2.1 ARM64, SDK 11.0.100, .NET 10.0.14,
Release JIT defaults and workstation GC. No external services, metric
listeners or kernel timing patches participated.
