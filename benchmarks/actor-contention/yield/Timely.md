# How many scheduled sends reach the handler on time?

**Keep the caller and kernel defaults unchanged.** With eight producers,
yielding after `Full` raised the pooled share of scheduled messages
reaching the handler within 100 µs from 52.37% to 54.27%. It helped in
14 of 24 quiet pairs. With one producer, it helped in 12 of 24 pairs.
The best choice for an application depends on its traffic and deadline.

## Results on 2026-12-13

Each column pools 24 million scheduled sends across six quiet processes.
The percentages include every scheduled ID, even when the producer never
attempted the send. Rows are cumulative.

| Time since scheduled send | 1 producer, baseline | 1 producer, yield | 8 producers, baseline | 8 producers, yield |
| ---: | ---: | ---: | ---: | ---: |
| 1 µs | 41.49% | 42.16% | 0.12% | 0.13% |
| 10 µs | 77.36% | 77.54% | 2.89% | 3.07% |
| 25 µs | 81.05% | 81.59% | 6.57% | 7.51% |
| 50 µs | 83.50% | 83.78% | 21.97% | 24.30% |
| 75 µs | 83.75% | 83.85% | 44.59% | 47.92% |
| 100 µs | 83.76% | 83.85% | 52.37% | 54.27% |
| 150 µs | 83.76% | 83.86% | 53.33% | 54.90% |
| 250 µs | 83.76% | 83.86% | 53.47% | 54.96% |
| 1,000 µs | 83.76% | 83.86% | 53.50% | 54.96% |

### Where the scheduled sends went at 100 µs

This example shows the tradeoff near the eight-producer p99 from the
[previous replay](Delay.md). Offers/s is the total attempted sends
divided by the group's 12 scheduled seconds. All outcome columns use
the same scheduled denominator. Rounding can affect the totals.

| Producers | Caller | Offers/s | Timely | Late | Missed | Refused |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Baseline | 1,681,844 | 83.755% | 0.008% | 15.908% | 0.328% |
| 1 | Yield | 1,679,876 | 83.854% | 0.010% | 16.006% | 0.130% |
| 8 | Baseline | 1,711,040 | 52.370% | 1.131% | 14.448% | 32.051% |
| 8 | Yield | 1,652,955 | 54.269% | 0.697% | 17.352% | 27.682% |

With eight producers, yielding resulted in 1,048,458 fewer refusals,
697,028 more missed arrivals and 104,188 fewer late entries. Together
these changes account for 455,618 more timely entries. Extending the
cutoff from 100 µs to 1 ms added 1.13 points for the baseline and
0.70 for yield. Most of the remaining IDs never entered the mailbox.

### Did the improvement repeat?

Pairing compares the two callers in adjacent trials. The table shows
the median of yield minus baseline within each pair at 100 µs, in
percentage points. This statistic can differ from subtracting the
pooled percentages. The 3% check keeps an original pair only if the
higher actual offer rate is at most 1.03 times the lower rate.

| Producers | Selection | Pairs improved | Median change | Range |
| ---: | --- | ---: | ---: | ---: |
| 1 | All quiet | 12/24 | −0.08 | −5.16 to +8.09 |
| 1 | Offers within 3% | 7/15 | −0.16 | −2.23 to +2.72 |
| 8 | All quiet | 14/24 | +1.50 | −12.35 to +29.05 |
| 8 | Offers within 3% | 6/7 | +3.24 | −0.06 to +29.05 |

The eight-producer median change was +0.75 points in A–E and +2.21 in
F–J after filtering. Only seven eight-producer pairs had similar offer
rates. Yielding itself can change those rates. The small subset and wide
range make a universal caller recommendation hard to justify.

The [background samples](timely-2026-12-13/background.csv) excluded B,
E, G and I under the existing [quiet-host criteria](../ownership/README.md#reproduce-on-macos).
Including all ten processes changed the eight-producer median gain at
100 µs to +1.93 points. The 96 quiet trials had 15,291,410 missed
arrivals, 14,445,971 refusals and 66,262,619 completions. Across all
160 measured trials, every one of the 107,369,841 admitted IDs ran
exactly once and all mailboxes drained without faults.

## What counts as timely

Each trial schedules one million distinct IDs in half a second on one
capacity-64 mailbox. One or eight dedicated producer threads share the
schedule. The baseline advances to the next ID after `Full`. The
alternative requests a single `Thread.Yield()` before advancing.
Neither retries. Every scheduled ID has one outcome at each cutoff.

| Outcome | Rule |
| --- | --- |
| Timely | The handler entered at or before the cutoff measured from the scheduled send time. |
| Late | The handler entered after that cutoff, including during drain. |
| Missed | The producer missed its 500 ns arrival interval and skipped the call. |
| Refused | The producer attempted the send and received `Full`. |

These are descriptive cutoffs chosen from the range in the
[earlier delay study](Delay.md). No application supplied a deadline.
The measure ends at handler entry and excludes the time needed to
finish work or deliver a reply.

After verifying exact drain, the [driver](../Program.cs) sorts delays
using the scheduled time for each ID and the existing handler timestamp.
It compares unrounded stopwatch ticks with each inclusive cutoff.
Each `within_Nus` CSV column is cumulative. Late entries equal
completions minus that count.
Missed and refused counts remain the same for every cutoff. The actor
kernel and timed send and receive paths are unchanged.

## Reproduce

From the repository root with Bash, the pinned SDK and uv, run

```bash
bench=benchmarks/actor-contention
root=$(bash "$bench/build.sh" control)
bash "$bench/ownership/run.sh" "$root" yield-{a,b,c,d,e,f,g,h,i,j}
uv run --locked python -B "$bench/summarize_yield.py" "$root" --quiet
```

For the [recorded runs](timely-2026-12-13/), replace `"$root"` in the
last command with `"$bench/yield/timely-2026-12-13"`. Pass `a b c d e`
or `f g h i j` before `--quiet` to inspect the two batches. Omit
`--quiet` for all processes. The [summary](../summarize_yield.py)
checks that cumulative counts never decrease or exceed completions,
and checks consistency with the reported latency percentiles.

The actor sources were at `3bec319ed8f6` with this benchmark driver
on Apple M4 Max, 16 logical CPUs, macOS 27.2.1 ARM64, SDK 11.0.100,
.NET 10.0.14, Release JIT defaults and workstation GC. No external
services, metric listeners or timing patches participated. Each process
warmed both callers at both producer counts, then ran four adjacent
pairs per producer count. Caller and producer count order alternated.
Each trial used a fresh actor.
