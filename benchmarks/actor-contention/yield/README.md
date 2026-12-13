# Should producers yield after a full mailbox?

**Keep the current caller behavior.** With eight producers, yielding
once after `Full` increased the share of scheduled messages completed by
2.42 percentage points in the median pair. The longest reader pause
shrank in 33 of 36 pairs, but total time in long pauses rose in 20.
With one producer, completions increased in exactly half the pairs.
This evidence does not justify a general recommendation to yield.

## Results on 2026-12-13

The following medians cover 36 quiet pairs per producer count. Missed,
refused and completed percentages use one million scheduled sends per
trial. Each metric has its own median, so the percentages need not sum
to 100%. The last column is the median of each trial's longest busy gap.

| Producers | Caller | Offers/s | Missed | Refused | Completed | Long gaps | Total long gaps | Longest gap |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Baseline | 1,696,417 | 15.18% | 0.09% | 84.42% | 60 | 0.895 ms | 36.6 µs |
| 1 | Yield | 1,704,884 | 14.76% | 0.03% | 85.16% | 57 | 0.833 ms | 47.3 µs |
| 8 | Baseline | 1,759,791 | 12.01% | 37.27% | 52.12% | 905.5 | 19.400 ms | 384.0 µs |
| 8 | Yield | 1,624,001 | 18.80% | 30.25% | 53.11% | 1,155.5 | 21.375 ms | 139.4 µs |

With eight producers, the median refusal rate among **attempted**
sends fell from 41.44% to 37.36%. Some of those fewer refusals reflect
missed arrivals. The table below subtracts baseline from yield within
each pair before taking the median. Completion changes are percentage
points. Positive time changes mean longer pauses.

| Producers | Pairs | More completed | Completion change | Total long gap change | Longest gap change |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | All quiet | 18/36 | +0.06 | −0.058 ms | +3.0 µs |
| 1 | Offers within 3% | 8/21 | −0.31 | −0.216 ms | +2.0 µs |
| 8 | All quiet | 25/36 | +2.42 | +0.698 ms | −245.1 µs |
| 8 | Offers within 3% | 10/11 | +2.28 | −2.500 ms | −307.5 µs |

Eight-producer completion changes ranged from −18.28 to +26.55 points.
The first batch (A–E) and repeat (G–J, then F) both improved the
median completed share, by 2.93 and 2.09 points respectively. Total
time in long gaps fell by 0.714 ms in the first batch and rose by
3.252 ms in the repeat. A shorter maximum did not reliably translate
into less cumulative delay. The [handler entry study](Delay.md)
measures p50, p99 and p99.9 delay for admitted messages alongside
missed and refused sends in a fresh replay.

The [raw results](2026-12-13/) retain all 160 measured trials.
[Background samples](2026-12-13/background.csv) show competing builds
or tests during [process D](2026-12-13/yield-d.csv). Including D left
the eight-producer completion change at +2.42 points and the total
long gap change at +0.384 ms.

In the 144 quiet trials, 22,974,166 sends missed their scheduled
interval and 21,236,905 attempts returned `Full`. All 99,788,929
admitted IDs ran exactly once. Across all trials, all 108,440,584
admitted IDs drained without faults. The yielding caller made
10,740,309 yield calls, one per refusal. The baseline made none.

## How to read the comparison

The [ownership study](../ownership/README.md) found that with eight
producers, refused sends collectively held the mailbox lock longer than
accepted sends during long reader waits. Here the [driver](../Program.cs)
runs both callers against the same uninstrumented actor kernel. The
baseline moves to the next scheduled ID after `Full`. The alternative
calls `Thread.Yield()` once before moving on. Neither retries. A yield
request gives the scheduler an opportunity to switch threads. It cannot
guarantee that the mailbox reader runs.

The primary measure is completed messages divided by **scheduled sends**.
A yield can reduce refusals simply by causing producers to miss arrivals.
Each scheduled ID is missed, refused or completed. Each pair uses a fresh
actor per caller, capacity 64 and one or eight dedicated producer threads.
The target is 2 million sends/s for half a second. Each thread skips
expired 500 ns intervals. Actual offers/s counts attempts during this
half second. Throughput in the CSV includes the final drain.

For a busy gap, the sender must have recorded the next message's
acceptance by the previous handler's timestamp. The synchronous handler
records the ID and time and returns its input. Long gaps last at least
10 µs. Total time in long gaps and the longest single gap capture
different costs. A smaller maximum can coexist with more frequent pauses.

Each process warms up all four combinations, then runs four pairs per
producer count. The callers run back to back with both caller order
and producer count order reversed on alternating trials. The primary
comparison keeps the original pairs. The sensitivity check keeps only
pairs whose larger actual offer rate is at most 1.03 times the smaller.
It never pairs different trials. Since yielding can change the offer
rate, that subset alone cannot determine whether yielding helps.

## Reproduce

The run used actor sources at `b86e3351923a` with this benchmark driver
on Apple M4 Max, 16 logical CPUs, macOS 27.2.1 ARM64, SDK 11.0.100,
.NET 10.0.14, Release JIT defaults and workstation GC. No external
services, metric listeners or timing patches participated.

From the repository root with Bash, the pinned SDK and uv, run

```bash
bench=benchmarks/actor-contention
root=$(bash "$bench/build.sh" control)
bash "$bench/ownership/run.sh" "$root" yield-{a,b,c,d,e}
bash "$bench/ownership/run.sh" "$root" yield-{g,h,i,j,f}
uv run --locked python -B "$bench/summarize_yield.py" "$root" --quiet
```

[The runner](../ownership/run.sh) records background CPU about once per
second. The [summary](../summarize_yield.py) uses the same
[quiet-host criteria](../ownership/README.md#reproduce-on-macos) as the
ownership study. The host is shared and brief interference can escape
sampling. Process F ran last after its original start timed out.
If the runner times out waiting for a quiet start, pass only
the remaining process names on the next invocation.

To reproduce the tables, replace `"$root"` in the last command with
`"$bench/yield/2026-12-13"`. Pass process suffixes such as `g h i j f`
before `--quiet` to select a batch. Omit `--quiet` to include all runs.
