# Delay from scheduled send to handler entry

**Keep the current caller behavior.** With eight producers, a single
`Thread.Yield()` after `Full` reduced p99.9 delay in 31 of 36 quiet
pairs. The longest reader pause also shortened in 31 pairs, but these
were different sets. Only 16 pairs combined a shorter maximum pause,
lower p99 and p99.9 delay, and at least as many completions. With one
producer, only four pairs met all four conditions.

## Results on 2026-12-13

The table gives medians across the 36 quiet trials for each caller and
producer count. Each trial contributes one value per column. Missed,
refused and completed shares use all scheduled IDs as the denominator.
They need not add to 100% because the medians are independent.

| Producers | Caller | Offers/s | Missed | Refused | Completed | p50 | p99 | p99.9 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Baseline | 1,707,178 | 14.64% | 0.14% | 85.06% | 0.92 µs | 33.25 µs | 50.25 µs |
| 1 | Yield | 1,701,768 | 14.91% | 0.10% | 84.98% | 0.92 µs | 36.10 µs | 49.21 µs |
| 8 | Baseline | 1,744,439 | 12.78% | 36.32% | 51.49% | 59.23 µs | 108.02 µs | 179.65 µs |
| 8 | Yield | 1,656,153 | 17.19% | 31.81% | 52.80% | 58.04 µs | 99.83 µs | 154.35 µs |

With eight producers, the yielding caller missed more scheduled arrivals
and attempted fewer sends. The next table keeps each pair together and
subtracts baseline from yield **before** taking the median. This can
produce a different sign from subtracting the independent medians above.
Negative delay changes mean earlier entry. Completion changes are
percentage points. The last column counts pairs meeting all four
conditions above.

| Producers | Selection | p50 change | p99 change | p99.9 change | Completion change | All four |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | All quiet | +0.04 µs | −5.71 µs | −3.86 µs | −0.32 | 4/36 |
| 1 | Offers within 3% | −0.02 µs | −5.71 µs | −4.92 µs | +0.07 | 3/20 |
| 8 | All quiet | −3.40 µs | −5.67 µs | −20.15 µs | +1.64 | 16/36 |
| 8 | Offers within 3% | −3.61 µs | −16.02 µs | −55.38 µs | +3.14 | 7/10 |

The 3% check keeps an original pair only if the larger actual offer
rate is at most 1.03 times the smaller. All ten qualifying eight-producer
pairs had lower p99.9 with yielding. Since yielding can change how many
sends get attempted, that subset alone cannot justify a default.

The median eight-producer p99.9 change was −30.54 µs in A–E and
−18.04 µs in F–J. Individual changes ranged from −816.83 to +583.67 µs.
In [A, trial 1](delay-2026-12-13/yield-a.csv), the maximum busy gap
fell from 580.21 to 99.75 µs, yet p99 rose from 93.00 to 103.29 µs
and completions dropped from 622,816 to 496,723. The reader's longest
pause cannot predict the experience of all scheduled sends.

Nine of ten processes met the [background CPU criteria](../ownership/README.md#reproduce-on-macos).
The [samples](delay-2026-12-13/background.csv) for process D exceeded the
build and test limit. Including D left the median eight-producer p99.9
change at −20.15 µs. Across 144 quiet trials, 23,019,961 scheduled sends
were missed, 21,043,746 returned `Full` and 99,936,293 completed.
Across all 160 trials every one of the 111,129,246 admitted IDs ran
exactly once and all mailboxes drained without faults.

## What the delay measures

The [earlier comparison](README.md) measured pauses between consecutive
handler entries with work known to be waiting. A long pause describes
the reader. The delay here belongs to an individual admitted message.
It includes any lateness starting the send, admission and queueing up
to the first timestamp in the synchronous handler. It excludes handler
work and reply delivery.

The [driver](../Program.cs) checks the drain and every admitted ID, then
reuses the outcome buffer to compute delays. For each recorded ID it
subtracts the scheduled arrival from the existing handler timestamp.
The schedule uses the trial start plus the ID times the half-second
duration divided by one million, in stopwatch ticks. The ID determines
the arrival even when producers run out of order. This adds no clock
reads or sorting to the measured interval.

The driver excludes the priming ask, sorts the individual delays once
per trial and uses nearest rank, rounding the percentile times the
sample count up to the next integer when necessary. The CSV column
`delay_p999_us` holds p99.9. Only admitted messages have a handler
timestamp. A caller that misses or refuses more sends can change the
population that reaches the handler.
The [timely entry comparison](Timely.md) counts all scheduled IDs
when measuring the share reaching the handler by each cutoff.

## Reproduce

From the repository root with Bash, the pinned SDK and uv, run

```bash
bench=benchmarks/actor-contention
root=$(bash "$bench/build.sh" control)
bash "$bench/ownership/run.sh" "$root" yield-{a,b,c,d,e,f,g,h,i,j}
uv run --locked python -B "$bench/summarize_yield.py" "$root" --quiet
```

For the [recorded runs](delay-2026-12-13/), replace `"$root"` in the
last command with `"$bench/yield/delay-2026-12-13"`. Pass `a b c d e`
or `f g h i j` before `--quiet` to compare batches. Omit `--quiet` to
include all processes. The [summary](../summarize_yield.py) can also
read the previous replay files separately. They have no delay data.

The actor sources were at `590fa65c66c2` with this benchmark driver
on Apple M4 Max, 16 logical CPUs, macOS 27.2.1 ARM64, SDK 11.0.100,
.NET 10.0.14, Release JIT defaults and workstation GC. The two callers
shared an uninstrumented binary without external services or metric
listeners. Each process warmed up both callers at both producer counts,
then ran four adjacent pairs per count, alternating order. Each trial
used a fresh capacity-64 mailbox, one million scheduled IDs and a
target of two million sends/s. Each `Full` ended that send with no
retry. The alternative caller requested one `Thread.Yield()` per refusal.
