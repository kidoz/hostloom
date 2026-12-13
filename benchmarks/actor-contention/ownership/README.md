# Producer lock ownership and reader CPU time

**With eight producers, the reader spent an estimated 57–61% of long
lock-entry time off CPU.** Recorded producer holds covered about 30% of
the same time, with more time in refused sends than accepted sends.
These periods overlap. We cannot tell how much time the reader spent
blocked on the lock versus waiting to run.

Keep the kernel unchanged. Test a producer yielding once after `Full`
without retrying the refused message. Use uninstrumented runs to check
whether more scheduled messages complete and gaps shorten. A drop in
refusals alone could mean senders missed more arrivals.

## Results on 2026-12-13

Seven of twelve processes met the background CPU criteria below.
In 19 rate-matched control pairs, eight producers completed **41.07%
fewer messages/s** than one (median paired change, range 24.28–47.10%
fewer). The earlier study used different runs and different actual
offer rates. This difference across studies does not establish a regression.

| Build | Pairs | Producers | Median offers/s | Median completions/s | Median Full |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control | 19 | 1 | 1,708,578 | 1,684,444 | 0.71% |
| Control | 19 | 8 | 1,725,380 | 1,007,019 | 41.70% |
| Profile | 17 | 1 | 1,835,044 | 1,340,043 | 26.97% |
| Profile | 17 | 8 | 1,811,884 | 778,689 | 57.14% |

The following shares apply only to long entries in the 17 matched
profile pairs. With eight producers, these entries took about 2.1% of
total elapsed time. They explain only part of the throughput difference.

| Producers | Entries | Total time | Accepted holds | Full holds | No recorded hold | Reader off CPU | Hold and off CPU | Neither |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,550 | 33.177 ms | 18.59% | 5.07% | 76.33% | 51.85–56.26% | 3.19–18.45% | 23.94–41.73% |
| 8 | 5,726 | 180.456 ms | 11.87% | 18.01% | 70.12% | 57.37–60.75% | 3.88–25.71% | 14.03–37.62% |

The pattern repeated across all six eight-producer trials per quiet
profile process, aggregated separately before matching. The off-CPU
estimates were 60.70–63.79% in [B](2026-12-13/profile-b.csv),
54.65–58.09% in [D](2026-12-13/profile-d.csv) and 52.97–56.45% in
[E](2026-12-13/profile-e.csv). In each process, recorded holds for
`Full` exceeded those for `Accepted` in total duration. This comparison
does not measure the cost of a single refusal.

**The probes had a substantial effect.** Matching each producer count
against its own control gave a median throughput reduction of 24.69%
with one producer (nine pairs, 16.24–34.59%) and 30.20% with eight
(eight pairs, 27.98–55.25%). The estimates include process variation.
Use the controls for throughput. The profile cannot establish that the
same time shares hold in an uninstrumented kernel.

The [raw files](2026-12-13/) include all 144 measured trials. The 84
quiet trials missed 11,435,965 scheduled sends. Of 72,564,035 attempts,
20,971,197 returned `Full` and all 51,592,838 admitted IDs ran exactly
once. Across all trials, all 80,218,881 admitted IDs drained without a
fault. The [background samples](2026-12-13/background.csv) excluded
controls C and D and profiles A, C and F from the quiet comparison.
Including all processes raised the matched eight-producer off-CPU range
to 65.94–68.62%.

## What the probes cover

The [earlier replay](../README.md) found long pauses while the reader
entered the shared mailbox lock. This follow-up narrows the denominator.
It measures successful **dequeue lock entries lasting at least 10 µs**
with the next send already acknowledged when the previous handler ran.
Shorter entries in a long gap fall outside this set.

[The patch](timing.patch) applies only to a temporary copy of the actor
kernel. Each producer records the existing timestamp inside the lock
and a second timestamp after admission, just before leaving the lock.
It saves the interval and the `Accepted` or `Full` result in a private
buffer after unlocking. After drain, [the probe](Ownership.cs) clips
these intervals to each qualifying reader entry. The lock makes the
recorded holds disjoint. They omit the edges of the critical section,
including unlock. **Uncovered time** has no recorded producer interval.
The lock could still have been held during some of that time.

The same reader thread reads the macOS thread CPU clock immediately
before the wall interval and again just after a long entry. CPU time
excludes both blocking and periods when the thread was ready but did
not run. The two cases cannot be separated here. In particular,
waiting on a contended lock can itself take the reader off CPU.

For each entry, let W be the wall interval, C the difference between
thread CPU readings and B an outer wall interval enclosing both clock
calls. The estimate for time off CPU runs from W − C − 0.2 µs to
B − C + 0.2 µs, clipped to zero through W. This allows for the cost of
reading the clocks and a 0.2 µs rounding allowance on a host reporting
42 ns thread clock resolution. Inconsistent readings allow the full
range. These are accounting bounds under those assumptions.

If H is the recorded producer time and L and U bound time off CPU,
the two can overlap by as little as max(0, H + L − W) or as much as
min(H, U). Time in neither category falls between max(0, W − H − U)
and W − max(H, L). This residual can include spinning, lock handoff,
unmeasured lock edges and probe costs. The analysis sums bounds **after**
intersecting each entry. Adding the producer and off-CPU percentages
would count some time twice.

## Reproduce on macOS

The run used the actor sources at `1e5f2eabd2bd` plus this harness,
Apple M4 Max, 16 logical CPUs, macOS 27.2.1 ARM64, SDK 11.0.100,
.NET 10.0.14, Release JIT defaults and workstation GC. No external
services or listeners participated. Use the repository root with Bash,
patch, the pinned SDK and uv. The original timing mode still uses
`build.sh` without arguments.

```bash
bench=benchmarks/actor-contention
root=$(bash "$bench/build.sh" ownership)
bash "$bench/ownership/run.sh" "$root" control-a profile-a profile-b control-b profile-c control-c control-d
bash "$bench/ownership/run.sh" "$root" profile-e control-e control-f profile-f
bash "$bench/ownership/run.sh" "$root" profile-d
uv run --locked python "$bench/summarize.py" "$root" a b c d e f --quiet
```

Profile D ran last because the host stayed busy on the first attempt.
For the saved results, replace `"$root"` in the last command with
`"$bench/ownership/2026-12-13"`. Omit `--quiet` to include every process.

[The runner](run.sh) waits for two readings two seconds apart with
aggregate CPU below 225% and recognizable builds and tests below 8%.
It samples other processes about once per second during each run.
One logical CPU counts as 100%. The quiet filter requires mean background
CPU at most 250%, peak at most 450% and build and test CPU below 8% in
every sample. This is a shared host. Brief interference can escape the
samples. A busy host can exhaust the start wait or leave too few quiet
processes to compare. Pass fresh process names to collect more samples.

The [driver](../Program.cs) uses the same capacity of 64, one million
scheduled sends over half a second, dedicated producer threads, one
warm-up per shape, six alternating trials per shape and full drain checks
as the earlier replay. Both builds prepare the same buffers. Controls
have no hooks in the mailbox. The [summary](../summarize.py) pairs
actual offer rates within 3% without reuse in each comparison. It
maximizes pair count, then minimizes total rate difference. Reported
changes are medians of paired changes. Time shares use summed durations.
