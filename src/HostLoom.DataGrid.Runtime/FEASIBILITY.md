# Reproduce a grid feasibility case

The opt-in runner exercises the public TLS SDK against three independently stoppable member
processes in the selected [local Linux ARM64/overlayfs fixture](ENVIRONMENT.md). It records
observations and capacity refusals. Numerical service targets are unset; a completed run is
execution evidence, not performance acceptance or production qualification.

## Before running

Use the repository's locked Python environment, Docker with native ARM64 Linux, and a restored
local NuGet cache. The runner builds the toolchain described in the environment profile. Each execution
creates a new isolated container with two CPU quota, two GiB memory/no swap, no external network
and separate member directories. Build servers are shut down before starting the load driver.
The source snapshot and artifacts are private local files.
Do not run competing builds or benchmarks when collecting measurements. Other host activity
and Docker Desktop scheduling remain uncontrolled and must be considered when comparing runs.

Print the full plan without starting Docker:

```bash
just data-grid-feasibility-plan
```

It contains 27 cases: batches 1/32/128, concurrency 1/16/64, and seeds 17/29/43. Each full case
requests 100000 initial key writes, sixty seconds of warmup and a 300-second sample. Execute
one coordinate at a time, retaining every repeat, refusal and incomplete result:

```bash
uv run --locked python -B scripts/run-data-grid-feasibility.py \
  --execute --batch-size 128 --concurrency 1 --seed 43 \
  --report-dir /tmp/grid-feasibility-new-case
```

Use a new report directory for every execution. For runner validation, add `--smoke`: this uses
256 keys, one second of warmup and a five-second sample. Smoke is explicitly labeled and must
never be reported as the full workload. The runner accepts no external endpoints or existing
containers. It verifies ownership and removes only its exact container on exit/interruption.

## Optional process GC budgets

Add `--bounded-memory` to select the experimental `shared-2g-bounded-gc-v1` profile. The
container still has two GiB/no swap and two CPU quota. Only the load driver and member runtimes
receive explicit GC heap hard limits; restore/build processes use their normal configuration:

| Process | GC heap hard limit |
| --- | --- |
| Load driver | 192 MiB |
| Each of three members, including restarted members | 448 MiB |
| Sum of the four limits | 1536 MiB |
| Remaining container budget, unassigned | 512 MiB |

The runner sets `DOTNET_GCHeapHardLimit` with hexadecimal byte values (`C000000` and `1C000000`).
A [GC heap hard limit](https://learn.microsoft.com/en-us/dotnet/core/runtime-config/garbage-collector#heap-hard-limit)
bounds GC heap/bookkeeping commit, not process RSS or total container memory. The remaining
512 MiB is not a reservation: native allocation, JIT, stacks, TLS, file cache and kernel charges
also consume the container budget. Earlier/more frequent collection can reduce throughput or
still fail to accommodate live/transient objects. This is an experiment, not a production GC
policy, a service NFR or established 100000-key capacity.

Without the flag, the profile is `runtime_defaults`. Reports record the selected profile and
effective runtime budgets. The validator requires the expected driver budget and observations
from all three correctly budgeted members before accepting bounded-profile evidence. Keep
profiles separate when comparing results; do not combine their measurements into one matrix.

## Workload and limits

All keys are 32 bytes, all values 1024 bytes with a self-checking SHA-256 payload. The fixed
seed selects reproducible key sequences. Each worker uses its own SDK/session and one outstanding
invocation. Four new reads alternate with one new Put; unresolved writes retry the same encoded
command, session and sequence before any newer mutation. Retries can change the observed
read/write invocation ratio. This is closed-loop load: slow replies reduce arrivals and can hide
overload latency. No open-loop arrival model or coordinated-omission correction is claimed.

Even keys use Never expiration; odd keys use relative sixty-second TTL. Population writes Never
keys first, then TTL keys, using four setup SDKs and a separate setup principal. It acknowledges
every initial write or records infeasibility. Acknowledged population is not a claim that all
100000 keys were simultaneously live: TTL starts at each write. There is no refill during
warmup/sample, so expired reads can miss and writes can recreate keys. Values returned by reads
are checked outside invocation timing. Batch size applies to individual keys per SDK request;
all keys in a write batch use the same expiration kind.

The fixture explicitly configures one map at 100000 keys/128 MiB within the existing group
100000-key/256-MiB ceiling. Runtime admission limits remain active: 64 sessions/principal,
eight outstanding operations/principal, eight client starts/second at a listener, and SDK
limits of eight calls, two connection starts/second, three attempts and five-second deadline
per instance. Setup and workload use separate synthetic principals with the same map grants.
These byte quotas charge logical state, not managed heap or resident memory; see the
[resource inventory](RESOURCE_LIMITS.md) for the remaining storage, snapshot and transport ceilings.
High requested concurrency does not imply high admitted throughput. Refusals and unknown
outcomes are observations, not successful operations or permission to raise production limits.

## Measurement definitions

Each phase retains every started SDK invocation, including cancellation and late completion.
The stopwatch surrounds `ExecuteAsync`, including SDK queueing/retry/network/actor time but
excluding request construction, checksum validation and raw-file serialization. Individual
invocation durations use microseconds. p50/p95/p99 use nearest rank of individual observations,
never averages divided by batch size. Successful, all normally returned calls (including
refusals), and resolved logical writes have separate distributions. Late or cancelled calls
are excluded from percentiles and counted as censored. Empty distributions contain null values.
Logical write latency includes retries, but a write originating in warmup and resolving in the
sample is excluded from the sample's logical distribution and remains in raw observations.

Request throughput is successful in-window SDK invocations divided by requested phase seconds;
item throughput multiplies by processed batch items. Successful reads include misses. Item
rejections make a call unsuccessful. Failure rates divide by **all started invocations**, including
late/cancelled calls: unknown means `OutcomeUnknown`; refusal means a returned failure with
`MayHaveBeenAdmitted == false`; error includes cancellations, returned failures and item failures.
SDK timeout counts come from the dedicated `hostloom.datagrid.client.timeouts` counter, which
excludes caller cancellation. Unknown outcomes are not inferred to be timeouts. The counter
listener is active only during its measured phase.

One-second samples record client/member process RSS, cumulative CPU time, raw Linux `/proc/PID/io`
counters, member store-directory bytes/file counts, and container cgroup memory current/peak
bytes and OOM events. The cgroup peak includes the preceding build; event increments and member
samples identify changes during load. Missing/racing processes/files are
recorded as unavailable. CPU deltas can be derived from cumulative observations; RSS sums can
double-count shared pages. Directory bytes are not physical disk writes or free space, and
`/proc/io` is not network I/O. Network bytes, allocation profiles and complete GC pause distributions are not measured. Reported framework, server-GC and processor count describe the executing process;
JIT/tiering/PGO use image defaults. Monitoring/counter/checksum overhead is included in the load
process; raw call serialization occurs after each phase and can add an inter-phase gap.

The process sampler also records approximate managed bytes, cumulative all-thread allocation,
last-GC heap/committed/fragmented bytes, generation collection counts and cgroup `memory.stat`.
It queries a read-only probe command and never forces collection. Approximate managed bytes can
include garbage awaiting collection; last-GC values are not current live-object counts or peaks.
Allocation counters may lag. GC memory-load/available-memory observations belong to each runtime
and are not private reservations of the container budget. RSS, GC committed memory and cgroup
anonymous/file/kernel charges have different accounting and must not be added together.

The sampler also retains member role/term, leader hint, commit/applied/snapshot positions,
ready/stopped flags, and runtime/listener failure outer/base type and bounded base stack.
Exception messages and payloads are omitted. Status and failure fields are cached passive
observations, not an atomic state transition or a live quorum assertion. Probe request/response
bounds and resource rows use the driver's stopwatch timeline. GC/CPU counters restart with a new
PID; retained term and log positions are separate persistence state.
GC observations include cumulative pause milliseconds, last completed GC index, cumulative pause
percentage and the two pause durations associated with that GC. The
[cumulative pause duration](https://learn.microsoft.com/en-us/dotnet/api/system.gc.gettotalpauseduration?view=net-10.0) and
[last-GC fields](https://learn.microsoft.com/en-us/dotnet/api/system.gcmemoryinfo?view=net-10.0) are counters,
not a complete pause-event trace. Repeated GC indexes repeat the same last-GC observations;
several collections can occur between samples. Pause deltas can correlate with lost progress
but cannot alone assign causality or reconstruct every pause's timing.

`resolutions.jsonl` retains setup, settle and recovery SDK invocations outside the timed phases.
Each row has logical identity, mutation digest, phase, driver start/end seconds, returned failure
and physical attempt member/ID/submitted/wire-reply metadata. Request/value bytes are not retained.
Cancelled invocations have null attempt data because the SDK did not return an outcome; this is
not evidence of zero attempts or non-admission. Completed SDK outcomes expose their observed
attempts but no individual attempt latency. The journal flushes after each record and stops at
10000 records rather than truncating. Its hashing/serialization/flush overhead affects setup
and diagnostic workload feasibility, outside measured invocation durations.

After sampling, the runner drains unresolved identities within a bounded budget. It then writes
a canary, verifies application on all members, kills the current leader, and measures time to a
survivor's strong read with exact value/version and retained mutation replay. It rejoins that
member, abruptly stops all three and measures whole-group restart to retained replay/read.
Recovery is outside workload timing. These are elapsed observations, not RTO acceptance, power
loss, host failure or an arbitrary concurrent-history correctness proof.

## Reports and stop conditions

The environment artifacts include source archive/hash, pinned tuple, source/build log, test XML
and exact-container cleanup result. Additional files are:

| File | Contents |
| --- | --- |
| `plan.json` | Coordinate, smoke/full label, process memory profile, entrypoint hash and repeat seeds |
| `feasibility/case.json` | Effective limits, timing rules, phase summaries, rates, population/recovery results and case status |
| `feasibility/warmup-calls.jsonl`, `sample-calls.jsonl` | Per-invocation timings, outcomes, batch items, mutation sequence/digest and cross-phase resolution flags |
| `feasibility/resources.jsonl` | One-second process, member progress/fault, GC-pause and directory observations by phase |
| `feasibility/resolutions.jsonl` | Bounded setup/settle/recovery call and physical-attempt provenance |

The validator recomputes percentiles, throughput and failure accounting from raw observations
and rejects identity changes, missing diagnostics/attempt provenance, inconsistent counts and false smoke/full labels. Its controller
may execute successfully while the case is `infeasible` or `incomplete_budget`; inspect both
statuses in `report.json`. A completed case requires resolved writes and verified recovery.
Checksum/identity corruption, unexpected driver exceptions, failed/skipped driver, lost raw observations,
or failed ownership/cleanup fail execution. Partial population acknowledgements and the stopping phase are retained on failure. An interrupted
setup mutation may have been admitted; acknowledged progress is not rollback evidence.
`unresolved_mutations` counts timed workers, which have not started during population. Resolving
one immutable identity is bounded to 45 seconds; an expired resolution reports the last returned
failure separately from an enclosing deadline. Population is bounded to 300 seconds, identity drain
to 45 seconds, the case to 840 seconds and the container command to 900 seconds. Each phase
permits at most 100000 invocation records; reaching that bound stops rather than truncates.
The runner has no numerical service targets. The [December campaign](#december-2026-campaign)
records all 27 cases and the local review criteria. Service owners still need to decide
which targets apply to a deployment.

An increase in cgroup OOM-kill count after the driver's first resource snapshot immediately
cancels the case and reports `infeasible`. The triggering snapshot is flushed before cancellation.
The runner does not keep timing a baseline workload after an unintended OOM member loss.

## December 2026 campaign

On 24 December, all 27 full cases completed serially on one source snapshot based on
`4e9f0f4`. The client used the default reconnect budget. The snapshot also included the
0.23.0 package validation baseline and an internal constructor for a clock-controlled
diagnostic test. Each case used the bounded GC profile above, three processes in one
Linux ARM64 container, SDK 11.0.100 and .NET 10.0.15. All cases acknowledged 100000 initial
writes and completed both timed windows. This campaign is separate from the earlier runs below.

Each row gives the range across nine samples (three batch sizes and three seeds).
Latency columns show the range of per-case p99s. A logical write includes repeated SDK
calls for the same mutation and must start and resolve within the sample to enter its p99.

| Workers | Successful calls/s | Refused / started | Successful call p99 | Logical write p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1.997–2.003 | 0–0.17% | 515–529 ms | 0.51–0.90 s |
| 16 | 8.000–8.007 | 46.22–49.44% | 1534–1733 ms | 12.72–73.75 s |
| 64 | 7.993–8.003 | 83.15–83.38% | 1495–1725 ms | 21.20–107.02 s |

Batch 128 delivered 256 items/s at one worker and 1024–1025 items/s at 16 or 64.
The extra workers increased retries with little change in successful calls/s. At batch 32,
64 workers and seed 29, the write at p99 took 72 SDK calls (214 physical attempts).
The first 71 returned 53 quorum-unavailable responses and 18 redirects without possible
admission. The final call succeeded in 515 ms after 107.02 seconds of total logical latency.

Of 176383 sample starts, 48605 succeeded within the window and 127754 were refused.
All 12 unknown writes finished just after the sample cutoff. Each digest and request
number matched a completed settlement record. There were no SDK timeouts, item failures
or unresolved mutations. Leader loss to a verified strong read took 0.55–2.06 seconds.
Whole-group restart to verified replay and read took 1.11–2.58 seconds. All cases verified
both recovery paths. No member faults or cgroup OOMs were observed.

The local review required at least 99% in-window success, at most 1% refusals and zero
unknowns or SDK timeouts per sample. All 18 higher-concurrency cases missed both rate
criteria. The resource check reserved 10% of the two GiB for bursts and flagged increases
in cgroup memory-limit events. Sampled usage exceeded 90% in 25 cases and the event
counter rose in 15. File cache accounted for 450–738 MiB at the sampled usage peaks.
Individual process probes were incomplete in 76 of 8100 sample rows.

Keep the prototype experimental. The next measurement should test bounded caller admission
and retry pacing at the same listener limit, reporting the time spent waiting and the
logical write tail. Deployment targets, contextual Redis and Valkey workloads, alert delivery,
independent hosts and device durability remain open.

## Earlier development runs

Full-size capacity remains unqualified in this two-GiB fixture. Runtime-default attempts hit
cgroup OOM; bounded-GC attempts expose managed allocation failures without a cgroup kill. A
member's runtime can fail while its probe process remains observable. Captured member faults
invalidate workload feasibility even when the driver correctly records an `incomplete_budget`
case. A completed smoke does not resolve this constraint, and changed partial counts/timings
are not accepted capacity or throughput gains.

Publication readback compares disk bytes against the validated canonical snapshot through a
16-KiB buffer. The independent known-prefix check also uses the same canonical encoder as
snapshot capture, comparing forward bytes without creating a second full encoded image. Focused
10000-key checks retain about 33 KB of managed readback allocation; prefix-check overhead above
required reconstruction falls from 11.75 MB to 0.60 MB. Reconstruction itself still allocates
application state. The v1 golden bytes, semantic/digest checks and fresh Open validation remain.

Before the incoming handoff change, the full-size repeat acknowledged 78928 keys, then stopped during population with a
managed OOM during independent reconstruction/replay, before canonical comparison. No full-size
warmup, sample or retained recovery was completed. An allocation stack identifies where the
last request failed; it does not by itself identify the dominant retained memory owner. Changed
partial counts/timings do not establish supported capacity or a throughput improvement.

The [incoming snapshot handoff](RESOURCE_LIMITS.md#retained-result-and-snapshot-bounds) now
reserves one exact-byte image separately from ordinary control metadata and waits for actual
owner completion across cancellation. Nineteen focused Linux checks include a real TLS image
above 16 MiB, reopen/replay and credential/stop/fault ownership. The following full-size repeat
acknowledges 91216 keys, then stops during population with managed OOM in snapshot capture and
independent prefix reconstruction. No cgroup OOM kill or full-size warmup/sample/recovery occurs.
This closes the former incoming admission defect; it does not establish aggregate memory fit.

Those attempts motivated retained-owner/overlap measurements and the verifier change below.
Independent prefix/disk checks remain. Partial counts are not a throughput comparison. Both
process profiles remain unqualified until full workload, catch-up and recovery evidence exists.
Lifetime/last-GC pause observations provide context, not a complete event trace or service target.


A subsequent store change makes the independent prefix verifier borrow read-only value slices
from its already selected immutable snapshot. It rebuilds its own keys, indexes and replay state;
public restore and entry/snapshot reads retain copy isolation. For the same 10000-key/1024-byte
case, known-prefix Persist allocation falls from 14.44 MB to 4.04 MB. This is an allocation
observation, not full-size workload acceptance. Capture, candidate validation, metadata and replay
still allocate; the unchanged full coordinate and recovery gates remain necessary.

The corresponding unprofiled full-size repeat stops during population at 98640 acknowledged
writes, with managed OOM in exact snapshot capture on two members. It completes no full-size
warmup/sample/recovery and records no cgroup OOM kill. That result motivated bounded encoded content across every runtime layer, described below.
Numerical targets and production capacity remain open.

Runtime snapshot content now uses immutable owned blocks at most 64 KiB through capture,
ordered SHA, canonical comparison, logical section parsing, disk write/readback/fresh Open and
peer send/assembly. Public GetContent remains an explicit contiguous copy; runtime paths do
not call it. Ordinary restore still copies values; the independent store verifier borrows
within a block and copies crossing values once. V1 golden bytes and all semantic/digest/disk,
retry/authority and actual-completion ownership checks remain. The 11.15-MB shape regression
now retains byte arrays at most 65536 bytes, with bounded block metadata; this does not bound
aggregate application/image/verifier/native memory.

The corresponding full repeat acknowledges 99664 initial writes, then stops in population
with managed OOM during the temporary semantic-validation application/value/tree reconstruction
on two members. It completes no full warmup/sample/recovery and records no cgroup OOM kill.
The subsequent validation change uses the shared v1 parser to scan candidate snapshots. It
checks digest, identity, ordering, versions, quotas and sessions while advancing over bounded
value payloads. The independent prior-prefix verifier still reconstructs and replays durable
state. First validation of a 10000-entry image on macOS ARM64 allocated 161520 bytes after the
change, down from 14243528 bytes on the original implementation.

The full repeat for batch 128, concurrency 1 and seed 43 completed in the same bounded-memory
fixture. It acknowledged all 100000 initial writes, finished warmup and sampling, settled
pending identities, and verified leader-loss and whole-group recovery. The 300-second sample
had 599 successful calls within the window out of 600 started. Cgroup OOM counters remained at
zero.

The concurrency 16 follow-up used the same batch, seed and memory profile. It acknowledged
100000 writes and settled all outstanding mutations. A member hit managed OOM while capturing
a compaction snapshot during the sample, with zero cgroup OOMs or OOM kills. The precheck that
requires all three members to apply the recovery canary failed, leaving the intentional
leader-loss and whole-group restart checks pending. The sample includes time spent in a degraded
quorum and recorded 2376 in-window successes and 2324 refusals out of 4701 started calls.

After the live Raft application began sharing immutable published value bytes, the same
concurrency 16 case completed population, both timed windows, settlement and both recovery
checks. The sample had 2400 in-window successes and 1942 refusals out of 4342 calls.
The run recorded zero OOMs, runtime faults or unresolved mutations. Cgroup memory reached
the fixture limit. An earlier attempt on this build ended early with expired sessions
after macOS idle sleep. The completed attempt used `caffeinate -i` on the host.

The concurrency 1 repeat completed on the value-sharing build with the same batch, seed and
fixture limits. At concurrency 1 the sample delivered 1.98 successful requests/s with p99
590.18 ms and one refusal out of 594 calls. At concurrency 16 the sample delivered 8.00
successful requests/s with p99 1781.76 ms and 1942 refusals out of 4342 calls. Both runs
verified leader-loss recovery and whole-group restart with zero unresolved mutations.

At concurrency 64, the same workload also delivered 8.00 successful requests/s, with 11795
refusals out of 14195 calls (83.09%) and p99 1717.80 ms for successful calls. All 51 pending
mutations settled, and the leader-loss and whole-group restart checks verified retained replay.
The run recorded zero member faults or OOMs.

At concurrency 1 and seed 43, batches 1, 32 and 128 each delivered about two successful
requests/s on the same executable inputs and fixture. They processed 2.00, 63.89 and
253.01 items/s, respectively. All three runs verified both recovery checks and recorded
one sample refusal and zero unresolved mutations.

At concurrency 16 and seed 43, batches 1, 32 and 128 delivered 7.97, 7.93 and 8.00
successful requests/s and processed 7.97, 253.87 and 1024.00 items/s, respectively.
Refusal rates were 45.96%, 45.51% and 44.73%. Batch 32 recorded one unknown outcome.
All three runs settled pending mutations and verified both recovery checks.

Seven of 27 workload combinations completed on the archived build that required three
voters.

The current build with configurable voter counts completed its first workload combination
with three voters, batch 128, concurrency 16 and seed 43. Both builds delivered 8.00
successful requests/s and verified recovery after leader loss and whole-group restart.
The current run recorded 45.75% refusals and 18455 cgroup memory-limit events, compared with
44.73% and 3974 in the archived run. Both recorded zero OOMs or member faults.

Batch 32 completed with three voters and the same executable inputs, concurrency and
seed. It delivered 7.98 successful requests/s and 255.47 items/s with 45.81% refusals.
It settled all eight pending mutations and verified both recovery checks. It recorded
6227 cgroup memory-limit events and zero OOMs or member faults.

Batch 1 completed with the same executable inputs, three voters, concurrency 16 and seed
43. It delivered 8.00 successful requests/s and 8.00 items/s with 46.60% refusals and
7958 cgroup memory-limit events. It settled all six pending mutations and verified both
recovery checks.

Batch 128 also completed at concurrency 64 with three voters and seed 43 on the same
inputs. It matched concurrency 16 at 8.00 successful requests/s, with 11750 refusals out
of 14150 calls (83.04%). It settled all 58 pending mutations and verified both recovery
checks with zero OOMs or member faults.

At concurrency 1, batch 128 and seed 43 completed on the same three-voter inputs. It
delivered 2.00 successful requests/s and 255.57 items/s with one refusal out of 600
calls. It verified both recovery checks and recorded zero unresolved mutations, OOMs or
member faults.

At concurrency 64 and seed 43, batches 1, 32 and 128 delivered 7.97, 8.00 and 8.00
successful requests/s and processed 7.97, 256.00 and 1024.00 items/s, respectively.
Refusal rates were 83.24%, 83.15% and 83.04%. The runs recorded 5669, 6677 and 18878
cgroup memory-limit events through sampling. All three settled pending mutations,
verified both recovery checks and recorded zero OOMs or member faults.

At batch 32 and seed 43, concurrency 1 delivered 2.00 successful requests/s and
64.00 items/s, with one refusal out of 601 calls. Concurrency 16 and 64 delivered
7.98 and 8.00 successful requests/s, with refusal rates of 45.81% and 83.15%.
All three verified both recovery checks and finished with zero unresolved mutations,
OOMs or member faults.

Batch 1 at concurrency 1 completed the nine seed-43 combinations on the configurable
voter count build with three voters. It delivered 2.00 successful requests/s, with one
refusal out of 601 calls. Across the three batch sizes, concurrency 16 and 64 both
delivered 7.97–8.00 successful requests/s. Refusal rates ranged from 45.75% to 46.60%
at concurrency 16 and from 83.04% to 83.24% at concurrency 64. All nine runs verified
both recovery checks and finished with zero unresolved mutations, OOMs or member
faults.

At batch 128 and concurrency 16, seeds 17, 29 and 43 delivered 8.00, 7.95 and 8.00
successful requests/s and processed 1024.00, 1018.03 and 1024.00 items/s with three
voters on the same build. Refusal rates were 46.37%, 46.17% and 45.75%. All three
settled pending mutations, verified both recovery checks and recorded zero OOMs or
member faults.

At batch 128 and concurrency 64, seeds 17, 29 and 43 delivered 7.94, 7.92 and 8.00
successful requests/s, with refusal rates of 83.18%, 83.25% and 83.04%. During the
sample, the cgroup memory-limit event counter increased by 24645, 8650 and 12880,
respectively. Seed 17 recorded one unknown write outcome, and settlement confirmed
the mutation completed. All three runs settled pending mutations and verified both
recovery checks with zero OOMs or member faults.

At batch 128 and concurrency 1, seeds 17, 29 and 43 delivered 1.98, 1.99 and 2.00
successful requests/s. Each recorded one refusal (0.17%) on a read that returned
after the sample window. All nine batch-128 cases verified leader-loss and whole-group
recovery with zero unresolved mutations, OOMs or member faults.

At batch 32 and concurrency 16, seeds 17 and 43 delivered 8.00 and 7.98 successful
requests/s, with refusal rates of 46.38% and 45.81%, respectively. Seed 17 settled
all five pending mutations and verified both recovery checks with zero OOMs or
member faults. That build completed sixteen of 27 workload cases.
