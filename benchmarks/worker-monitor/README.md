# Serial worker monitor replay

How long does a worker wait while a monitor announces changes to other
workers? The [offline replay](replay.py) checks a serial poll timeline and
reports delays by tenant and one-based position in the registry scan.
It uses integer timestamps throughout. It runs without a registry, live
notifications, an actor system or a wall clock.

## Synthetic example

In the first [fixture](synthetic.json) poll, cleanup takes 1 ms. The
monitor observes the first worker at 2 ms and awaits its send before
asking for the next worker. Shortening that send by 48 ms moves the
second worker's observation and completion forward by exactly 48 ms.

| First send | Second worker observed after poll start | Poll start to completion | Observation to completion | Source change to completion |
| ---: | ---: | ---: | ---: | ---: |
| 50 ms | 53 ms | 55 ms | 2 ms | 65 ms |
| 2 ms | 5 ms | 7 ms | 2 ms | 17 ms |

Timing only the second worker's send misses the entire delay. Its source
changed 10 ms before the poll began. The third worker has an unchanged
snapshot and receives no notification.

Across three polls, seven observations produce three successful sends,
one ordinary failure and three unchanged observations. The monitor saves
each changed snapshot **before** awaiting the send. After the failure in
poll two, poll three suppresses an identical observation. The monitor
forgets absent workers after enumeration without sending a removal.
Worker `w3` therefore receives a new notification when it returns with its
original snapshot in poll three.

These times are inputs and arithmetic on a synthetic trace. They establish
how serial waiting affects later positions. They cannot establish production
frequency, acceptable freshness or the benefit of switching to actors.

## Check against the running monitor

Two independent runs of the serial monitor at revision `a568f65` used the
same four scans and a controlled clock. The registry and notification
client were test doubles. The real poll loop body and notification service
ran unchanged. Each run started with an empty snapshot map. These traces
are separate from the three-poll example above.

| First send | Second worker observed | Second send finished | Third send finished | First poll finished |
| --- | ---: | ---: | ---: | ---: |
| [50 ms](monitor-50ms.json) | 53 ms | 55 ms | 58 ms | 59 ms |
| [2 ms](monitor-2ms.json) | 5 ms | 7 ms | 10 ms | 11 ms |

All times are relative to poll start. The second and third sends each
took 2 ms from observation to completion in both runs. Applying the
2 ms cap to the 50 ms trace reproduced the independently recorded
short run across all four polls, including the per-position summaries.

Each run made nine observations of four workers and attempted six sends.
In poll two, the send for `w2` failed and the monitor continued to `w4`.
In poll three it suppressed the unchanged `w2` snapshot and announced
`w3` again after its absence from poll two. The last scan was empty.
The [regression checks](test_replay.py) verify the send sequence, both
completion clocks, unchanged observations and removals.

The test driver invoked each poll directly at one-second intervals.
Only the active task count varied within a worker's snapshot. The
recordings describe controlled server calls. They provide no evidence
about timer overruns, live traffic or client delivery.

## Hosted polling across missed intervals

The next experiment ran the hosted service and its periodic timer at
`a568f65`. The [schedule](hosted-schedule.json) records six one-second
timer callbacks and every source change, including changes absent from
the poll traces. With the first send held for 3.25 seconds, **three
callbacks produced one catch-up poll**. The first poll began at 1,000 ms
and finished at 4,256 ms. Cleanup ran once during that poll. The next
cleanup began immediately at 4,256 ms, then at 5,000 and 6,000 ms.
The short-send control ran cleanup at all six ticks.

The second worker started at snapshot `s1` at 900 ms. It changed to
`s2` at 1,500 ms, `s3` at 2,500 ms and `s4` at 4,500 ms. Two registry
test doubles read the second worker at different points in the scan.
Times below are for the notification of `s3`.

| First send and registry read | Second worker snapshots sent | Poll start to finish | Source change to finish | Observation to finish |
| --- | --- | ---: | ---: | ---: |
| [2 ms, scan start](hosted-scan-2ms.json) | s1, s2, s3, s4 | 5 ms | 505 ms | 2 ms |
| [3,250 ms, scan start](hosted-scan-3250ms.json) | s1, s3, s4 | 5 ms | 1,761 ms | 2 ms |
| [3,250 ms, when yielded](hosted-yield-3250ms.json) | s3, s4 | 3,255 ms | 1,755 ms | 2 ms |

With the snapshot taken at scan start, the first poll finished sending `s1`
at 4,255 ms, when it was 3,355 ms old. The catch-up poll sent `s3`
just 6 ms later. Reading the worker when yielded let the first poll
send `s3` directly. Both delayed runs skipped `s2` before any send
attempt. All attempted sends succeeded.

**Recovery.** In every run, the monitor finished sending `s4` at 5,005 ms, 505 ms
after the change, and suppressed the unchanged observation at 6,000 ms.
Track source change time and unobserved updates alongside poll duration.
The 5 ms catch-up result alone hides most of the wait.

The test driver advanced the timer queue at each second and used a
separate clock for work between ticks. Cleanup, each registry read and
scan completion cost 1 ms each. Sends after the first cost 2 ms. Poll
start is entry to cleanup. No virtual time passed between scan completion
and poll return. The two read policies illustrate how registry behavior
affects visibility. Neither establishes the deployed registry's behavior.
Use the recorded short run for comparison. The replay's first-send cap
keeps poll starts and snapshots fixed, so it cannot simulate missed ticks.

## Reconcile source changes

Use the [reconciliation tool](reconcile_changes.py) with the full polling
trace and an independent schedule for the same tenant. From the repository
root, run the three hosted cases with the same five scheduled changes.

```sh
bench=benchmarks/worker-monitor
for run in scan-2ms scan-3250ms yield-3250ms; do
  uv run --locked python -B "$bench/reconcile_changes.py" \
    "$bench/hosted-$run.json" "$bench/hosted-schedule.json" || break
done
```

| First send and registry read | Sent | Failed | Skipped before observation |
| --- | ---: | ---: | --- |
| 2 ms, scan start | 5 | 0 | None |
| 3,250 ms, scan start | 4 | 0 | `w2` at `s2` |
| 3,250 ms, when yielded | 3 | 0 | `w2` at `s1` and `s2` |

Both held runs missed `s2` before the monitor could attempt a send.
Retrying failed sends alone cannot recover it. The scan-start run also
sent a stale `s1`. Whether the application needs every transition or
only the latest state affects how to interpret these results.

**Inputs.** Supply the complete [schedule](hosted-schedule.json) on the
same relative clock and with the same pseudonyms as the trace. Pass
`--tenant t1` to choose a monitor when the trace has more than one.
`ticks_us` must contain strictly increasing timer timestamps. Each entry
in `changes` needs a worker, snapshot and source time in microseconds,
strictly increasing per worker. The tool rejects clocked observations
that have no exact match on all three fields.

**Reading the JSON.** Each scheduled change contributes once to `counts`.
The first matching observation supplies its outcome (`sent`, `failed`,
`disabled` or `unchanged`). The report retains subsequent observations
with their poll numbers and scan positions. An unchanged repeat after a
failed send leaves the original failure visible. A send records server
completion only.

An unobserved change counts as `skipped` only if a newer version of that
worker was observed within the trace. At a cold start on the first timer
tick, the latest version already present for each worker is in scope.
Other unmatched changes before the trace, changes after it and changes
without a newer observation remain `unknown`. Observations without a
source clock appear in `unclocked_observations`. If one could be the
first sighting of a change, its outcome remains `unknown` with reason
`missing_source`. The bounded recorder omits source times, so its exports
alone cannot establish which changes were skipped.

## Bounded per-worker dispatch

The [dispatch tests](../../tests/HostLoom.Actors.Tests/WorkerMonitorDispatchTests.cs)
drive a test scanner with the same [six timer ticks and five changes](hosted-schedule.json).
Each of four cases runs twice, once with a local actor per worker and once
with a bounded channel per worker. The scanner reads the latest snapshot
at each tick and offers changes with `TryTell` or `TryWrite`. Both calls
report admission immediately. Each channel has one reader that awaits
the same handler used by the actor. A separate signal from the handler
records completion of the simulated notification.

Run all 32 dispatch checks from the repository root.

```sh
dotnet test --project tests/HostLoom.Actors.Tests/HostLoom.Actors.Tests.csproj \
  --configuration Release -- --filter-class '*WorkerMonitorDispatchTests'
```

With the first worker held across ticks 2, 3 and 4, both serial controls
ran four polls and missed `w2` at `s2`. On the original schedule both
dispatch paths scanned all six ticks. Worker `w2` completed `s1`, `s2` and
`s3` in order **before** the test released `w1` at 4,252 ms on the
virtual clock. It completed `s4` after release.

The counts in both tables apply to each implementation separately.

| Case | Offers | Accepted | Full | Completed at drain |
| --- | ---: | ---: | ---: | ---: |
| Capacity 3, hold only `w1` | 5 | 5 | 0 | 5 |
| Capacity 1, also hold `w2` through tick 3 | 6 | 5 | 1 | 5 |

Capacity counts queued messages per worker. In the second case, `w2`
was handling `s1` with `s2` queued when its queue refused `s3`.
The scanner remembers the last **accepted** snapshot. After releasing
`w2` and waiting for `s2` to complete, the test advanced to tick 4.
The scanner saw `s3` again and admitted it.

### When a newer snapshot replaces a refused change

Two more cases move only the source time of `w2`'s `s4` from 4,500 ms to
3,500 ms in memory. Both hold `w1` through tick 4 and `w2` through tick 3.
The scanner made 12 observations across the two workers and saw all five
distinct changes in each case. The counts below cover both workers.

| Capacity per worker | Offers | Full | Superseded before admission | Accepted | Completed at drain |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 5 | 1 | 1 | 4 | 4 |
| 2 | 5 | 0 | 0 | 5 | 5 |

With capacity one, tick 3 saw `s3` but the queue was full. By tick 4,
`s4` had replaced `s3` in the registry. The refusal and supersession refer
to the same change. The worker completed `s1`, `s2`, `s4` in order.
With capacity two, the queue held both `s2` and `s3` while `s1` was
running. The worker completed all four versions in order. In both cases
`s4` completed before `w1` was released. All admitted work drained with
zero discards.

**Retrying the current snapshot can skip an observed transition.**
The extra queue space covered this particular burst. A consumer that
requires every transition needs a way to retain or replay refused changes.

### Actors and channels under the same holds

**Independent queues were sufficient for progress in all four cases.**
The tests compared every observation and offer, including its tick and
admission result, then checked completion order before release and after
drain. Actors and channels agreed throughout. Both missed the same
superseded change at capacity one.

The shutdown checks held the first handler with a second change queued.
A third offer returned full. After shutdown began, another offer returned
stopped. Shutdown waited for the handler to resume and both accepted
changes completed in order. The channel owner explicitly closed its writer
and awaited the reader. The actor system handled those steps for its mailbox.

These are ordering checks with a manually advanced clock. They establish
no latency or resource advantage for either implementation. The serial
controls come from the recorded hosted service. The paired tests exercise
neither a live registry nor client receipt.

### Notification failures and handler faults

The [failure tests](../../tests/HostLoom.Actors.Tests/WorkerMonitorDispatchTests.Failures.cs)
use the same gated handlers and a queue capacity of two.

**Handled send failure.** The handler caught an `IOException` while
announcing `w2` at `s3`. Both implementations attempted `s3` once.
The scanner had already recorded its admission, so it suppressed the
unchanged `s3` at tick 4. Both workers subsequently processed `s4` and
shut down cleanly. The failed notification received no automatic retry.

**Unexpected handler fault.** The handler threw while processing `s1`
with `s2` queued. The test waited for the owner to observe the fault
before offering `s3`. The queue had room for another change in all cases.

| Worker | What happened to `s2` | Offer of `s3` | How the owner learned of the fault |
| --- | --- | --- | --- |
| Local actor | Discarded before execution | Stopped | Handle completion raised `ActorFaultException` with the original cause |
| Channel with explicit cleanup | Removed and counted as discarded | Stopped | Consumer task raised the original exception |
| Channel without cleanup | Remained queued | Accepted | Consumer task raised the original exception |

The actor closed its mailbox and counted the fault and discard. To obtain
the same behavior with a channel, the test consumer closed its writer,
removed pending entries and rethrew the error. The owner observed the
failed task and removed that reader from the active set. In both cases,
the other worker completed a new notification and shutdown joined it.

Without that cleanup, the failed reader left a writable channel. The test
closed the writer and recovered both stranded entries for inspection.
Neither entry ran. An application that needs recovery must also decide how
to reconcile a possibly partial effect of `s1` and the unstarted `s2`.

### Replacing a failed worker

The [recovery tests](../../tests/HostLoom.Actors.Tests/WorkerMonitorDispatchTests.Recovery.cs)
model an owner replacing a failed actor or channel reader. Worker `w2`
recorded a simulated external effect for `s1` and then threw. The owner
observed the fault and the discard of queued `s2` before starting a new
worker. The old reference rejected offers both before and after replacement.
Worker `w1` completed its own update during recovery.

The scanner remembers which worker instance accepted each snapshot.
When the instance changes, the scanner reads the current state from the
[source schedule](hosted-schedule.json) and offers it even if the previous
instance accepted the same version. Unchanged peers keep their history.
Both implementations produced the same completion order.

| Fresh read on the virtual clock | Current state | Versions completed by the replacement |
| --- | --- | --- |
| 2,100 ms | `s2` | `s2`, `s3`, `s4` |
| 2,900 ms | `s3` | `s3`, `s4` |

The source changed to `s3` at 2,500 ms. In the later case, the replacement
skipped the discarded `s2`. Both runs reached `s4` and drained accepted
updates in order. **A fresh read restores the latest state but can miss
intermediate transitions.** The tests deliberately leave the effect of
`s1` in place. A real owner would need independent evidence of that
effect before deciding whether to retry it.

### Removal and return during recovery

The [removal cases](../../tests/HostLoom.Actors.Tests/WorkerMonitorDispatchTests.Recovery.cs)
start with the same fault and discarded `s2`. They add registry scans
between ticks 2 and 3. The scanner can observe workers as the registry
yields them. It clears an absent worker's admission history only after
the registry finishes enumerating.

| Virtual time | Registry result | Effect in both dispatch paths |
| --- | --- | --- |
| 2,100 ms | Scan failed after yielding `w1` | Kept the history of `w2` |
| 2,200 ms | Complete scan returned only `w1` | Removed the history of `w2` |
| 2,300 ms | Still only `w1` | No further removal or replacement |
| 2,400 ms | `w2` returned with `s2` and a fresh source time | Started a replacement and admitted `s2` once |
| 2,450 ms | Both snapshots unchanged | No new offers |

The failed reference stayed closed. The unchanged peer completed its
original notification once. Shutdown waited for the replacement to
finish `s2` and drain `s3` and `s4` in order. These tests cover a worker
that had already terminated when the registry stopped listing it.

### Return while a worker is draining

The [drain tests](../../tests/HostLoom.Actors.Tests/WorkerMonitorDispatchTests.Drain.cs)
hold `w2` inside its first notification, `s1`, with `s2` queued. A complete
scan at 2,200 ms confirms removal. The scanner closes admission to that
worker and tracks its completion without waiting inside the scan.

At ticks 3 and 4 the registry yields `w2` at `s3` again. The scanner records
both observations and defers dispatch for that key. Worker `w1` appears
later in the scan and completes an update introduced at 2,900 ms while
`w2` is still held. The original worker then finishes `s1` and `s2` in order.

**Only a scan that begins after the old worker finishes can create its
replacement.** Both local actors and bounded channels produced these
results on the virtual clock.

| Next action | Versions completed by the replacement |
| --- | --- |
| Read at 4,100 ms | `s3`, then `s4` |
| Read at 4,900 ms | `s4` only |
| Begin shutdown before releasing the old worker | No replacement. Shutdown waits for both accepted changes. |

The registry changed to `s4` at 4,500 ms. The later read skipped `s3`
because the scanner consults current state after the drain. The stale
reference stayed closed even while the new handler was running. These
checks cover successful drains under controlled holds. They provide no
deadline for a stalled handler.

### Fault during worker drain

The [same tests](../../tests/HostLoom.Actors.Tests/WorkerMonitorDispatchTests.Drain.cs)
also simulate a send that takes effect before the handler throws. The
sender cannot tell whether `s1` took effect. On both paths, the owner
observes the original failure, accounts for the discard of queued `s2`
and records `s1` as uncertain before releasing the worker key.

A stale read at 4,050 ms returns `s1` again. The scanner makes no offer
and creates no replacement. A fresh read at 4,100 ms starts a replacement
with `s3`, followed by `s4`. Waiting until 4,900 ms yields only `s4`.
The old reference stays closed. If shutdown starts while `s1` is still
held, it waits for the handler and reports the failure without starting
a replacement.

The test scanner remembers the exact worker, snapshot and source timestamp
in memory. An application must decide how to reconcile uncertain sends
with its destination, especially across a process restart.

## Heartbeats in the dashboard's in-memory registry

The hosted monitor at `a568f65` also ran with the dashboard's own
`InMemoryWorkerRegistry`. **The first poll saw the latest heartbeat when
it reached the second worker.** Its notification finished 1,755 ms after
the heartbeat, even though the send itself took 2 ms.

The test registered two workers at 900 ms. It labeled the first worker
actually yielded by the registry `w1` and the other `w2`. It called
`HeartbeatAsync` on `w2` at 1,500, 2,500 and 4,500 ms. Each
[immediate registry read](hosted-heartbeats.json) confirmed the new
heartbeat timestamp. Status, active tasks and processed count stayed
constant. The monitor enumerated the registry directly through a recorder
that forwarded each worker as it arrived.

| First send | Snapshots sent for w2 | Age of s3 at completion | Matching poll trace |
| --- | --- | ---: | --- |
| 2 ms | s1, s2, s3, s4 | 505 ms | [Short control](hosted-scan-2ms.json) |
| 3,250 ms | s3, s4 | 1,755 ms | [Read when yielded](hosted-yield-3250ms.json) |

During the hold, `s2` was present in the registry until `s3` replaced it.
The monitor reached `w2` at 4,253 ms and finished sending `s3` at 4,255 ms.
The [scan-start simulation](hosted-scan-3250ms.json) instead sent the
stale `s1` at that point. With the actual registry, the catch-up poll
suppressed the unchanged `s3`. Both runs finished sending `s4` at 5,005 ms.

The normalized traces matched the linked files byte for byte, including
when the registration order was reversed for the held run. Ten repeats
in fresh processes reproduced the same results. These observations apply
to two workers, a controlled clock and the in-memory registry. They give
no ordering guarantee for concurrent enumeration or other storage providers.

## Heartbeats through shared in-memory storage

**The dashboard could read each new heartbeat immediately, while a scan
already in progress still returned an older value.** At revision `a568f65`,
two `WorkerRegistry` instances shared one `InMemoryStorageProvider` in
one process. The writer registered and updated workers. The reader ran
the hosted monitor's cleanup and enumeration, and verified every write
with a direct lookup. The provider and both registries used the same
clock for heartbeat time, retention and cleanup.

The test kept the [same schedule](hosted-schedule.json). When the
monitor reached the second worker, the test compared the open scan's
heartbeat with a direct lookup and a new scan at the same virtual instant.
The [2 ms control](shared-2ms-visibility.json) agreed on all six polls.
Only the first poll of the [3,250 ms hold](shared-3250ms-visibility.json)
showed a difference. All times below are milliseconds from the start
of the trace.

| Poll start | Worker observed | Open scan heartbeat | Direct lookup | New scan heartbeat |
| ---: | ---: | ---: | ---: | ---: |
| 1,000 | 4,253 | 900 | 2,500 | 2,500 |
| 4,256 | 4,259 | 2,500 | 2,500 | 2,500 |

This provider collects the query results before yielding the first
worker. The monitor finished sending the old `s1` at 4,255 ms, then
finished sending `s3` at 4,261 ms in the catch-up poll. The dashboard's
own [in-memory registry](hosted-yield-3250ms.json) went directly to
`s3` at 4,255 ms. Both missed `s2` and returned to the same cadence for
`s4`. Measuring only the age of `s3` (1,761 versus 1,755 ms) would hide
the extra stale notification.

The shared provider reproduced the [short](hosted-scan-2ms.json) and
[held](hosted-scan-3250ms.json) scan-start traces byte for byte. Ten
repeat processes also reproduced the held result with registration
order reversed. These are controlled server-side observations for this
provider. They do not measure network latency, client delivery or other
storage providers.

## Bounded poll recording

The [C# recorder](WorkerPollRecorder.cs) collects the serial monitor's
own observations and send outcomes. It is an opt-in benchmark tool.
The [four-poll export](recorded-example.json) shows a failed send,
suppression of the unchanged snapshot, removal and reappearance.

Use one recorder per tenant and attach it before the first poll of a
new monitor. Pass a monotonic `TimeProvider` and positive limits for
polls and total observations. The controlled runs allowed eight polls
and 16 observations. Choose limits for the workload being studied.

1. Begin a scope at poll entry with the refresh interval and effective
   notification setting. Record cleanup completion.
2. Record each worker as the registry yields it. Pass the same snapshot
   value and change decision the monitor uses. Record send start and
   success or failure only when a notification is attempted.
3. Mark enumeration complete, record removals and commit the scope.
   Dispose the scope even when polling fails or is cancelled.
4. After the monitor stops, check `CompletedPolls` and `StopReason`.
   Call `Export` with the source revision and selection method. Use
   `fixture` for synthetic data. Export serializes the retained polls
   in memory. The caller chooses where to save the JSON.

**Bounds and gaps.** Hitting a limit, interrupting a poll, seeing a
duplicate worker in a scan or encountering an identifier longer than
256 characters stops recording. A change to the poll configuration also
ends the window. Only the complete prefix remains available. The monitor
continues its normal work after recorder overflow. No export is available
if the first poll was incomplete. Keep the stop reason with the results
because a truncated window can miss the busiest poll.

**Privacy and interpretation.** The recorder temporarily maps worker IDs
and snapshot values to local tokens. It clears that mapping when recording
stops or the window is exported. Each export uses tenant `t1`, assigns
worker tokens in observation order and numbers distinct snapshots per
worker. The same token in another recording can refer to a different
worker or state. The recorder writes no raw IDs, exception messages,
payloads or absolute times. It omits `source_us` because a change in
worker status or task count can occur independently of the last heartbeat.
Treat timestamps and pseudonyms as sensitive even after export.

**Verification.** A disposable integration at `a568f65` ran with the
original monitor, with the recorder unset and with it attached. The
[comparison](check_recordings.py) checked all 11 controlled scenarios
across the three builds. The independent traces were byte-identical.
The exports matched after renumbering observed snapshots, excluding
independently supplied source times and comparing removals as sets.
These checks use simulated time and establish no CPU or memory budget.

## Extract a peak window

Run the [extractor](extract_peak.py) from the repository root. On success
it writes a replayable v1 trace to stdout and a JSON selection report to
stderr. Check the exit status before using either file. On failure,
stderr contains the error.

```sh
bench=benchmarks/worker-monitor
out=$(mktemp -d)
uv run --locked --quiet python -B "$bench/extract_peak.py" "$bench/recorded-example.json" \
  --selection most_changes > "$out/window.json" 2> "$out/selection.json"
cat "$out/selection.json"
uv run --locked python -B "$bench/replay.py" "$out/window.json"
```

In this synthetic example, poll 2 has two changes, one failed send and
one successful send. The window contains polls 1 through 3. The report
uses one-based poll numbers from the input, inclusive at both ends.

Choose a peak independently for each tenant with `--selection`.

- `most_observations` counts all workers seen, including unchanged ones.
- `most_changes` counts first sightings and changed snapshots, including
  failed and disabled notifications. Removals do not count.
- `longest_poll` uses the full duration in microseconds (`end_us`).

The default follows the input selection for captures and uses
`most_observations` for synthetic traces. Synthetic windows retain
`selection: fixture`. The report records both the input and applied
methods. The earliest maximum wins and `tied_peaks` counts all maxima.

By default the extractor keeps one complete poll on either side. Use
`--neighbors 0` for the peak alone or increase the count for more context.
`missing_before` and `missing_after` count requested polls beyond the
input boundaries. The extractor validates the full trace, preserves its
clock and rebuilds the starting snapshot map from the last preceding
scan, or uses the original map if the window starts at poll 1. Failed
sends still advance snapshots. Removed workers disappear. The extractor
checks every retained poll against the full replay before writing output.

The v1 trace omits the recorder's stop reason. When available, pass
`--stop-reason t1=poll-limit` with the actual tenant and reason, once
per known tenant. The report sets `source_truncated` to `true` for
`poll-limit`, `observation-limit`, `interrupted`, `invalid-worker` or
`configuration-changed`, to `false` for `exported` and to `null` when
unknown. Even a clean export can miss a peak outside the recorded interval.

## Compare notification delays

Add `--compare-delays` to include a per-tenant `delay_comparison` in the
selection report. The replayable window stays identical. From the repository
root, compare the longest poll with its neighbors in each hosted scan.

```sh
bench=benchmarks/worker-monitor
out=$(mktemp -d)
for ms in 2 3250; do
  uv run --locked --quiet python -B "$bench/extract_peak.py" "$bench/hosted-scan-${ms}ms.json" \
    --selection longest_poll --compare-delays \
    > "$out/window-$ms.json" 2> "$out/report-$ms.json" || { cat "$out/report-$ms.json" >&2; break; }
  cat "$out/report-$ms.json"
done
```

In both synthetic runs, poll 1 was the longest and had no preceding
neighbor. The second worker's times below are in milliseconds. The JSON
uses integer microseconds.

| First send | Poll | Earlier sends | Other time before observation | Observation to finish | Poll to finish | Source to finish |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2 ms | 1 (peak) | 2 | 3 | 2 | 7 | 107 |
| 2 ms | 2 | 0 | 3 | 2 | 5 | 505 |
| 3,250 ms | 1 (peak) | 3,250 | 3 | 2 | 3,255 | 3,355 |
| 3,250 ms | 2 | 0 | 3 | 2 | 5 | 1,761 |

In the held-send run, waiting on the first worker accounts for the entire
3,250 ms difference in poll-to-finish time. The catch-up poll still finished
1,761 ms after the source changed. Its 5 ms poll-to-finish time excludes
the wait before that poll started.

Each poll lists its original number, counts of sent, failed, disabled and
unchanged observations, and a separate removal count. `with_source` counts
sent and failed attempts with a known source timestamp. For each attempt,
the extractor checks that these three intervals sum to `poll_to_finish_us`.

- `prior_send_us` includes all earlier send intervals, even failed attempts.
- `other_before_observation_us` includes cleanup, registry work and all
  other gaps before the worker was observed.
- `observation_to_finish_us` includes any wait before the worker's own send
  starts and the time until it succeeds or fails.

When both polls sent successfully at the same one-based scan position, the
neighbor row includes `peak_minus_neighbor` for each interval and the total.
A positive difference means the peak took longer. Check `same_worker`
before interpreting a position comparison as a worker comparison.
The source-to-finish difference appears only when both timestamps are known.
Missing positions and unsuccessful pairs have no difference. Server send
completion gives no evidence of client receipt.

## Reproduce

From the repository root with uv and the locked Python environment, run

```sh
bench=benchmarks/worker-monitor
uv run --locked python -B "$bench/replay.py" "$bench/synthetic.json"
uv run --locked python -B "$bench/replay.py" "$bench/synthetic.json" --first-send-cap-us 2000
uv run --locked python -B "$bench/replay.py" "$bench/recorded-example.json"
uv run --locked python -B "$bench/test_replay.py"
```

The second command limits the first attempted send in each synthetic poll
to 2,000 µs, leaving shorter sends unchanged. It shifts subsequent events
in that poll by the saved time. It preserves all other gaps, outcomes,
snapshots and poll start times. It rejects a shift that puts an observation
before its known source change. Captured traces always use recorded times.
The [replay tests](test_replay.py), [peak selection tests](test_peak.py)
and [reconciliation tests](test_reconcile_changes.py) run in `just python-check`.

To compare the two recorded monitor runs alone, run
`uv run --locked python -B benchmarks/worker-monitor/test_replay.py MonitorTraceTests`.

For the hosted traces, run
`uv run --locked python -B benchmarks/worker-monitor/test_replay.py HostedMonitorTests`.
Pass any of the three hosted poll files to `replay.py` for the detailed
report. The [source reconciliation](#reconcile-source-changes) uses the
separate schedule to account for changes missing from the polls.

## Trace format v1

Use the fixture as a complete JSON example. Export only pseudonyms and
relative timing. Keep the mapping, raw registry data and production traces
outside the repository. The parser rejects unknown and duplicate fields.
It checks identifier syntax. The exporter is responsible for replacing
identifiers and stripping sensitive data.

- Set `version` to 1 and `revision` to the 7–40 lowercase hexadecimal
  digits of the monitor source revision. For `kind: capture`, use
  `selection` to record how the operator chose the peak poll
  (`most_observations`, `most_changes` or `longest_poll`). Include adjacent
  complete polls. Use `kind: synthetic` with `selection: fixture` for examples.
- Each entry in `monitors` represents one tenant and one uninterrupted
  monitor lifetime. Set `tenant` to a stable token such as `t1`,
  `interval_us` to the effective positive poll interval and `enabled` to
  whether the monitor can send real-time updates. Supply its `initial`
  map of worker to snapshot tokens immediately before the first poll.
  Use an empty map for a cold start.
- Use integer microseconds. Poll `start_us` and optional observation
  `source_us` share a nonnegative trace clock. Choose its origin before
  the earliest source change. All other event offsets are relative to
  their poll start. Keep each tenant's `polls` ordered and nonoverlapping.
  Use actual starts even when a long poll delays the next one.
- Record cleanup completion in `cleanup_us`, enumeration completion in
  `scan_end_us` and poll completion after removals in `end_us`.
  Include every yielded worker once in `observations`, in registry order,
  even for unchanged workers. An empty scan has an empty array.
- Each observation has `worker`, `snapshot`, `at_us` and a boolean
  `changed`. Use tokens like `w2` and `s3`. All tokens use their indicated
  prefix and a positive decimal integer without leading zeros. Preserve
  snapshot equality for each worker across status, active task count,
  processed count and last heartbeat. First sightings count as changes.
  Include `source_us` only when the change time is known.
- For every changed worker with updates enabled, include a `send` with
  `start_us`, `finish_us` and `outcome` of `sent` or `failed`. Omit
  `send` otherwise. An ordinary failure lets the poll continue. Exclude
  cancelled or incomplete polls and start a fresh trace after a gap.
  List exactly the previously known workers absent from this scan in
  `removed`.

## Read the report

Each poll includes its duration, scan time excluding cleanup and recorded
send intervals (`scan_work_us`), removals and observations. Each observation
shows its snapshot token and cumulative time awaiting earlier sends
(`prior_send_us`). Attempted sends include elapsed time to finish from
poll start, observation and,
when available, source change. A successful send ends at the server's
notification completion. Client receipt remains unmeasured.

Per tenant, `by_position` counts sent, failed, disabled and unchanged
observations, omitting zero counts. Nearest-rank p99s use successful
notifications only and include the sample count for each clock. Inspect
failed attempts separately in the poll rows. The example has at most two
successful samples per position, so its p99 is simply the maximum.
