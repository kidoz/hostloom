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

## Reproduce

From the repository root with uv and the locked Python environment, run

```sh
bench=benchmarks/worker-monitor
uv run --locked python -B "$bench/replay.py" "$bench/synthetic.json"
uv run --locked python -B "$bench/replay.py" "$bench/synthetic.json" --first-send-cap-us 2000
uv run --locked python -B "$bench/test_replay.py"
```

The second command limits the first attempted send in each synthetic poll
to 2,000 µs, leaving shorter sends unchanged. It shifts subsequent events
in that poll by the saved time. It preserves all other gaps, outcomes,
snapshots and poll start times. It rejects a shift that puts an observation
before its known source change. Captured traces always use recorded times.
The [tests](test_replay.py) also run in `just python-check`.

To compare the two recorded monitor runs alone, run
`uv run --locked python -B benchmarks/worker-monitor/test_replay.py MonitorTraceTests`.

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
shows cumulative time awaiting earlier sends (`prior_send_us`). Attempted
sends include elapsed time to finish from poll start, observation and,
when available, source change. A successful send ends at the server's
notification completion. Client receipt remains unmeasured.

Per tenant, `by_position` counts sent, failed, disabled and unchanged
observations, omitting zero counts. Nearest-rank p99s use successful
notifications only and include the sample count for each clock. Inspect
failed attempts separately in the poll rows. The example has at most two
successful samples per position, so its p99 is simply the maximum.
