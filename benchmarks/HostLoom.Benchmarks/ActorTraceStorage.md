# Local actor trace context storage

A burst with one W3C parent can now share one immutable snapshot. The
[mailbox](../../src/HostLoom.Actors/ActorCell.cs) tracks the last admitted
snapshot until the next admission, an empty read or discard. Waiting sends
can reuse the previous waiter's snapshot or the mailbox snapshot. The
[comparison](../../src/HostLoom.Actors/ActorTrace.cs) requires equal trace
and span IDs, flags and trace state. A new parent still gets its own
snapshot. A refused offer no longer constructs one.

## Measuring a full mailbox

Run this from the repository root in an isolated Release process.

```sh
dotnet build benchmarks/HostLoom.Benchmarks -c Release -p:RestoreLockedMode=true
dotnet run -c Release --project benchmarks/HostLoom.Benchmarks --no-build --no-restore -- --actor-trace-storage
```

The [storage runner](ActorTraceStorage.cs) holds the first turn and fills
the mailbox with 16,384 integer messages. It then offers 16,384 more
immediate sends to the full mailbox and parks 16,384 internal waiting sends.
After release it checks refusal counts, FIFO completion, waiting admission
and each sampled parent. All three cases keep the same prebuilt set of
32,768 producer activities alive. Disabled uses distinct producers with no
actor listener. Shared uses one producer throughout. Distinct uses a
different producer per delivered message. Both listener cases decline
every sample.

- **Allocated bytes** cover the synchronous portion of each send on the
  calling thread, including channel growth. Activity creation, switching
  parents and draining the queue are outside those readings.
- **Retained bytes** use changes in managed heap size less fragmentation
  after blocking compacting collections. The full queue is compared with
  the empty queue. The waiting list is incremental to the full queue.
  These process-wide estimates exclude fixed actor setup, including the
  additional snapshot reference on each actor. The envelope still contains
  one reference. The runner forces collections and is unsuitable for timing.

## Storage results

After a warmup, each process runs six [measured trials](ActorTraceStorage-2026-12-12.csv)
per case, rotating the order. Each cell below shows the original and revised medians across
12 measured trials per version, rounded to the nearest byte.

| Parent | Queued B/offer | Refused B/offer | Waiting B/offer | Full B/slot | Additional B/waiter |
| --- | ---: | ---: | ---: | ---: | ---: |
| Disabled | 64 → 64 | 0 → 0 | 224 → 224 | 32 → 32 | 224 → 224 |
| Shared | 112 → 64 | 48 → 0 | 272 → 224 | 80 → 32 | 272 → 224 |
| Distinct | 112 → 112 | 48 → 0 | 272 → 272 | 80 → 80 | 272 → 272 |

For a shared parent, the full mailbox retained about 60% less memory per
slot. The first snapshot is shared across the burst, so its cost per offer
rounds to zero. Accepted messages with distinct parents still incur the
48-byte cost. The [trace tests](../../tests/HostLoom.Actors.Tests/ActorTraceTests.cs)
check that a waiting send retains the flags and trace state present at send
time and that a live queue allows the original producer and its baggage
to be collected.

## Concurrent traffic

The separate [catalog workload](ActorTracing.md#reproduce-the-comparison)
uses four independent producers. Interleaving and empty reads reduce the
opportunity to reuse snapshots. The [raw traffic trials](ActorTraceTraffic-2026-12-12.csv)
include 24 trials per row per version. These figures are medians, with
each trial's p99 based on individual completed messages from just before
the send to handler entry. Allocations cover the entire process through
drain, including refused sends. The traffic workload runs without forced
collections.

| Owners | Turn | Sampling | B/offer | Completions/s | Refused % | p99 µs |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 16 | Sync | Disabled | 14.6 → 14.7 | 127,854 → 127,670 | 0.00 → 0.00 | 45.0 → 46.0 |
| 16 | Sync | Declined | 61.4 → 49.5 | 127,599 → 127,781 | 0.00 → 0.00 | 49.6 → 51.4 |
| 16 | Sync | Recorded | 387.4 → 373.3 | 127,570 → 127,647 | 0.00 → 0.00 | 63.3 → 63.4 |
| 16 | Yield | Disabled | 134.7 → 134.7 | 127,813 → 127,745 | 0.00 → 0.00 | 62.3 → 61.0 |
| 16 | Yield | Declined | 192.9 → 181.1 | 127,756 → 127,749 | 0.00 → 0.00 | 65.9 → 68.2 |
| 16 | Yield | Recorded | 520.9 → 508.5 | 127,758 → 127,686 | 0.00 → 0.00 | 81.9 → 86.3 |
| 1 | Sync | Disabled | 0.8 → 0.8 | 47,348 → 47,451 | 62.82 → 62.93 | 41.7 → 44.6 |
| 1 | Sync | Declined | 48.8 → 1.5 | 43,485 → 42,561 | 65.94 → 66.56 | 48.4 → 47.2 |
| 1 | Sync | Recorded | 149.0 → 100.2 | 38,998 → 38,349 | 69.48 → 69.94 | 70.0 → 66.6 |
| 1 | Yield | Disabled | 35.2 → 35.4 | 34,301 → 34,491 | 73.15 → 73.00 | 65.7 → 65.9 |
| 1 | Yield | Declined | 83.5 → 35.8 | 34,393 → 34,059 | 73.12 → 73.30 | 81.9 → 82.6 |
| 1 | Yield | Recorded | 171.8 → 122.4 | 34,388 → 33,832 | 73.08 → 73.51 | 89.5 → 87.8 |

For 16 yielding owners with sampling declined, median allocation per offer
fell 6.1%. The middle 50% of trials went from 192.9–193.0 to 180.6–182.0
bytes. Recorded turns used 2.4% fewer bytes per offer. Every offer completed
with 16 owners. Throughput was limited by the offered rate.

The change also adds a capacity check for traced sends. The recorded
16-owner yielding p99 rose from 81.9 to 86.3 µs, with overlapping middle
ranges of 73–91 and 76–193 µs. With one owner, bursts exceeded mailbox
capacity in every mode. In the synchronous declined case, refusals rose
0.62 percentage points and completions/s fell 2.1%. Timing differences
remain inconclusive. The reason to share snapshots is the reduction in
managed allocations and retained queue memory. Neither workload measures
an external exporter or establishes production capacity.

## Comparison setup

The 2026-12-12 runs used an Apple M4 Max with 16 logical CPUs and 48 GiB
RAM, macOS 27.2.1 arm64, SDK 11.0.100, .NET 10.0.14, workstation GC and
default JIT settings. The original actor code was revision `1dbb7e43c971`
with the same benchmark assembly access as the revised build.

To reproduce the matched runs, build both versions with the storage
runner above and the benchmark friend assembly grant. Keep one Release
benchmark directory and switch only the actor assembly and symbols.
For each version run `dotnet HostLoom.Benchmarks.dll --actor-trace-storage`
and `dotnet HostLoom.Benchmarks.dll --actor-tracing` in separate fresh
processes. The order was `base-a`, `share-a`, `share-b`, `base-b`.
Each linked CSV combines the four outputs for that workload, omitting
comment lines and adding a run identifier. All 72 storage and 576 traffic
trials passed the built-in checks. Each recorded traffic completion had
one stopped span, totaling 1,266,061 before and 1,265,765 after sharing.
