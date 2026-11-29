# HostLoom.DataGrid.Runtime

Experimental, non-packable integration of the internal Raft actor, file store and TLS peers.
An internal client receiver now connects the separate authenticated listener to actor admission,
with the TLS-bound principal supplying session ownership. There is no dependency-injection host
or production support claim. Internal Propose/Read calls are local test entry points. Both three-actor and opt-in three-process Linux tests communicate over actual loopback TLS
and retain separate owned directories. The process runner is test infrastructure. The selected [local Linux ARM64/overlayfs environment](ENVIRONMENT.md)
records ownership, clock/storage/security assumptions and a reproducible process/TLS qualification
runner. It does not qualify independent-host or device/power-loss behavior.
The opt-in [feasibility runner](FEASIBILITY.md) plans the workload matrix and records raw SDK,
resource and recovery observations; numerical acceptance targets remain unset.

Construction takes ownership of the supplied store and listener, including when startup fails
before transport creation. Rollback stops that listener and releases the directory; a separate
listener causing a bind conflict stays owned by its caller. An explicitly supplied shared security
context remains externally owned on failure and after normal shutdown. Linux regression cases
cover member/configuration mismatches, invalid routes and an occupied port, then retry from the
same selected generation, authenticate over peer TLS and restart after repeated safe disposal.
These checks establish local ownership/retry behavior, not deployment readiness or a hard startup
or shutdown-time guarantee.

The runtime serializes all actor/application/storage access. It consumes persistence effects
through the file store, acknowledges their exact tokens after [v2 CURRENT frontier publication](../HostLoom.DataGrid.Storage/WAL_PUBLICATION.md), then sends
dependent replies. A write failure faults the actor and leaves admitted mutations uncertain.
Only a current-term quorum commit can complete an operation. Reads append fresh committed-time
barriers. Batch reads capture the ordered vector and grid time before the actor advances to the
next committed command; oversized responses fail with capacity instead of faulting the actor. A Ready diagnostic alone is not evidence that a quorum is currently reachable.

## Automatic maintenance

The owner checks compaction after each serialized action, at 1024 retained entries or 4 MiB of
encoded commands. Compaction captures only the committed prefix and preserves the uncommitted
suffix and local term/vote. Client admission reserves 128 entries and one maximum encoded
command below the hard 4096-entry/16-MiB log bounds. This permits bounded maintenance while
client admission is full; it does not guarantee progress without a majority.

At most once per second of monotonic owner time, the leader proposes two existing v1 commands:
time advancement, retiring at most 128 due sessions, and reclamation, inspecting at most 128
entries in the next map. The replicated map/cursor selection rotates across configured maps.
Normal Raft timer deliveries provide idle owner turns. Expired values remain charged until
reclaimed; live entries are never evicted. No session renewal or physical TTL accuracy is added.

Startup, periodic maintenance and compaction preparation collect batches of at most 32 obsolete
owned files through the store. A full batch defers compaction with Busy so cleanup can continue
on later turns. Publication leaves older files charged until a later collection. Each automatic
owner pass runs at most one collection batch; no separate task chain or cleanup queue is added.
Internal CompactAsync reports Published, Unchanged, Busy or TooLarge rather than silently
claiming publication; stopped/faulted owners fail the call. An oversized automatic image or storage failure stops the owner;
already admitted operations retain their uncertainty. File flush/deletion can block in the OS,
so the existing disposal wait does not become a hard cleanup deadline.

Snapshots share the existing 512-MiB v1 format ceiling across consensus, storage and transport.
Durable metadata transitions reuse successful validation of the same immutable snapshot and
configuration instance. The first validation scans the encoded fields with the shared restore
parser. It skips value copies and holds only the previous key, quota counters, a compact
version index and session nonce tracking. Restore materializes application state when a caller
needs it. The store independently reconstructs and replays its prior durable prefix for canonical
comparison.
Snapshot capture uses the exact v1 field widths and lazy owned blocks of at most 64 KiB.
Hashing, canonical comparison, logical image/section parsing, disk readback and peer assembly
walk these immutable blocks without creating a contiguous encoded image. A field or value
crossing a block copies at most its existing 64-KiB limit. The Raft application shares contiguous
value bytes after snapshot recovery, installation or durable acknowledgement of local
compaction. Rebinding on compaction preserves the live tree, versions and counters. Mutations
replace entries without modifying the immutable blocks. The prefix verifier rebuilds and
replays its own prior durable state, and ordinary restore owns its values. Public GetContent
materializes an independent contiguous copy. Blocks retain existing actual-completion ownership
and quotas.
The configured group quotas imply a conservative maximum encoded state of 291016890 bytes,
including map metadata/cursors, entries and all retained result vectors. This resolves the
former 8-MiB snapshot mismatch; it is not a measured heap, supported-capacity or latency claim.
Members must use matching builds. Do not mix these prototype limits with older 8-MiB members;
deployment, downgrade and production resource qualification remain separate work.

## Committed change history

The runtime retains a server-local history of keys changed by committed writes,
removals and physical expiry reclamation. Rejected conditionals and retained
retries add no record. History records carry the committed index and key, and
each page reports the runtime's applied grid time. A page contains at most 128
changes.

The owner retains at most 4096 records and charges at most 4 MiB of key bytes and
record metadata. It prunes entries aged 30 seconds on the next append or poll.
A cursor binds to one map and one runtime generation. A poll starts at the
current tail when no cursor is supplied. A cursor outside retained history
returns an explicit gap and the current tail for re-establishing a baseline.
Snapshot installation that jumps over unapplied entries resets the generation.
Local compaction keeps it.

Authenticated [client polls](../HostLoom.DataGrid.Client/README.md#poll-committed-changes)
use the ordinary bounded client path and obtain a fresh leader barrier. The runtime captures
the page and its applied index inside the same serialized commit turn. Each poll consumes
its own barrier. The [experimental cache store](../HostLoom.DataGrid.Caching/README.md)
uses these pages for opt-in L1 invalidation.

## Admission and lifecycle

Separate control/client queues reserve 256/128 items and 16 MiB each. Control receives at most
eight consecutive turns before an available local client gets a turn. Up to 128 local operations,
256 active timers and 64 diagnostic waiters are admitted. There is one sender worker and one
latest pending request per peer; replacing work cancels the preceding exchange rather than
building a chain of tasks. Correlation/term checks discard obsolete replies. Snapshot messages
refer to bounded immutable images and are encoded as individual 64 KiB chunks at the transport.
Incoming snapshot installation reserves one separate image slot and its exact encoded bytes,
up to the existing 512-MiB format limit. Only its 128-byte envelope uses the ordinary control
pool/queue; a second queued or executing install refuses. After posting, snapshot ReceiveAsync
waits for actual installation, cancelled dequeue or stop/fault drain, retaining the image and
awaiting transport/credential scopes despite caller cancellation. A started install can commit
after cancellation, leaving a sender without a reply uncertain. These logical bounds do not
establish physical memory capacity; see [resource limits](RESOURCE_LIMITS.md).
The shared queue component enforces both count and byte limits atomically and drains its
reservations on shutdown/fault. Within the client lane, authenticated principals have FIFO queues
and take one turn each in round-robin order. A new or returning principal joins the rotation's
tail. Queue counts release on dequeue; a separate operation reservation retains the charge
through queued, executing and pending consensus work. Each authenticated principal holds at most
eight operations/4 MiB within the shared 128-operation/16-MiB client budget. Trusted local
Propose/Read test calls share one FIFO and the global budget without the external-principal cap.
The TLS-bound identity selects the same budget for reads, mutations and both session operations
across credential generations; it is never a metric label.

Caller cancellation, disconnect or physical timeout cannot refund retained actor work. Canceled
queued actions release when dequeued without executing; pending charges release on a terminal
Raft completion or actual owner stop/fault drain. A terminal uncertain completion ends the wait's
reservation and does not prove rollback: log and replay state have separate lifetimes and limits.
Admission stops before cancellation is signaled. Failed queue insertion releases its reservation;
shutdown clears pending completions and releases each charge once. Empty identity accounting is
removed on release and bounded by at most 128 held operations. Encoded charges include requested
keys (including trusted single-key reads), or canonical committed commands, plus 128 bytes of
submission overhead. They exclude response/log/replay state, copies and managed heap overhead.

Control work also retains a separate 256-item/16-MiB charge from before enqueue until its action
finishes or is rejected during drain. This covers peer receives, snapshot authority observation,
local control calls, timer deliveries and peer-response deliveries. Dequeue, caller cancellation
or a peer physical deadline cannot refund an executing action that still owns its input. Thus
one executing item leaves room for 255 waiting items, even if its transport session has ended.
Client and control pools remain separate. Watcher waits, timer registrations, outbound sender
payloads and transport buffers have their own lifetimes; these counters do not bound total heap.
The anonymous `runtime.control.active`/`runtime.control.bytes` series report held control charges,
while queue series still report only waiting work. Zero charges do not certify full shutdown.

Peer transport disposal now joins registered outgoing invocations as well as accepted sessions
before disposing credential material or semaphore gates, including with a shared security owner.
Late sends throw a stopped IOException. The transport retains at most 16 registered outgoing
invocations inside its ownership tracker. The runtime still joins its sender workers first;
workers and final drain discard the latest pending payload, then clear sender/timer references.
There remains one active and one latest pending message per remote peer. Canceling a local send
does not prove rollback of a request or snapshot already being processed remotely.

Portable tests cover concurrent producers, byte/item saturation, principal churn and exact turn
ordering. Linux wire cases verify definite per-principal refusal and another principal's queue
admission during blocked persistence, alongside full-lane fault/shutdown cleanup. Further cases
retain a principal's share after canceled pending reads, reject all four request kinds over TLS,
allow a second principal and reuse the share after quorum recovery or a higher term. Blocked-WAL
cases distinguish caller timeout from actual operation release on recovery, stop or storage fault.
The anonymous `runtime.admission.active`/`runtime.admission.bytes` meter series observe retained
charges; queue series still count only waiting work and `runtime.operations.active` counts callers.
These overlapping boundaries must not be summed as independent operations or heap bytes. Zero
operation reservations do not establish completed transport/storage cleanup or expired replay state. This scheduling
rule does not guarantee fair socket/handshake admission, end-to-end completion or CPU time;
global request/pending limits, OS I/O and quorum availability still constrain progress. These
prototype budgets establish no production memory or workload capacity.

Local operations have an independent five-second physical deadline. A timed-out mutation is
OutcomeUnknown; a timed-out read is Unavailable. Caller cancellation after posting may also
leave a mutation admitted. Original logical session/request bytes stay caller-owned for retry;
the runtime does not regenerate them or replay through another backend. Retained results survive
leader change and file recovery. Process epochs must be positive and not reused by the owner
across restarts; wire attempts encode the epoch and monotonic sequence.

Authenticated snapshot progress removes stale authority and persists a higher term before
admission; complete installation uses the existing Raft matching/suffix and file-publication
rules. Already durable committed coverage can finish a retried/older image without rollback or
redundant publication. Snapshot RPC timers allow the selected 60-second transfer window.

Construction verifies store/member/configuration agreement, transfers store/listener ownership
and unwinds startup failure. An optional internal security context is shared with the client
listener so one reload publishes member credentials and client policy together. Keep that owner
alive until both runtime and client listener finish disposal; it owns captured certificate material.
Reload retires connections without rolling back work already admitted to the actor. Disposal
stops admission, cancels and joins timers, peer senders and TLS sessions, then releases storage.
Concurrent disposals join the same shutdown task. A ten-second wait reports a timeout if a
synchronous filesystem call cannot stop; the actor retains ownership until that call returns
and its cleanup actually finishes. This does not establish a hard OS-I/O shutdown bound.

Tests cover live election/replication/reads, one-node leader restart, retained-result retry,
whole-group restart, minority unavailability, uncertain write recovery and chunked snapshot
catch-up. Opt-in process cases kill a follower at three snapshot publication stages and verify
selected-generation recovery, majority progress and rejoin. The whole-group restart case kills every member in groups of one, two, and three after
an applied CAS loses its reply, then checks the retained identity through the SDK after restart.
These are local process crashes on a surviving filesystem. Separate live-actor tests cover atomic
credential publication, revocation, expiry and root replacement; process tests currently exercise
construction from the shared security owner.
Directed process histories overlap committed CAS/delete replies with competing conditional
operations and remove/recreate, then check automatic reply-loss retries and retained successful/
rejected results after failover. The response pause is a test-only control; actor commands remain
serialized and these cases do not cover arbitrary concurrent admission schedules.
Broader fault/partition schedules, deployment hosting, rolling credential orchestration,
telemetry, full resource/security qualification and workload feasibility remain required.


`DataGridRuntimeDiagnostics.MeterName` (`HostLoom.DataGrid.Runtime`) publishes fixed-label queue
item/encoded-byte deltas and refusals, local operation counts/active callers/duration, and
synchronous persistence duration. Start metric collection before construction to observe a full
up-down baseline. Labels contain fixed operation/outcome/lane/reason values only. These are local
caller and persistence-call observations, not unique committed-write counts or quorum readiness.
Canceled callers may leave admitted work; no-op persistence calls are included. No owner registry,
value/key/identity labels, exporter, tracing or complete operational telemetry is added.


Internal `Diagnostics` captures immutable local consensus positions, charged map counts/bytes and
limits, leader-observed replica acknowledgement/lag, cached successful storage publication state,
and historical successful actor read-barrier index/term. Reading the snapshot performs no actor,
network or filesystem work. Collections are bounded and read-only; publication timestamps reveal
cached observations during blocked work. Stop preserves final metadata and clears readiness/replica
observations. A local-ready hint and an old read barrier do not verify a currently reachable quorum.
Replica lag reflects historical validated acknowledgements, not fresh liveness or peer application.

Internal leader/applied-position waits share a separate 64-waiter ceiling. Excess registration
returns IOException to that caller while the actor continues. Cancellation covers both queued/
executing registration and the subsequent wait, so canceled registrations cannot consume a live
slot indefinitely. The next owner publication/registration removes completed entries; stop/fault
completes outstanding waits and clears their references. These waits do not reserve the retained
client-operation pool and do not establish quorum availability. Directed Linux checks freeze
election delivery and verify saturation/reuse, cancellation during publication and stop/fault
drain, including timer disposal and reopening the original directory.

Publication-driven gauges use bounded member/peer ordinals 0–2 and map ordinals 0–15. Equal ordinals
from multiple groups in one process collide; use per-runtime snapshots for unambiguous observations
or isolate group export resources. No group GUID, arbitrary map name, value/key label, callback
registry or automatic health integration is added. Expired entries remain charged until reclamation;
storage sizes describe the last successful publication, not current physical files after failure.


Definite refusal before actor enqueue returns `CapacityExceeded` (full shared/principal item/byte budget) or
`QuorumUnavailable` (stopped), with admission false. This applies to reads and side-effecting
session/mutation requests. Work already queued or possibly submitted retains conservative
uncertainty, and the SDK still accumulates uncertainty across attempts. No new wire code or
retry identity is introduced.

The actor owns final queue/cancellation-source disposal independently of `DisposeAsync`'s bounded
wait. Concurrent disposals join one cached ten-second wait; timeout does not release the store or
mean cleanup finished. Internal `Completion` observes actual actor/transport/storage/synchronization
cleanup after blocked work returns. A cached disposal timeout stays the result of that wait;
it does not prevent eventual cleanup. Stopped/faulted owners can be disposed after completion
without touching a disposed cancellation source. This does not interrupt arbitrary OS I/O or
establish a hard wall-clock shutdown guarantee.


## Operational telemetry

The [supported signal inventory](../../docs/reference/observability.md#experimental-native-grid-instruments)
describes the runtime, client, transport and storage meters. Added observations cover applied
result/item statuses, explicit SDK/submission/Raft deadlines, cached log/session/result charges,
map projections of group state/progress/recovery, physical expiry cleanup and polled process memory.
Labels use fixed outcomes and bounded configuration ordinals; payloads, map names, directories,
credentials and caller identities are excluded. Collect before construction for complete deltas.

Map recovery belongs to the whole group, and a local-ready hint is historical. Only a fresh strong
read establishes its own quorum result. The expiry gauge resets on application restore and can
include replay; it does not count all logically expired keys. Process memory covers the whole
process and is queried only at metric collection, while actor Diagnostics remains passive/cached.
Emission checks do not establish exporter delivery, resource budgets or production readiness.


The [effective resource inventory](RESOURCE_LIMITS.md) records each owner/scope, tighter admission
limits, refusal/release behavior, derived retained-result bounds and executable boundary checks.
These implementation ceilings are not process-memory, performance or recovery-time guarantees.
