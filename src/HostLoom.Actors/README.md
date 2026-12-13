# HostLoom local actors

Use an actor when several callers need to update the same process-local state across asynchronous calls. One actor executes one message at a time, including across awaits. The actor kernel and its generic host adapter are experimental, non-packable .NET 10 projects.

A project that uses these experimental assemblies opts in to compiler diagnostic `HLMEXP001`.
The repository's experimental examples and tests scope this opt-in to their own project.

```csharp
await using var system = new ActorSystem(
    maxActors: 8, mailboxCapacity: 64, shutdownGracePeriod: TimeSpan.FromSeconds(2));
var owner = system.Spawn<int, int>(() => new CatalogCounter());
var count = await owner.Ref.AskAsync(3, TimeSpan.FromSeconds(1));
await owner.StopAsync();

sealed class CatalogCounter : IActor<int, int>
{
    private int _count;
    public ValueTask<int> ReceiveAsync(int observed, CancellationToken stopping)
    {
        _count += observed;
        return ValueTask.FromResult(_count);
    }
}
```

The optional `HostLoom.Analyzers` package reports `HLM0002` when you block on
`AskAsync`, `StopAsync` or `owner.Completion`. Use `await owner.StopAsync()` to
request shutdown and wait for cleanup. Use `await owner.Completion` to observe
termination without requesting shutdown.

`HLM0018` checks messages at `TryTell` and `AskAsync` calls for public writable
members on classes and common mutable collections. A record can still share
its array with the caller. Take an immutable snapshot before sending and
review nested data and replies separately. See the [rule's limits](../HostLoom.Analyzers/README.md#hlm0018).

`HLM0019` warns when `ReceiveAsync` calls an `async void` helper or creates a
void-returning async callback. For example, `Action update = async () => ...`
lets the turn finish while the update is suspended. Use `Func<Task>` and
`await update()` so the next message sees the completed update.

`HLM0020` warns when a handler discards work that can still access the actor.
For example, `_ = UpdateAsync()` can let the next message read stale state.
Await the update before returning. If you use `Task.Run` for independent
work, pass an immutable snapshot and keep the callback independent of the
actor instance. See the [discarded task checks](../HostLoom.Analyzers/README.md#hlm0020).

`HLM0021` warns when a handler sleeps or waits synchronously on a task.
Use `await Task.Delay(delay, stopping)` for a delay and await pending work.
This frees the thread while the actor retains the turn. Blocking on a recognized
HostLoom operation produces only `HLM0002`. See the [blocking checks](../HostLoom.Analyzers/README.md#hlm0021).

## Sending and receiving

| Operation or result | Meaning |
|---|---|
| `Spawn` or `SpawnAsync` | Reserve an actor position, then call the supplied factory. Supply a fresh, exclusively owned instance. Construction and cleanup count toward the limit. |
| `TryTell` returns `Accepted` | One immutable message entered this actor's FIFO. Each actor may hold the configured capacity plus one executing turn. |
| `Full` or `Stopped` | Admission failed. A tell returns the reason and an ask throws `ActorAdmissionException` with that reason. |
| `AskAsync` succeeds | The handler completed and returned this reply. Both request and response are passed by reference for reference types. |
| Ask timeout or caller cancellation | The caller stopped waiting. A previously admitted command keeps its place and may change state. Reconcile an uncertain mutation before retrying. |
| Unexpected handler failure | The executing ask gets `ActorFaultException`. The actor stops. Queued asks get `ActorTerminatedException`, and queued tells are discarded. Owner `Completion` reports the failure after cleanup. |
| `handle.StopAsync(token)` | Close admission and drain admitted turns. The token bounds this caller's wait. Existing references stay closed after replacement. |
| `system.StopAsync(token)` | Close the population and drain. At grace expiry, discard queued messages and signal active handlers. Resources remain owned until handlers exit and disposal completes. `DisposeAsync` joins that cleanup. |

FIFO follows successful admission order. Handlers must await work that touches private state. A handler waiting on a call chain back to itself prevents the awaited turn from running. Pass immutable data and grant callers only the references they may use. State lives in memory and disappears on process exit.

### Internal waiting send trial

The internal `TellAsync` trial lets a sender wait for mailbox space. The
public `TryTell` and `AskAsync` operations still refuse a full mailbox
immediately. Direct and hosted references share the same limit.

With capacity 10, an actor can have one active turn, 10 admitted messages
and up to 10 waiting sends. A further send returns `Full`. Each ordinary
dequeue admits the oldest remaining waiter before a new sender can take
the space. `Accepted` confirms admission. Execution can still fail or be
discarded during shutdown.

Cancellation before admission removes the send and cancels its wait.
After admission, the mailbox owns the message. Closing admission returns
`Stopped` to remaining waiters. Only admitted messages count toward queue
depth, queue delay and discards. A blocked handler can delay admission
indefinitely, so callers should bound the wait with a cancellation token.
[Waiting send tests](../../tests/HostLoom.Actors.Tests/ActorTellTests.cs)

### Internal priority stop trial

The internal owner operation `StopAfterCurrentTurnAsync` closes admission
and discards work that has yet to start. It can upgrade a graceful drain.
Public `StopAsync` still drains by default.

The active turn keeps its normal reply or fault. Queued asks receive
`ActorTerminatedException`, queued tells are discarded, waiting sends
return `Stopped` and pending watch notifications are dropped. The same
policy applies to attached children. Completion waits for active turns,
child cleanup and disposal. Cancelling a stop wait releases only that
caller. System grace expiry can still signal a running handler.

Priority controls which turn starts next. Settling the queue takes time
proportional to the backlog, and an active handler can delay completion.
[Priority stop tests](../../tests/HostLoom.Actors.Tests/ActorPriorityStopTests.cs)

### Internal restart and child ownership trials

An internal supervision experiment lets a mailbox replace a failed handler. The executing ask receives the handler fault once. A replacement gets fresh state and processes queued messages in FIFO order through the same reference. Each mailbox counts permitted restarts in a sliding time window. An attempt expires exactly one window after the fault that triggered it. When a fault arrives with no restart available, the actor terminates. Public spawn and public hosted registrations use the stop-on-fault behavior above.

After cleanup, the trial can delay replacement by a fixed interval or use capped exponential backoff with jitter. In exponential mode the first restart uses the initial ceiling. Each further grant doubles that ceiling up to the configured maximum. The runtime samples uniformly from the upper half of the ceiling in whole milliseconds, including both endpoints after rounding the lower bound up. For example, an initial ceiling of 7 ms and a cap of 19 ms give successive ranges of 4–7, 7–14 and 10–19 ms. The next grant starts over at 4–7 ms once a full restart window has elapsed since the last grant. Stopping the actor or system during either delay cancels the replacement, settles queued asks with `ActorTerminatedException`, and reports the handler fault through completion. [Restart contract tests](../../tests/HostLoom.Actors.Tests/ActorRestartTests.cs)

An internal parent–child trial reserves two positions in one local system. When the child exhausts its restart budget, the parent and child close admission together. The parent records the original handler fault even if its mailbox is full. Its active turn can finish, queued asks settle as never started, and parent disposal waits for child cleanup. Stopping the parent first closes both mailboxes for graceful drain. A later child failure reaches the parent through completion. [Parent escalation tests](../../tests/HostLoom.Actors.Tests/ActorEscalationTests.cs)

The internal named-child trial lets a live parent own several children. Names are case-sensitive and unique per parent across message types. A name contains 1–64 ASCII letters, digits, hyphens or underscores. The system checks system closure, parent closure, duplicate name and population capacity in that order. A failed factory frees both reservations. Handler replacement keeps the name and mailbox. After terminal completion the parent can reuse the name, and the old reference stays closed. [Named-child tests](../../tests/HostLoom.Actors.Tests/ActorChildTests.cs)

A named child's terminal fault is available on its handle. An open parent can continue serving other children. Once the parent closes, it joins every child still attached, including pending factories, and reports their cleanup failures before completing. Public lookup by name remains open.

### Internal sibling supervision

The internal trial lets an open parent choose one policy before adding children.
Public spawn and hosting still stop on fault.

| Policy | Handlers replaced after a fault |
| --- | --- |
| `OneForOne` | Only the failing child |
| `AllForOne` | The failing child and every other live child of that parent |
| `RestForOne` | The failing child and live siblings reserved after it |

An initial factory still in progress is outside the selection. Reusing a name
puts the new child last. Selected children finish active turns, dispose their
own handlers and rebuild independently. Overlapping requests for the same
replacement coalesce. New handlers wait for the selected siblings to finish
rebuilding or leave before reading the next message. One blocked factory can
therefore delay the whole group.

References, bounded admission and FIFO order survive replacement. Failed turns
are never replayed. Only a child's own faults consume its restart budget or
trigger backoff. Exhaustion closes the parent and its children. If cleanup or
construction fails during replacement, that child terminates, its queued asks
receive `ActorTerminatedException` and the surviving children can continue.
[Sibling supervision tests](../../tests/HostLoom.Actors.Tests/ActorSupervisionTests.cs)

### Internal Death Watch trial

An actor can watch another mailbox in the same system. Each accepted watch
commits one typed `Terminated` notification when the target finishes cleanup,
including when registration happens after completion. The notification carries
the original reference and any terminal failure. A handler restart preserves
the watch. Reusing the target's name cannot redirect it.

Each watcher has a separate limit equal to its user mailbox capacity. Live
watches and pending notifications share that limit. A duplicate registration
returns `AlreadyWatching` until the notification is taken or the watch is
cancelled. `Unwatch` returns true only if it prevented notification.

The watcher completes its active turn before adapting the notification to
its own message type. Notifications take priority over queued user messages
even when the user mailbox is full. A failing adapter faults the watcher
and consumes the notification once. Graceful close cancels live watches
and drains committed notifications. Priority stop, abort or terminal watcher failure can
discard pending work. [Death Watch tests](../../tests/HostLoom.Actors.Tests/ActorWatchTests.cs)

### Internal lifecycle hooks

The internal `IActorLifecycle` trial runs each hook on the mailbox reader,
outside admission locks. A direct spawn can accept work while `PreStartAsync`
runs. The first turn waits for initialization. Hosted startup waits for
initialization before binding the registration's reference.

On restart, the old handler awaits `PreRestartAsync` before disposal. The
replacement awaits `PostRestartAsync`, which calls `PreStartAsync` by default.
Both hooks receive the triggering `ActorFaultException`. Selected siblings
wait for replacement initialization before resuming turns.

At termination the reader joins its children, awaits `PostStopAsync` on
the remaining handler and disposes it before publishing completion or
notifying watchers. A handler already retired for replacement receives
no further calls, even if shutdown prevents the replacement.

A failed hook ends the actor. Queued asks receive `ActorTerminatedException`.
Completion preserves the hook error alongside any unresolved turn or cleanup
failure. Grace expiry signals initialization through its stopping token.
Cleanup can outlast grace. [Lifecycle tests](../../tests/HostLoom.Actors.Tests/ActorLifecycleTests.cs)

## Native AOT feasibility check

Both examples treat trimming and Native AOT warnings as errors and exit
with an error if a check fails. Run the commands from the repository root
on Apple silicon with the native build tools installed. The experimental
CI job targets `linux-x64` on Linux. Each result covers only the scenario
and platform tested. Native AOT support for actors remains unqualified.

### Kernel only

The [counter example](../../examples/HostLoom.Examples.ActorsAot/Program.cs)
references only the experimental actor kernel.

```sh
dotnet restore examples/HostLoom.Examples.ActorsAot --locked-mode
dotnet publish examples/HostLoom.Examples.ActorsAot -c Release -r osx-arm64 --no-restore -o artifacts/aot/Actors
artifacts/aot/Actors/HostLoom.Examples.ActorsAot
```

The example holds an ask across an await and queues a tell in the only
mailbox slot. It checks that further sends report `Full` and that starting
a graceful stop closes admission. The ask must return 3, the queued tell
must bring the count to 7, and asynchronous cleanup must run exactly once.

### Generic host and dependency injection

The [hosted example](../../examples/HostLoom.Examples.HostedActorsAot/Program.cs)
resolves a typed reference before startup. The readiness check must report
`notStarted` before startup and `ready` afterwards. Two asks add 3 and 4 to
the same scoped counter and must return 3 and 7.

```sh
dotnet restore examples/HostLoom.Examples.HostedActorsAot --locked-mode
dotnet publish examples/HostLoom.Examples.HostedActorsAot -c Release -r osx-arm64 --no-restore -o artifacts/aot/HostedActors
artifacts/aot/HostedActors/HostLoom.Examples.HostedActorsAot
```

The example pauses the counter's asynchronous disposal. While cleanup is
pending, readiness must report `stopping`, the reference must refuse sends
and host shutdown must wait. Releasing cleanup lets shutdown finish.
Readiness must then report `stopped`. The counter must be disposed exactly
once, including when the host itself is disposed.

## Generic host

Register `AddLocalActorSystem` before services that start sending during host startup. Call `AddLocalActor<TMessage,TReply,TActor>()` for each distinct protocol. Consumers can inject `IActorRef<TMessage,TReply>` during construction and send after startup. After startup the owner can resolve its `ActorHandle<TMessage,TReply>` to observe terminal faults or initiate a drain. Each registration owns a DI scope until its actor terminates. Applications that need several actors with identical protocols can spawn them directly and keep the resulting references.

The internal hosted restart trial gives each replacement a fresh DI scope. The previous scope finishes asynchronous disposal before the replacement resolves its dependencies. A queued ask sent through the original reference reaches the replacement. If its constructor throws, the adapter awaits disposal of any dependencies already resolved in that scope. Actor completion reports both the handler fault and the construction error. Host shutdown joins scope cleanup even when the grace period expires. [Hosted restart tests](../../tests/HostLoom.Actors.Tests/HostedActorRestartTests.cs)

### Passive hosted readiness

To include the experimental hosted actors in .NET readiness checks, import
`HostLoom.Actors.DependencyInjection` and `Microsoft.Extensions.DependencyInjection`.
Add this line alongside the actor registrations before building the host.

```csharp
builder.Services.AddHealthChecks().AddLocalActorReadiness();
```

The check defaults to `hostloom-actors-ready` with the `ready` tag. An
optional `readinessName` overrides the name. The first registration wins.
Liveness checks are unchanged. The check is healthy when at least one
`AddLocalActor` registration exists and all registered actors have bound
their references, have open admission and are outside replacement.
Directly spawned actors and application-owned routes are outside this check.

The health report contains the `registered` total and counts for
`notStarted`, `starting`, `ready`, `restarting`, `stopping`, `stopped`
and `faulted`. The separate `full` count overlaps open registrations.
A saturated actor can still be ready. A send can still return `Full`.
During cleanup a bound registration reports `stopping` until completion
determines its final outcome.

Each registration is sampled independently. The check sends no messages
and cannot establish handler progress or dependency health. The report
omits actor names, messages and exception details.
[Hosted readiness tests](../../tests/HostLoom.Actors.Tests/HostedActorReadinessTests.cs)

### Catalog examples

The runnable catalog example submits an observation, queries the resulting state through HostLoom messaging and checks the reply. From the repository root run `dotnet run -c Release --project examples/HostLoom.Examples.Actors`. [Example](../../examples/HostLoom.Examples.Actors/Program.cs)

For a worker that holds state across I/O, run `dotnet run -c Release --project examples/HostLoom.Examples.Actors -- --refresh`. This example loads a versioned catalog file, shares overlapping refresh attempts and preserves the last published snapshot when a newer file is unavailable. [Regional catalog worker](../../examples/HostLoom.Examples.Actors/RegionalCatalog.cs) · [Semaphore comparison and timeout checks](../../benchmarks/HostLoom.Benchmarks/CatalogRefreshPilot.md)

The catalog client returns `Overloaded` when a new read or refresh finds a full mailbox and `Unavailable` when admission has closed. Both replies carry an empty snapshot reference and the refused request never enters the handler. A refresh for a version already in flight shares the admitted attempt. A source read failure returns `SourceUnavailable` with the last published snapshot. Caller timeouts still leave the outcome of admitted work uncertain. [Catalog client and overload tests](../../tests/HostLoom.Actors.Tests/CatalogRefreshTests.cs)

After a refresh times out, call `catalog.CheckVersionAsync(minimumVersion, callerTimeout)` with a fresh wait budget. It reads the snapshot in mailbox order without loading the source. `Published` means the snapshot meets or exceeds the requested version, so the caller can use it. `BelowMinimum` includes the older snapshot observed and the caller may retry the same version if it still needs it. A later refresh for that version reuses an already-published snapshot or joins a matching in-flight load. If the check itself times out or returns `Overloaded` or `Unavailable`, the version remains unknown to that caller. A version check establishes which data is available at the time of the read, regardless of which caller published it.

## Recovering a regional catalog

The example gives each region an owner that watches its worker’s completion. On a handler fault, the owner reads the authoritative version and its items, then opens ingress on a fresh actor in the same system. Old references stay closed. Requests to that region receive `Unavailable` during reconstruction. If the source read fails, the owner reports the error and keeps ingress closed until the application runs the owner again. A graceful stop ends the owner loop. [Regional catalog owner](../../examples/HostLoom.Examples.Actors/RegionalCatalogOwner.cs) · [Fault and recovery tests](../../tests/HostLoom.Actors.Tests/CatalogRecoveryTests.cs)

Run the process-restart check from the repository root:

```sh
dotnet build -c Release examples/HostLoom.Examples.Actors
uv run --locked python -B scripts/test-catalog-recovery.py
```

The fixture writes each immutable version file before atomically replacing `eu.current`. It waits for the first process to serve version 2, leaves an unpublished version 3 on disk, and kills that process. The fresh process must read version 2 from the manifest and return both items. The fixture uses a temporary directory on the same filesystem throughout the restart. [Process check](../../scripts/test-catalog-recovery.py)

### Checking readiness and rolling back

In the file-backed example (`--recover <directory>`), enter `ready` to see which implementation can serve the region: `Actor`, `Semaphore`, or `Unavailable`. For a service with several required regions, consider it ready when each required owner has a serving backend. The check reads the published route and the actor handle’s `IsAdmissionOpen` property without sending a message or reading the source. A ready actor can still return `Overloaded` on an individual request.

Enter `metrics` to print the existing `HostLoom.Actors` meter’s cumulative counters for this process’s actor system. `hostloom.actors.full` counts full-mailbox refusals, `hostloom.actors.ask_timeouts` counts expired actor asks, and `hostloom.actors.faults` counts failed turns. A caller can also time out waiting for a shared catalog refresh before its underlying actor ask expires. The exported counters contain no region or request data. [Meter test](../../tests/HostLoom.Actors.Tests/ActorDiagnosticsTests.cs)

Enter `rollback` to close the actor route and rebuild the semaphore worker from the current manifest. The command reports a wait exceeding five seconds and keeps waiting for cleanup. Only then can the semaphore worker claim the region and serve the reconstructed snapshot. A failed source read leaves the region unavailable. Restore the source and enter `rollback` again. The process check above exercises that retry. The generic-host test also expires a controlled stop deadline while a refresh holds the worker and verifies that the semaphore cannot start until the turn finishes. [Rollback tests](../../tests/HostLoom.Actors.Tests/CatalogRollbackTests.cs)

To time a catalog build on a target machine, run the fixture with one fresh process per observation:

```sh
uv run --locked python -B scripts/test-catalog-recovery.py --timing-runs 5
```

Use `--dll PATH` to select the built example assembly. Each local process starts with one idle region. The fixture publishes version 2, starts a monotonic timer immediately before sending `rollback`, and stops it after a separate `read` returns version 2 and both expected items. It then verifies that `ready` reports `Semaphore`. Standard output contains JSON with the elapsed milliseconds in run order, the platform, and the assembly SHA-256. Supply `--deadline-ms N` to compare every observation with a chosen deadline. Any overrun gives exit code 1. Without a deadline the comparison fields are null. Each expected protocol reply has a ten-second harness timeout. Deployment qualification also requires a read through the service’s actual ingress under its representative load.

## Observability and sizing

`ActorSystem.Snapshot` reads per-system counters without entering any mailbox. Population includes construction and disposal. Under concurrent activity each field is sampled independently. The `HostLoom.Actors` meter exposes population, queued and executing work, refused sends, discarded items, faults, caller timeouts, queue delay and turn duration. Histogram units are seconds. The instrument names and dimensions carry no message data or actor identifiers.

The meter also reports outcomes outside the snapshot. `hostloom.actors.late_replies`
counts successful replies lost after caller timeout or cancellation.
`hostloom.actors.dead_letters` sums stopped sends, discarded user messages
and late replies. It excludes `Full` refusals and watch notifications.
Each discarded ask counts once, even if its caller already timed out.
Avoid adding the total to its components. These counters retain no payloads.
[Meter tests](../../tests/HostLoom.Actors.Tests/ActorDiagnosticsTests.cs)

For the internal supervision trial, `hostloom.actors.restart_attempts` counts
each mailbox that begins replacing its handler. For example, two overlapping
faults can replace three siblings once each. That produces two faults and
three attempts. After recovery settles, `restart_successes`, `restart_failures`
and `restart_stops` sum to the attempts. A stop during backoff counts as a
stop even though completion still reports the original fault. An exhausted
budget increments `restart_budget_exhausted` without starting an attempt.
[Counter definitions](../../docs/reference/observability.md#restart-counters) ·
[Restart meter tests](../../tests/HostLoom.Actors.Tests/ActorRestartDiagnosticsTests.cs)

Timing measurements and meter disposal tolerate exceptions from listener callbacks. A failed measurement can be lost. Callbacks run synchronously, so keep them brief to avoid delaying turns or shutdown.

Limits bound the number of owned messages. Choose payload and state limits for the application. For a workload comparison against a private channel consumer, run `dotnet run -c Release --project benchmarks/HostLoom.Benchmarks -- --actor-catalog`. [Comparison harness](../../benchmarks/HostLoom.Benchmarks/ActorCatalogComparison.cs)

The [startup and idle memory benchmark](../../benchmarks/HostLoom.Benchmarks/ActorStartup.md)
compares an empty system with up to 10,000 actors at three mailbox capacities.
It measures idle actors after one request each. Include application state
and queued payloads when estimating memory for your workload.

The [request benchmark](../../benchmarks/HostLoom.Benchmarks/ActorAsk.md)
compares `AskAsync` latency and managed allocations under contention.
Read the reply percentiles alongside the refusal rate. A full mailbox can
reject most requests while the successful ones still have a low median.

The [sustained send benchmark](../../benchmarks/HostLoom.Benchmarks/ActorTell.md)
measures `TryTell` without producer delays. Compare completed turns per
second with full-mailbox refusals. A loop can make many attempts while
very little work reaches the actor.

The [overload and recovery benchmark](../../benchmarks/HostLoom.Benchmarks/ActorOverload.md)
applies the same arrival schedule to one and eight producers sharing a
single mailbox. It tracks missed sends separately from `Full` and measures
how long previously accepted work takes to finish after the rate drops.

The [contention profile](../../benchmarks/actor-contention/README.md)
compares the same mailbox at similar actual offer rates. With eight
producers, the reader spent most of the time in long gaps between queued
turns entering the dequeue lock. This interval includes any time the
operating system suspended the reader. The probes also affected throughput.
The [reader CPU study](../../benchmarks/actor-contention/ownership/README.md)
found that the reader spent over half of long lock-entry time off CPU.
That estimate includes both blocking and waiting to be scheduled.

In the [producer yield comparison](../../benchmarks/actor-contention/yield/README.md),
yielding once after `Full` shortened the longest reader pause in most
eight-producer trials. It also led to more missed arrivals and did
not consistently reduce total time in long pauses. A [follow-up replay](../../benchmarks/actor-contention/yield/Delay.md)
found that a shorter pause could still come with higher p99 delay
or fewer completions. Keep refusal handling specific to the application.
When evaluating a deadline, count [timely entries per scheduled send](../../benchmarks/actor-contention/yield/Timely.md)
alongside the latency of admitted messages. Missed arrivals and refusals
never reach the handler.

In the [isolation replay](../../benchmarks/actor-contention/isolation/README.md),
a low-rate actor kept processing messages while a second actor awaited a
50 ms delay. A burst on the second mailbox still raised the first actor's
p99 entry delay in 22 of 24 matched trials without the wait and 21 of 24
with it. Separate mailboxes share process resources. Measure end-to-end
delay under the expected load before relying on a freshness target.

### Trace local actor turns

Add `.AddSource("HostLoom.Actors")` to your OpenTelemetry tracing builder
before sending messages. Each sampled user turn creates a `hostloom actor turn`
consumer span around `ReceiveAsync`. For example, when a request handler asks
a catalog actor and that actor asks an inventory actor after an await, the
trace shows the request, its catalog child and the inventory grandchild.

The mailbox carries the sender's W3C trace context, including trace state.
It leaves producer baggage and other ambient application state behind.
The framework adds no actor names, message data or exception text. The
turn can outlive the caller's ask deadline. Use the queue delay histogram
to see time spent waiting for a turn.
[Tracing reference](../../docs/reference/observability.md#local-actor-turn-spans) ·
[Trace tests](../../tests/HostLoom.Actors.Tests/ActorTraceTests.cs) ·
[Catalog tracing measurements](../../benchmarks/HostLoom.Benchmarks/ActorTracing.md) ·
[Trace context storage](../../benchmarks/HostLoom.Benchmarks/ActorTraceStorage.md)

## Testing mailbox behavior

The [internal TestKit](../../tests/HostLoom.Actors.Tests/ActorTestKit.cs) lives
in the Actor test project. Each kit owns a real actor system and a separate
test clock. Use `SpawnProbe` to hold the first turn, wait for the probe to
record it, then fill the mailbox. `ExpectTellRefused` and
`ExpectAskRefusedAsync` distinguish `Full` from `Stopped`.

Call `AdvanceTime` to drive actor deadlines. Await the reply or an indexed
[probe entry](../../tests/HostLoom.Actors.Tests/ActorTestProbe.cs) to observe
the result. Release held turns in a `finally` block. `ExpectTerminatedAsync`
and `ExpectFaultedAsync` observe completion after cleanup without requesting
a stop. Test waits have a separate real-time limit so a stalled test can
fail even when its clock stands still. [TestKit cases](../../tests/HostLoom.Actors.Tests/ActorTestKitTests.cs)
