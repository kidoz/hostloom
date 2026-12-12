# Analyzer rules

`HostLoom.Analyzers` ships Roslyn analyzers that enforce correct
asynchronous, dependency-injection, mapping, and caching usage at compile
time. The package is optional and has no runtime dependency. The canonical
rule documentation lives at `src/HostLoom.Analyzers/README.md` in the
repository.

| Rule | Reports |
| --- | --- |
| `HLM0001` | An available cancellation token omitted from a HostLoom async call |
| `HLM0002` | Synchronous blocking with `.Result`, `.Wait()` or `.GetAwaiter().GetResult()` on a HostLoom operation, including actor completion |
| `HLM0003` | Singleton registration of handlers or behaviors that should follow HostLoom's per-delivery scope |
| `HLM0004` | A destination member an explicit map never assigns |
| `HLM0005` | A map body whose completeness cannot be verified |
| `HLM0006` | The scoped mapping dispatcher captured in a singleton |
| `HLM0007` | A cache or lock key built from a token, secret, password, or API key without `FromSensitive` |
| `HLM0008` | A get-or-create factory that declares its cancellation token and never forwards it |
| `HLM0017` | A generic map whose destination is a type parameter, so completeness is not checked (informational) |
| `HLM0018` | A local actor message with publicly writable class members or common mutable collections |
| `HLM0019` | Direct `async void` calls or conversions to void-returning async callbacks in a local actor handler |
| `HLM0020` | A discarded `Task` or `ValueTask` that can access the actor after the handler returns |
| `HLM0021` | `Thread.Sleep` or a synchronous task wait inside a local actor handler |

## Why these rules exist

- **`HLM0001`/`HLM0002`** — HostLoom is `ValueTask`-based end to end;
  dropped tokens and sync-over-async are the two classic ways that surface
  as production stalls. Both rules cover the cache and lock contracts
  (`ICache`, `IDistributedLock`, `ILockHandle`) as well as the messaging
  runtime. For the experimental local actor kernel, `HLM0002` also covers
  `AskAsync`, `StopAsync` and the handle's `Completion` task. It follows
  these operations through `Task.WaitAsync` and simple local variables.
- **`HLM0003`** — every delivery attempt gets its own
  dependency-injection scope. A handler registered as a singleton silently
  opts out of that isolation and shares state across retries.
- **`HLM0004`/`HLM0005`** — explicit mapping trades convention magic for
  compiler visibility; these rules close the remaining gap, keeping a
  forgotten member from shipping as silent data loss.
- **`HLM0006`** — the `IMapper` dispatcher is scoped; capturing it in a
  singleton pins the first scope forever.
- **`HLM0007`** — a cache or lock key reaches the backend, the logs, and
  the spans; `CacheKey.FromSensitive` and `LockKey.FromSensitive` hash a
  credential so the key stays unique without carrying it.
- **`HLM0008`** — a get-or-create factory receives the caller's token so its
  work stops with the request; declaring the token and ignoring it keeps the
  work, and the per-key guard, alive after the caller has gone.
- **`HLM0017`** — `HLM0004` cannot enumerate the members of a destination
  that is a type parameter, so a generic map is the one place a forgotten
  assignment still ships silently; this informational rule marks such maps
  so their closed pairs get tested instead.
- **`HLM0018`** — the experimental local actor mailbox shares references
  with the sender. At `IActorRef.TryTell` and `AskAsync` calls, the rule checks
  public writable class fields and setters, including inherited ones. It also
  recognizes arrays, `List<T>`, `Dictionary<TKey, TValue>` and `HashSet<T>`
  sent directly or stored in public fields or visible auto-properties, even
  on structs. Check nested objects and replies separately.
- **`HLM0019`** — an `async void` helper or async `Action` can resume after
  `ReceiveAsync` completes. The next message may already have read the
  actor's state. Await a task-returning helper or callback in the handler.
  The rule skips direct event subscriptions and removals. It does not
  follow calls into other methods.
- **`HLM0020`** — a discarded update can race the next turn. The rule checks
  bare calls and explicit discards on the actor instance, local functions
  that reference the actor and `Task.Run` callbacks that capture it. Await
  the work or include it in the handler's result. The check cannot prove
  that a task writes state and does not trace stored tasks or delegates.
- **`HLM0021`** — a handler that sleeps or blocks on `.Wait()`, `.Result`
  or a task awaiter's `GetResult()` occupies a worker thread. Await the
  operation or use `Task.Delay` with the stopping token. Recognized HostLoom
  operations receive only `HLM0002`. Both rules skip known zero-timeout
  polls, common completed task factories and immediate reads guarded by
  a successful completion check on the same local or parameter.

## Mapping completeness boundaries

`HLM0004` and `HLM0005` inspect implementations of `IMapper<TSource, TDestination>.Map`,
including explicit interface implementations. Unrelated methods named `Map` are excluded, and so
is `IUpdateMapper<TSource, TDestination>.MapInto`: an update map writes into an existing instance
and a partial update is its normal case, so the members it leaves alone are a documented choice
rather than a defect. A class that both creates and updates one pair is checked on `Map` only.
Inherited destination members participate in completeness checks, overridden properties count
once, and assignments to a concrete implementation can satisfy a base-class or interface
destination contract. Constructor assignments to inherited members also count.

Lambda and local-function bodies do not supply returns or assignments to the enclosing map.
Computing a member value with a lambda can still be supported, but a nested function that captures
the destination local produces `HLM0005` because its effects cannot be established from the outer
body. Conditional assignment counts as assignment; these rules do not prove every execution path.
Destinations that are type parameters cannot have their members enumerated and are not checked;
`HLM0017` reports each such map at information level. Test those maps' closed pairs
independently.

## Composition generator diagnostics

These diagnostics come from the `HostLoom.Composition.Generators` analyzer project, separately from
`HostLoom.Analyzers`. The application package `HostLoom.Composition` bundles the generator and
analyzer under `analyzers/dotnet/cs`; a separate analyzer reference is unnecessary for NuGet consumers. All eight diagnostics have error severity and point to authored declarations or
usage; conflicts also carry the other rule location.

| Rule | Reports |
| --- | --- |
| `HLM0009` | Unsupported declaration syntax, invalid factory pairing, or invocation/delegate capture of a declaration method |
| `HLM0010` | Unbounded, empty, invalid or inaccessible selection, or namespace guard violation |
| `HLM0011` | Missing, repeated or invalid lifetime/cardinality, or repeated/invalid strategy |
| `HLM0012` | Missing/incompatible service projection or unavailable public constructor |
| `HLM0013` | Duplicate, cardinality or lifetime conflict within a generated plan |
| `HLM0014` | Invalid or unsatisfied implementation count |
| `HLM0015` | Unsupported open-generic mapping, constraints or trimming requirements |
| `HLM0016` | Proven singleton capture through known plan constructor paths |

See the [composition reference](composition.md) for supported
syntax and validation limits. Constructor dependency resolution remains a final-provider check.

The existing HLM0003 does not inspect generated code. Capture diagnostics examine known plan
edges only; unknown dependencies and uncertain constructor choices still require provider/scope
validation and known closed-service resolution tests.

`HLM0001` follows non-reassigned local task/awaiter initializers and `AsTask`, `ConfigureAwait`,
and `GetAwaiter` chains. Reassigned/by-reference locals, fields, and arbitrary helper-returned
tasks remain outside that proof. The cancellation-factory rule inspects source method groups
across files, including partial implementations; metadata-only method bodies remain opaque.
`HLM0004` counts each member target in nested deconstruction assignments.
