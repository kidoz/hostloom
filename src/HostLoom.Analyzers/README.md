# HostLoom.Analyzers

Roslyn analyzers for correct asynchronous and dependency-injection usage of HostLoom. The package
contains compiler analyzers only: it adds no runtime assembly or dependency to the application.

```text
dotnet add package HostLoom.Analyzers
```

For central package management:

```xml
<PackageReference Include="HostLoom.Analyzers" PrivateAssets="all" />
```

## Rules

### HLM0001

Pass an available cancellation token to HostLoom asynchronous calls. The analyzer recognizes both
a `CancellationToken` parameter and an `IPipeContext.CancellationToken` available from an enclosing
pipeline filter or helper. The cache and lock contracts (`ICache`, `IDistributedLock`,
`ILockHandle`) are recognized by name, so the rule covers them whether the call goes through the
real package or a test stub of the interface.

```csharp
await client.GetResponseAsync(
    "orders",
    request,
    cancellationToken: cancellationToken
);
```

### HLM0002

Await HostLoom asynchronous operations instead of blocking through `.Result`, `.Wait()`, or
`.GetAwaiter().GetResult()`. The rule also recognizes `.AsTask()` over a HostLoom `ValueTask`, and
covers the cache and lock contracts, whose members all return `ValueTask`.

For the experimental local actor kernel, HLM0002 covers `AskAsync`, handle and system
`StopAsync`, and `ActorHandle<TMessage, TReply>.Completion`. It follows a task through
`Task.WaitAsync` and `ConfigureAwait`, including locals initialized at the point of declaration.
It skips locals that are reassigned or passed by reference. A positive timeout can
still block the calling thread. The rule skips known zero-timeout polls. Use
`await owner.Completion.WaitAsync(timeout)` to wait asynchronously for termination.

### HLM0003

Register implementations of `IRequestHandler<,>`, `IStreamRequestHandler<,>`, `IEventHandler<>`,
and `IRequestBehavior<,>` as scoped services. HostLoom creates a dependency-injection scope per
delivery; a singleton handler or behavior can share mutable state between deliveries or capture
scoped dependencies. `AddHandler`, `AddStreamHandler`, `AddSubscriber`, and `AddBehavior` already
apply the correct scoped lifetime.

### HLM0004

Assign every settable member of a mapped destination. An explicit map makes a forgotten member a
silent data loss rather than a compile error — nothing requires the member to be written — which is
the one axis on which explicit mapping is less safe than the convention mapping it replaces. A
member supplied through an explicit argument to a synthesized positional record constructor counts
as assigned. Omitted optional arguments do not count. Ordinary parameter names prove no assignment:
a parameterized constructor whose remaining members cannot be proved produces HLM0005. A
`[SetsRequiredMembers]` constructor satisfies language `required` members only; other writable
members still need assignments or an explicit exemption.
Inherited members are included, and an overridden property is counted once. Interface destinations
include members inherited from other interfaces; assignments to concrete implementation properties
satisfy the corresponding interface members.

Omitting a member is often correct. Name each one, so that a member added to the contract later is
still reported rather than excused by a blanket marker:

```csharp
[UnmappedMembers(nameof(ProductModel.ImageUrl), nameof(ProductModel.VendorId))]
public sealed class ProductMapper : IMapper<ProductEntity, ProductModel>
```

### HLM0005

Keep a `Map` body in a shape completeness can be verified in. Two are recognised:

- the destination constructed and returned directly, with an object initializer;
- one local constructed, assigned into across any number of statements and branches, and returned.

A body outside both — the local passed to a method, different locals returned on different paths,
or a destination returned from somewhere else — is reported rather than skipped, so that
"not checked" is never mistaken for "checked and complete". Conditional assignment counts as
assigned: the rule targets forgotten members, and evidence that the author considered one is the
whole signal.

Lambda and local-function bodies do not contribute returns or assignments to the enclosing map.
A lambda used to compute a member value does not change the recognized map shape. A nested function that
captures the destination local produces HLM0005: its effects cannot be verified without following
when and how the function executes. A concrete local may be returned through a base-class or
interface destination contract.

A map whose destination is a type parameter — a generic map class closed through
`MappingBuilder.Add<TSource, TDestination>(factory)` — cannot have its members enumerated, so
neither rule applies to it; HLM0017 reports that instead of staying silent.

Neither rule inspects `IUpdateMapper<TSource, TDestination>.MapInto`. An update map writes into
an instance the caller already holds, and a partial update is its normal case: every member it
does not assign keeps its value by design, so an unassigned member is not the data loss HLM0004
exists to catch. State the members an update map leaves alone in its documentation and pin them
with a test. A class that both creates and updates one pair is checked on its `Map` body only.

### HLM0017

Know which maps completeness does not cover. A generic map whose destination is a type parameter
has no members to enumerate until it is closed, so HLM0004 cannot check it and a forgotten
assignment in it ships silently. This informational diagnostic marks the map so the omission is
visible in the build output and in the editor, and its message names the map and the parameter.
Cover each closed pair of such a map with a test that asserts every destination member, or close
the pair in a concrete map class where HLM0004 applies. A map generic only in its source is still
checked, because its destination is concrete.

### HLM0006

Do not capture the scoped `IMapper` dispatcher in a singleton. `AddHostLoomMapping` registers the
non-generic dispatcher scoped by default, so a singleton or an `IHostedService` that takes one is a captive
dependency — and the failure is asymmetric: it throws at host build where scope validation is
enabled, the generic host's default in Development, and succeeds where it is not. Left to run time
it is a Development-only failure that Production would not reproduce.

Inject the closed `IMapper<TSource, TDestination>` instead, which is transient and carries no such
restriction, or take `IServiceScopeFactory` and resolve per unit of work. The rule reports only the
non-generic dispatcher; the closed map it points at is never reported. An explicit singleton
dispatcher configured by an unconditional `AddHostLoomMapping` call on the same service collection
in the same block is supported and suppresses this diagnostic. The first mapping registration
retains its lifetime, as at runtime. Configuration hidden behind helpers, branches, or aliases
remains outside this proof; validate the final provider and use a local suppression when appropriate.

### HLM0007

Hash a secret before it becomes part of a cache or lock key. A key is written to the backend,
appears in logs, and is tagged on spans, so a key built from a token, secret, password, or API key
copies the credential into all three. The rule reports an interpolation hole, a concatenation
operand, or a `string.Format`, `string.Concat`, or `string.Join` argument of the `key` (or `keys`)
argument of an `ICache` or `IDistributedLock` member that references a parameter, local, field, or
property whose name contains `token`, `secret`, `password`, `refreshToken`, or `apiKey`. Wrap the
value in `CacheKey.FromSensitive` or `LockKey.FromSensitive`, which hashes it so the key stays
unique without carrying the secret:

```csharp
await cache.GetOrCreateAsync(
    $"session:{CacheKey.FromSensitive(refreshToken)}",
    token => LoadSessionAsync(token),
    TimeSpan.FromMinutes(5),
    cancellationToken
);
```

The one-argument form is a plain hash and suits only high-entropy inputs such as tokens and
session ids. A password, PIN, or other low-entropy secret needs the keyed overload,
`FromSensitive(value, key)`, whose HMAC cannot be brute-forced from a leaked key namespace.

A key that is entirely a `FromSensitive` call is never reported. A `CancellationToken` operand is
ignored even though its name contains `token`.

### HLM0008

Forward the cancellation token a get-or-create factory receives. `GetOrCreateAsync` hands the
caller's token to the factory so the work it starts stops with the request; a factory that names
the token and never uses it keeps running after the caller has gone, holding the per-key guard
while it does. The rule reports a lambda, anonymous method, or method group whose
`CancellationToken` parameter is never referenced in its body, including from nested lambdas. Name
the parameter `_` to state that the factory has nothing to cancel.

```csharp
await cache.GetOrCreateAsync("catalog", token => LoadCatalogAsync(token), options, cancellationToken);
await cache.GetOrCreateAsync("constant", _ => ValueTask.FromResult(42), options, cancellationToken);
```

### HLM0018

Send an immutable snapshot to a local actor. A sender can change a shared object while
its message waits in the mailbox. For example, a record with an `init` property of type
`List<string>` still shares the list. Copy the items into an `ImmutableArray<string>`
before sending the record.

The rule reports one warning on the message argument of the experimental
`IActorRef<TMessage, TReply>.TryTell` and `AskAsync` methods. It checks the argument's
static type before an implicit reference conversion, so sending a derived command to
a reference typed for the base command also checks the derived members.

- For classes it checks public instance setters usable after construction and writable
  public instance fields, including inherited members. A struct's scalar fields are copied.
- For classes and structs it also checks arrays, `List<T>`, `Dictionary<TKey, TValue>`
  and `HashSet<T>` sent directly or exposed by a public instance field or an automatically
  implemented public getter with visible backing storage. This includes `readonly` fields
  and positional record properties.

The check is shallow. Review nested objects, custom getters, collection interfaces,
runtime subtypes hidden behind a base variable, and replies separately. A clean build
does not establish deep immutability.

### HLM0019

A local actor can start the next message as soon as `ReceiveAsync` completes. An
`async void` helper can resume after that point and change state the next message
has already read. Return a `Task` or `ValueTask` from the helper and await it in
`ReceiveAsync`. For an asynchronous callback, use a task-returning delegate such
as `Func<Task>` and await its result.

The rule checks the body implementing the experimental
`IActor<TMessage, TReply>.ReceiveAsync` contract, including explicit implementations
and overrides. It reports direct calls to `async void` methods and local functions,
and conversions of async lambdas, anonymous methods or method groups to void-returning
delegates such as `Action`. A conversion warns even if the delegate is invoked later.

The check uses the async information available to the compiler. It skips direct event
subscriptions and removals, and does not trace delegate values, inspect nested function
bodies or follow calls into other methods. HLM0020 covers discarded tasks.

### HLM0020

The local actor mailbox waits for the result of `ReceiveAsync`. If a handler starts
an update with `_ = UpdateAsync()`, the next message can read the previous value
while the update is suspended. Use `await UpdateAsync()` or return the work as
part of the handler's result. When delegating independent work, copy the data
it needs before scheduling the callback.

The rule checks bare calls and explicit `_ =` discards of `Task`, `Task<T>`,
`ValueTask` and `ValueTask<T>` in the experimental actor handler. It covers
calls on the actor itself, local functions that directly reference the actor
and `Task.Run` with an inline callback or method group that captures the actor.
It follows a direct `AsTask()` conversion. C# can also report CS4014 for a
bare call. An explicit discard silences CS4014 while the actor risk remains.

The warning identifies access to the actor, even if the operation only reads
state or completes synchronously. The rule does not follow aliases, stored
delegates, arbitrary wrappers or tasks saved in variables. It leaves awaited,
returned and joined work alone. Review those paths for correct ordering and
error handling.

### HLM0021

Inside an experimental local actor's `ReceiveAsync` implementation, `Thread.Sleep`,
`Task.Wait`, `.Result` and task awaiters' `GetResult()` can tie up a worker thread.
Await the task or use `await Task.Delay(delay, stopping)` for a delay. The actor
still owns the current turn while suspended. Other actors can use the worker thread.

The check covers direct calls in the handler, including explicit implementations and
overrides. It skips nested functions and does not follow calls into helpers. Blocking
on a recognized HostLoom operation produces only HLM0002, even inside a handler.

Both rules skip known zero-duration waits and common completed values such as
`Task.CompletedTask`, `Task.FromResult` and `ValueTask.FromResult`. They recognize
an immediate read of the same local or parameter after a successful completion
check, a direct `await` or an awaited `Task.WhenAll` with that task as a direct input.
More complex control flow can still trigger a warning. A completed task can still
propagate an exception or cancellation.

## Configuration

All rules except the informational HLM0017 are warnings by default and use the `HLM` diagnostic
prefix. Standard `.editorconfig` configuration can change a rule's severity:

```ini
dotnet_diagnostic.HLM0001.severity = error
```

Generated code is ignored, and analyzer execution is safe for concurrent compiler execution.

The sync-over-async rule follows non-reassigned local task/awaiter initializers through
`AsTask`, `ConfigureAwait`, and `GetAwaiter`. Fields and arbitrary helper-returned tasks remain
outside this proof. Cancellation-factory analysis includes source method groups across files
and partial implementations; metadata-only targets remain opaque. Mapping completeness counts
member targets in nested deconstruction assignments.
