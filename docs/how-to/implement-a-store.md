# Verify a custom inbox or outbox store

Add `HostLoom.Conformance` to an xUnit v3 test project. Inherit a conformance suite to
discover its tests alongside your application tests. Give each test a fresh store or
isolated database namespace and clean it up at the end of the test.

For example, this fixture runs the inbox contract against the in-process reference
store with deterministic expiry.

```csharp
using HostLoom;
using HostLoom.Conformance;

public sealed class InventoryInboxTests : ReleasableInboxStoreConformance
{
    protected override ConformanceClock Clock { get; } = new ManualConformanceClock();
    protected override IInboxStore Store { get; }

    public InventoryInboxTests() => Store = new InMemoryInboxStore(Clock.Provider);
}
```

Supply your own store in the constructor. Use `RealConformanceClock` for a database that
owns expiry on its own clock. A record-only store can inherit `InboxStoreConformance`
to check duplicate and expiry behavior. The releasable suite also checks that a stale
claim token cannot remove a replacement claim. For a store implementing `ILeasedInboxStore`,
inherit `LeasedInboxStoreConformance` to verify processing, completion and lease takeover.

For an outbox, inherit `OutboxStoreConformance` and provide `IOutboxStore Store` and
`ConformanceClock Clock`. If each relay requires its own database session, override
`OtherRelay` with a second store on the same database. The suite checks concurrent
claims, expiry, stale settlement, enqueue order and final settlement. Verify separately
that your application's transaction commits and rolls back the business change and
outbox append together.

The cache, lock, rate-limit and transport suites expose named scenarios for backend-specific
fixtures. See the [messaging store contracts](../reference/messaging.md) for the runtime
guarantees a custom store must provide.
