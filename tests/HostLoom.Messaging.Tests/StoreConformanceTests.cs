using HostLoom.Conformance;

namespace HostLoom.Tests;

public sealed class InMemoryInboxConformanceTests : LeasedInboxStoreConformance
{
    protected override ConformanceClock Clock { get; } = new ManualConformanceClock();
    protected override ILeasedInboxStore Store { get; }

    public InMemoryInboxConformanceTests() => Store = new InMemoryInboxStore(Clock.Provider);
}

public sealed class InMemoryOutboxConformanceTests : OutboxStoreConformance
{
    protected override ConformanceClock Clock { get; } = new ManualConformanceClock();
    protected override IOutboxStore Store { get; }

    public InMemoryOutboxConformanceTests() => Store = new InMemoryOutboxStore(Clock.Provider);
}
