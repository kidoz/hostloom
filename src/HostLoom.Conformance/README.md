# HostLoom.Conformance

Reference this package from an xUnit v3 test project to run HostLoom contract checks
against your own backend. Inherit `OutboxStoreConformance` for an outbox or
`InboxStoreConformance` for a record-only inbox. An inbox with owner-checked release
can inherit `ReleasableInboxStoreConformance`. Each test needs an isolated store and
a clock that can advance its expirations. Separate relays may use separate database
sessions sharing the same underlying outbox.

The package also provides backend-neutral cache, distributed cache, lock, rate-limit
and transport scenarios. Their fixture types describe which operations, clocks and
failure injection each suite needs.
