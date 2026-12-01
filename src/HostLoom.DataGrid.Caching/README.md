# HostLoom.DataGrid.Caching

Experimental, non-packable cache store for an explicitly configured DataGrid map. The
application supplies a [DataGrid client](../HostLoom.DataGrid.Client/README.md)
whose principal may open sessions and read and mutate the selected map. The application
owns and disposes the client.

For a named cache profile, register the concrete store under the same key and select
it with the existing cache builder. When enabling L1, grant the principal
`DataGridMapActions.ObserveChanges` on the selected map.

```csharp
services.AddKeyedSingleton("catalog", new DataGridCacheStore(client, mapId));
services.AddHostLoomCaching("catalog", options =>
    {
        options.Namespace = "catalog";
        options.L1.Enabled = true;
    })
    .UseStore<DataGridCacheStore>("DataGrid")
    .UseSystemTextJson(jsonOptions);
```

`jsonOptions` comes from the application and can use a source-generated JSON context.
Applications using constructors can supply the store to `TieredCache`, which detects its
committed invalidation channel. Set `L1.Enabled = false` for distributed-only use. That
profile needs only the existing session, read and mutation grants.

Register JSON metadata for the values each cache reads and writes. When the application
changes its schema incompatibly, set a new `CachingOptions.PayloadVersion`. The namespace
and payload version select both the stored key and its L1 evictions. A foreign envelope
version or unreadable value yields a cache miss. A subsequent factory fill can replace
the entry with the current schema.

Tiered-cache entries use `{namespace}:cache:data-v2:{version}:{key}`, with an empty
version field for unversioned profiles. Stampede leases use the corresponding
`cache:lease-v2` segment. This reserves disjoint addresses for `eu` at payload
version `v1` and an unversioned `eu:v1` in the same namespace and map.

When upgrading an earlier prototype profile, stop and drain its old instances before
starting the updated clients. Both tiers start cold. Earlier cache entries and leases
stay under their original addresses and expire on grid time. Refill from the
application's source of truth. If the map has insufficient quota for both sets of
entries during refill, select a fresh cache map for the cutover. The new addresses use
three additional bytes for versioned keys and four for unversioned keys. Check any
keys already close to the 1024-byte limit.

One subscription per store polls the map using the borrowed client. It waits one second
between polls, sharing the client's connection and retry limits. L1 starts empty and
becomes usable after the first complete page. Changed keys evict matching entries for
the namespace and payload version. A cursor gap flushes L1. A failed poll or a backlog
flushes and suspends L1 until coverage resumes. Disposal cancels and joins the polling
subscription. The application still owns the grid client.

Only values confirmed by DataGrid reads populate L1. The local TTL remains capped by
the returned remaining lifetime, and the latest poll's grid time expires entries at
their backend deadline. L1 serves between polls and does not provide the strong-read
semantics of a direct DataGrid read. This mode has no stale-grace fallback.

- Fully prefixed keys use strict UTF-8, up to 1024 bytes. Values are opaque bytes up to
  64 KiB. A read returns the value and its remaining TTL from the same committed grid
  view. Positive durations use replicated grid time. A nonpositive write duration is
  a no-op, and conditional insertion returns false.
- Bulk reads use one grid read with up to 15 requested keys, including duplicates.
  This fits a reply even when every value is at its maximum size. Bulk writes and
  removals use one mutation of up to 128 requested items within the frame budget.
  Bulk mutations can apply some items before reporting a rejected item.
- Each store serializes mutations through a lazily opened session and admits at most
  eight active or waiting mutations. The SDK retries a request with its original
  logical identity. An uncertain failure ends local use of the session. A later
  operation can open a fresh session, and abandoned sessions expire on grid time.
- The store exposes committed key invalidation. Tag mutation and sliding expiration
  are unsupported. Retry and refusal outcomes map to the cache failure
  contract, and caller cancellation propagates with possible admission noted when known.

The prototype is qualified only by the scoped tests in the local Linux TLS fixture.
Production and Native AOT qualification are pending.

### Replace a cache backend

Stop accepting work for the profile and settle its in-flight calls before replacing
the provider. To interrupt outstanding grid calls, the owner of a dedicated DataGrid
client can call `Disable()`. That affects every call on that client. Await disposal of
the old cache provider to join its invalidation subscription, then build the same named
profile against the replacement store. The new profile starts with an empty L1.

A write with an unknown outcome can already be committed on the original grid. Keep
that outcome with the original operation and reconcile against the original grid or
the application's authoritative data. The replacement starts with fresh calls for its
own store, and can refill from the application's source of truth.
