namespace HostLoom.Caching;

/// <summary>Ordered invalidation derived from a distributed store's committed changes.</summary>
/// <remarks>The store's mutations produce the notifications. Explicit publication is unsupported.</remarks>
public interface ICommittedCacheInvalidationChannel : ICacheInvalidationChannel
{
    /// <summary>
    /// Follows one ordered feed. The callback applies a batch before it returns. The subscription
    /// joins delivery on disposal. Coverage starts unavailable until the first usable position.
    /// </summary>
    IAsyncDisposable SubscribeCommitted(Action<CommittedCacheInvalidation> apply);
}

/// <summary>A page of committed changes and its backend clock watermark.</summary>
/// <param name="StoreKeys">Fully prefixed distributed keys to evict.</param>
/// <param name="AppliedTime">The backend clock watermark, or null when coverage is unavailable.</param>
/// <param name="Reset">Whether to clear L1 before using this position.</param>
public sealed record CommittedCacheInvalidation(
    IReadOnlyList<string> StoreKeys,
    DateTimeOffset? AppliedTime,
    bool Reset = false
);
