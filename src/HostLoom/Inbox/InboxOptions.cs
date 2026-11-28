namespace HostLoom;

/// <summary>Behavior when a claim cannot be read or written.</summary>
public enum InboxStoreUnavailableBehavior
{
    /// <summary>Run handlers without deduplication.</summary>
    Run,

    /// <summary>Ask the transport to keep the delivery and retry later.</summary>
    Defer,
}

/// <summary>Deduplication, processing ownership and store failure settings.</summary>
public sealed class InboxOptions
{
    public TimeSpan Window { get; init; } = TimeSpan.FromDays(1);

    /// <summary>Optional claim lifetime. Choose a duration longer than the longest handler run.</summary>
    public TimeSpan? ProcessingLease { get; init; }

    public InboxStoreUnavailableBehavior OnStoreUnavailable { get; init; }

    /// <summary>How long the transport pauses before retrying an unavailable store or an active claim.</summary>
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromSeconds(1);

    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(Window, TimeSpan.Zero);
        if (ProcessingLease is { } lease)
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(lease, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(RetryDelay, TimeSpan.Zero);
        if (!Enum.IsDefined(OnStoreUnavailable))
            throw new ArgumentOutOfRangeException(nameof(OnStoreUnavailable));
    }
}

/// <summary>The result of atomically acquiring a processing lease for one delivery.</summary>
public enum InboxClaimStatus
{
    Acquired,
    Processing,
    Completed,
}

/// <summary>An inbox that distinguishes a live claim from a completed delivery across consumers.</summary>
public interface ILeasedInboxStore : IInboxStore
{
    /// <summary>Acquire an absent or expired key, or return the state of its current owner.</summary>
    ValueTask<InboxClaimStatus> ClaimAsync(
        string key,
        Guid claimToken,
        TimeSpan lease,
        CancellationToken cancellationToken = default
    );

    /// <summary>Mark the matching claim complete for the full window. Throw if superseded. A stale release must preserve completed entries.</summary>
    ValueTask CompleteAsync(
        string key,
        Guid claimToken,
        TimeSpan window,
        CancellationToken cancellationToken = default
    );
}
