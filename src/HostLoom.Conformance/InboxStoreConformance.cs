using Xunit;

namespace HostLoom.Conformance;

/// <summary>Inherit in an xUnit v3 project. Supply a fresh inbox and its expiry clock per test.</summary>
public abstract class InboxStoreConformance
{
    protected abstract IInboxStore Store { get; }
    protected abstract ConformanceClock Clock { get; }

    [Fact]
    public async Task Unexpired_record_blocks_duplicates_and_expiry_permits_a_new_owner()
    {
        var key = Guid.NewGuid().ToString("N");
        var ct = TestContext.Current.CancellationToken;
        var window = TimeSpan.FromSeconds(1);
        Assert.True(await Store.TryRecordAsync(key, Guid.NewGuid(), window, ct));
        Assert.False(await Store.TryRecordAsync(key, Guid.NewGuid(), window, ct));
        await Clock.AdvanceAsync(window);
        Assert.True(await Store.TryRecordAsync(key, Guid.NewGuid(), window, ct));
    }
}

/// <summary>Additional scenarios for inbox stores that implement token-matched release.</summary>
public abstract class ReleasableInboxStoreConformance : InboxStoreConformance
{
    [Fact]
    public async Task Only_the_current_claim_token_can_release_a_record()
    {
        var key = Guid.NewGuid().ToString("N");
        var ct = TestContext.Current.CancellationToken;
        var window = TimeSpan.FromSeconds(1);
        var first = Guid.NewGuid();
        var replacement = Guid.NewGuid();
        Assert.True(await Store.TryRecordAsync(key, first, window, ct));
        await Clock.AdvanceAsync(window);
        Assert.True(await Store.TryRecordAsync(key, replacement, window, ct));
        await Store.ReleaseAsync(key, first, ct);
        Assert.False(await Store.TryRecordAsync(key, Guid.NewGuid(), window, ct));
        await Store.ReleaseAsync(key, replacement, ct);
        Assert.True(await Store.TryRecordAsync(key, Guid.NewGuid(), window, ct));
    }
}

/// <summary>Additional owner and expiry checks for a processing-lease inbox.</summary>
public abstract class LeasedInboxStoreConformance : ReleasableInboxStoreConformance
{
    protected abstract override ILeasedInboxStore Store { get; }

    [Fact]
    public async Task Only_the_live_claim_can_complete_and_completion_survives_a_late_release()
    {
        var ct = TestContext.Current.CancellationToken;
        var key = Guid.NewGuid().ToString("N");
        var old = Guid.NewGuid();
        var current = Guid.NewGuid();
        var lease = TimeSpan.FromSeconds(1);
        Assert.Equal(InboxClaimStatus.Acquired, await Store.ClaimAsync(key, old, lease, ct));
        Assert.Equal(InboxClaimStatus.Processing, await Store.ClaimAsync(key, current, lease, ct));
        await Clock.AdvanceAsync(lease);
        Assert.Equal(InboxClaimStatus.Acquired, await Store.ClaimAsync(key, current, lease, ct));
        await Assert.ThrowsAnyAsync<Exception>(() =>
            Store.CompleteAsync(key, old, lease, ct).AsTask()
        );
        var window = TimeSpan.FromSeconds(4);
        await Store.CompleteAsync(key, current, window, ct);
        await Store.ReleaseAsync(key, old, ct);
        await Clock.AdvanceAsync(lease);
        Assert.Equal(
            InboxClaimStatus.Completed,
            await Store.ClaimAsync(key, Guid.NewGuid(), lease, ct)
        );
        await Clock.AdvanceAsync(window);
        Assert.Equal(
            InboxClaimStatus.Acquired,
            await Store.ClaimAsync(key, Guid.NewGuid(), lease, ct)
        );
    }
}
