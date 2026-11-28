using Xunit;

namespace HostLoom.Conformance;

/// <summary>Inherit in an xUnit v3 project with an isolated outbox and its lease clock per test.</summary>
public abstract class OutboxStoreConformance
{
    protected abstract IOutboxStore Store { get; }
    protected abstract ConformanceClock Clock { get; }

    /// <summary>Override when competing relays need separate database sessions over the same outbox.</summary>
    protected virtual IOutboxStore OtherRelay => Store;

    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(1);

    [Fact]
    public async Task Concurrent_relays_have_one_owner_and_expiry_supersedes_its_token()
    {
        var ct = TestContext.Current.CancellationToken;
        var id = await AppendAsync(ct);
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<IReadOnlyList<OutboxClaim>> Claim(IOutboxStore relay)
        {
            await start.Task.WaitAsync(ct);
            return await relay.ClaimAsync(1, Lease, ct);
        }

        var claims = Task.WhenAll(Claim(Store), Claim(OtherRelay));
        start.SetResult();
        var first = Assert.Single((await claims).SelectMany(batch => batch));
        Assert.Equal(id, first.Message.MessageId);
        await Clock.AdvanceAsync(Lease);
        var replacement = Assert.Single(await Store.ClaimAsync(1, Lease, ct));
        Assert.Equal(id, replacement.Message.MessageId);
        Assert.NotEqual(first.Token, replacement.Token);
        await Assert.ThrowsAnyAsync<Exception>(() => Store.MarkPublishedAsync(first, ct).AsTask());
        await Assert.ThrowsAnyAsync<Exception>(() =>
            Store.MarkFailedAsync(first, "Unavailable", Clock.Provider.GetUtcNow(), ct).AsTask()
        );
        await Assert.ThrowsAnyAsync<Exception>(() =>
            Store.MarkDeadLetteredAsync(first, "Unavailable", ct).AsTask()
        );
        await Store.MarkPublishedAsync(replacement, ct);
        await Clock.AdvanceAsync(Lease);
        Assert.Empty(await Store.ClaimAsync(1, Lease, ct));
    }

    [Fact]
    public async Task Due_claims_follow_enqueue_order_and_dead_letters_stay_settled()
    {
        var ct = TestContext.Current.CancellationToken;
        var first = await AppendAsync(ct);
        var second = await AppendAsync(ct);
        var claims = await Store.ClaimAsync(2, Lease, ct);
        Assert.Equal([first, second], claims.Select(claim => claim.Message.MessageId));
        await Store.MarkDeadLetteredAsync(claims[0], "Unavailable", ct);
        await Store.MarkPublishedAsync(claims[1], ct);
        await Clock.AdvanceAsync(Lease);
        Assert.Empty(await Store.ClaimAsync(2, Lease, ct));
    }

    private async Task<Guid> AppendAsync(CancellationToken ct)
    {
        var message = new OutboxMessage
        {
            MessageId = Guid.NewGuid(),
            EnqueuedAt = Clock.Provider.GetUtcNow(),
            Topic = "inventory",
            MessageType = "InventoryChanged",
            Frame = new byte[] { 1 },
        };
        await Store.AppendAsync(message, ct);
        return message.MessageId;
    }
}
