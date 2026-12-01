using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using HostLoom.Caching;
using HostLoom.Caching.DependencyInjection;
using HostLoom.Caching.Testing;
using HostLoom.DataGrid;
using HostLoom.DataGrid.Caching;
using HostLoom.DataGrid.Client;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace HostLoom.Tests;

public sealed class DataGridCacheCutoverTlsTests
{
    private const string Profile = "catalog";
    private const string RetainedKey = "eu";
    private const string UncertainKey = "us";
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(5);

    [Fact(Timeout = 35000)]
    public async Task NamedProfileCutoverDrainsPollingWithoutReplayingAnUncertainWrite()
    {
        Assert.SkipUnless(
            OperatingSystem.IsLinux(),
            "DataGrid cache cutover requires Linux TLS 1.3."
        );
        var token = TestContext.Current.CancellationToken;
        await using var fixture = new DataGridClientTlsTests.ClientCluster(
            memberCount: 1,
            allowChangeObservation: true
        );
        var leader = await fixture.Cluster.Leader(token);
        var history = new DataGridClientHistory();
        var clock = new DataGridCacheRecoveryTlsTests.PollClock();
        await using var client = fixture.Client(leader, history);
        var store = new DataGridCacheStore(client, DataGridPeerFixture.Map, clock);
        await using var original = BuildProfile(store, "DataGrid");
        var cache = original.GetRequiredKeyedService<ICache>(Profile);
        await cache.SetAsync(RetainedKey, 1, new CacheEntryOptions(Lifetime), token);
        await clock.WaitUntilParkedAsync(token);
        Assert.Equal(
            CacheLookup.Hit(1, CacheTier.L2),
            await cache.TryGetAsync<int>(RetainedKey, token)
        );
        Assert.Equal(
            CacheLookup.Hit(1, CacheTier.L1),
            await cache.TryGetAsync<int>(RetainedKey, token)
        );

        var mutationCommitted = new TaskCompletionSource<DataGridEntryVersion>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var pollHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseReplies = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        fixture.Override = async (runtime, request, cancellation) =>
        {
            var reply = await runtime.ExecuteAsync(
                DataGridPeerFixture.Principal,
                request,
                cancellation
            );
            if (request.Mutation?.Kind == DataGridMutationKind.PutIfAbsent)
            {
                Assert.Null(reply.Failure);
                var stored = reply.Result!.GetItem(0);
                Assert.Equal(DataGridMutationStatus.Stored, stored.Status);
                mutationCommitted.TrySetResult(stored.Version);
                await releaseReplies.Task.WaitAsync(cancellation);
                throw new IOException("The committed reply was withheld during cutover.");
            }
            if (request.Kind == DataGridMessageKind.PollChanges)
            {
                Assert.NotNull(reply.ChangePage);
                pollHeld.TrySetResult();
                await releaseReplies.Task.WaitAsync(cancellation);
            }
            return reply;
        };

        var options = new CacheEntryOptions(Lifetime) { OnUnavailable = UnavailableBehavior.Throw };
        var pending = cache.SetIfAbsentAsync(UncertainKey, 42, options, token).AsTask();
        clock.AdvanceToNextPoll();
        DataGridEntryVersion committed;
        try
        {
            committed = await mutationCommitted.Task.WaitAsync(token);
            await pollHeld.Task.WaitAsync(token);
            Assert.False(pending.IsCompleted);
            client.Disable();
            var failure = await Assert.ThrowsAsync<CacheUnavailableException>(() => pending);
            Assert.Equal(CacheFailureKind.Unavailable, failure.Kind);

            var operation = Assert.Single(
                history.GetOperations(),
                item => item.Request.Mutation?.Kind == DataGridMutationKind.PutIfAbsent
            );
            var outcome = Assert.IsType<DataGridClientOutcome>(operation.Outcome);
            Assert.Equal(DataGridClientFailureCode.OutcomeUnknown, outcome.Reply.Failure!.Code);
            Assert.True(outcome.MayHaveBeenAdmitted);
            var sent = Assert.Single(outcome.Attempts);
            Assert.True(sent.RequestSubmitted);
            Assert.Null(sent.Reply);

            await original.DisposeAsync();
            await Assert.ThrowsAsync<ObjectDisposedException>(() =>
                cache.TryGetAsync<int>(RetainedKey, token).AsTask()
            );
            // The store refuses a second subscriber until the first worker actually releases its reservation.
            clock.DiscardParkedPoll();
            await using (store.SubscribeCommitted(_ => { })) { }
            var canceledPoll = Assert.Single(
                history.GetOperations(),
                item =>
                    item.Request.Kind == DataGridMessageKind.PollChanges
                    && item.Request.ChangeCursor.HasValue
            );
            var canceledPollOutcome = Assert.IsType<DataGridClientOutcome>(canceledPoll.Outcome);
            Assert.Equal(
                DataGridClientFailureCode.QuorumUnavailable,
                canceledPollOutcome.Reply.Failure!.Code
            );
            await client.DisposeAsync();
        }
        finally
        {
            releaseReplies.TrySetResult();
            fixture.Override = null;
        }

        var replacement = new RecordingCacheStore(new InMemoryDistributedCacheStore());
        await using var next = BuildProfile(replacement, "Replacement");
        var active = next.GetRequiredKeyedService<ICache>(Profile);
        Assert.Empty(replacement.Calls);
        Assert.False((await active.TryGetAsync<int>(UncertainKey, token)).Found);
        Assert.False((await active.TryGetAsync<int>(RetainedKey, token)).Found);
        Assert.True(await active.SetIfAbsentAsync(RetainedKey, 9, options, token));
        Assert.Equal(
            CacheLookup.Hit(9, CacheTier.L1),
            await active.TryGetAsync<int>(RetainedKey, token)
        );
        Assert.Equal(
            new RecordedCacheCall[]
            {
                new("get", $"{Profile}:cache:data:{UncertainKey}"),
                new("get", $"{Profile}:cache:data:{RetainedKey}"),
                new("set-if-absent", $"{Profile}:cache:data:{RetainedKey}"),
            },
            replacement.Calls
        );

        await using var verifier = fixture.Client(leader, otherWriter: true);
        var read = await verifier.ExecuteAsync(
            DataGridClientRequest.Read(
                DataGridPeerFixture.Map,
                [DataGridKey.FromUtf8($"{Profile}:cache:data-v2::{UncertainKey}")]
            ),
            token
        );
        Assert.Null(read.Reply.Failure);
        Assert.Equal(committed, read.Reply.Read!.GetItem(0)!.Version);
        fixture.AssertHealthy();
    }

    private static ServiceProvider BuildProfile<TStore>(TStore store, string name)
        where TStore : class, IDistributedCacheStore
    {
        var services = new ServiceCollection();
        services.AddKeyedSingleton(Profile, store);
        services
            .AddHostLoomCaching(Profile, options => options.Namespace = Profile)
            .UseStore<TStore>(name)
            .UseSystemTextJson(
                new JsonSerializerOptions { TypeInfoResolver = new DefaultJsonTypeInfoResolver() }
            );
        return services.BuildServiceProvider();
    }
}
