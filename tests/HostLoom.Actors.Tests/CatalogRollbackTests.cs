using System.Collections.Immutable;
using HostLoom.Actors;
using HostLoom.Actors.DependencyInjection;
using HostLoom.Examples.Actors;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace HostLoom.Tests;

public sealed class CatalogRollbackTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task HostDeadlineDoesNotTransferOwnershipDuringActiveIo()
    {
        var token = TestContext.Current.CancellationToken;
        var clock = new TestClock();
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var baselineLoading = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var publish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var current = 1;
        async ValueTask<ImmutableArray<string>> LoadAsync(
            string region,
            int version,
            CancellationToken stopping
        )
        {
            if (version == 2)
            {
                held.SetResult();
                await release.Task.WaitAsync(Bound, token);
            }
            if (version == 3)
            {
                baselineLoading.SetResult();
                await publish.Task.WaitAsync(Bound, stopping);
            }
            return [FormattableString.Invariant($"{region}-{version}")];
        }
        using var host = new HostBuilder()
            .ConfigureServices(services =>
                services.AddSingleton<TimeProvider>(clock).AddLocalActorSystem(1, 2, Bound)
            )
            .Build();
        await host.StartAsync(token);
        var system = host.Services.GetRequiredService<ActorSystem>();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
        var owner = new RegionalCatalogOwner(
            system,
            "eu",
            (_, _) => ValueTask.FromResult(current),
            LoadAsync,
            Bound,
            clock
        );
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var actor = owner.RunAsync(_ => ready.SetResult(), stop.Token);
        await ready.Task.WaitAsync(Bound, token);
        var turn = owner.SendAsync(CatalogRequest.Refresh(2), Bound).AsTask();
        try
        {
            await held.Task.WaitAsync(Bound, token);
            current = 3;
            var waitBudget = TimeSpan.FromMilliseconds(50);
            using var deadline = new CancellationTokenSource(waitBudget, clock);
            var shutdown = host.StopAsync(deadline.Token);
            Assert.Equal(CatalogBackend.Unavailable, owner.ServingBackend);
            clock.Advance(waitBudget);
            await Assert
                .ThrowsAnyAsync<OperationCanceledException>(() => shutdown)
                .WaitAsync(Bound, token);
            Assert.False(actor.IsCompleted);
            Assert.Equal(1, system.Snapshot.Executing);
            Assert.Equal(
                CatalogStatus.Unavailable,
                (await owner.SendAsync(CatalogRequest.Read, Bound)).Status
            );
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                owner.RunBaselineAsync(() => Assert.Fail(), stop.Token)
            );
            Assert.False(baselineLoading.Task.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
        }
        Assert.Equal(2, (await turn.WaitAsync(Bound, token)).Snapshot?.Version);
        await actor.WaitAsync(Bound, token);
        await system.StopAsync(token).WaitAsync(Bound, token);
        Assert.Equal(0, system.Snapshot.Actors);
        var serving = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var baseline = owner.RunBaselineAsync(() => serving.SetResult(), stop.Token);
        try
        {
            await baselineLoading.Task.WaitAsync(Bound, token);
            Assert.Equal(CatalogBackend.Unavailable, owner.ServingBackend);
            publish.SetResult();
            await serving.Task.WaitAsync(Bound, token);
            Assert.Equal(CatalogBackend.Semaphore, owner.ServingBackend);
            var reply = await owner.SendAsync(CatalogRequest.Read, Bound);
            Assert.Equal(3, reply.Snapshot?.Version);
            Assert.Equal(["eu-3"], reply.Snapshot!.Items.ToArray());
        }
        finally
        {
            publish.TrySetResult();
            await stop.CancelAsync();
            await baseline.WaitAsync(Bound, token);
        }
        Assert.Equal(CatalogBackend.Unavailable, owner.ServingBackend);
    }

    [Fact]
    public async Task BaselineRetainsOwnershipAfterItsCallerTimesOut()
    {
        var token = TestContext.Current.CancellationToken;
        var clock = new TestClock();
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async ValueTask<ImmutableArray<string>> LoadAsync(
            string region,
            int version,
            CancellationToken stopping
        )
        {
            if (version == 2)
            {
                held.SetResult();
                await release.Task.WaitAsync(Bound, token);
            }
            return ["books"];
        }
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
        await using var system = new ActorSystem(1, 1, Bound, clock);
        var owner = new RegionalCatalogOwner(
            system,
            "eu",
            (_, _) => ValueTask.FromResult(1),
            LoadAsync,
            Bound,
            clock
        );
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lifetime = owner.RunBaselineAsync(() => ready.SetResult(), stop.Token);
        try
        {
            await ready.Task.WaitAsync(Bound, token);
            var budget = TimeSpan.FromMilliseconds(10);
            var abandoned = owner.SendAsync(CatalogRequest.Refresh(2), budget).AsTask();
            await held.Task.WaitAsync(Bound, token);
            var queued = owner.SendAsync(CatalogRequest.Read, Bound).AsTask();
            clock.Advance(budget);
            await Assert.ThrowsAsync<TimeoutException>(() => abandoned).WaitAsync(Bound, token);
            await stop.CancelAsync();
            Assert.Equal(CatalogBackend.Unavailable, owner.ServingBackend);
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                owner.RunAsync(_ => Assert.Fail(), token)
            );
            Assert.False(lifetime.IsCompleted);
            release.SetResult();
            Assert.Equal(2, (await queued.WaitAsync(Bound, token)).Snapshot?.Version);
        }
        finally
        {
            release.TrySetResult();
            await stop.CancelAsync();
            await lifetime.WaitAsync(Bound, token);
        }
    }
}
