using HostLoom.Actors;
using HostLoom.Actors.DependencyInjection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace HostLoom.Tests;

public sealed class HostedActorRestartTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private sealed class Cleanup
    {
        internal readonly TaskCompletionSource Started = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        internal readonly TaskCompletionSource Release = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        internal int Finished;
    }

    private sealed class Dependency(Cleanup cleanup, bool failConstruction) : IAsyncDisposable
    {
        internal bool FailConstruction => failConstruction;

        public async ValueTask DisposeAsync()
        {
            cleanup.Started.SetResult();
            await cleanup.Release.Task.WaitAsync(Bound, Token);
            Interlocked.Increment(ref cleanup.Finished);
        }
    }

    private sealed class Worker : IActor<bool, Dependency>
    {
        private readonly Dependency _dependency;

        public Worker(Dependency dependency)
        {
            if (dependency.FailConstruction)
                throw new InvalidOperationException("Replacement construction failed.");
            _dependency = dependency;
        }

        public ValueTask<Dependency> ReceiveAsync(bool fail, CancellationToken stopping) =>
            fail ? throw new FormatException() : ValueTask.FromResult(_dependency);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task HostShutdownJoinsFailedScopeWithoutStartingAnother(bool supervised)
    {
        var cleanup = new Cleanup();
        var resolutions = 0;
        var services = new ServiceCollection();
        services.AddScoped(_ =>
        {
            Interlocked.Increment(ref resolutions);
            return new Dependency(cleanup, false);
        });
        services.AddLocalActorSystem(1, 1, TimeSpan.Zero);
        if (supervised)
            services.AddLocalActor<bool, Dependency, Worker>(new ActorRestartOptions(1, Bound));
        else
            services.AddLocalActor<bool, Dependency, Worker>();

        ActorFaultException? shutdownFault = null;
        try
        {
            await using var provider = services.BuildServiceProvider(validateScopes: true);
            var hosted = provider.GetRequiredService<IHostedService>();
            await hosted.StartAsync(Token);
            var reference = provider.GetRequiredService<IActorRef<bool, Dependency>>();
            var owner = provider.GetRequiredService<ActorHandle<bool, Dependency>>();
            var system = provider.GetRequiredService<ActorSystem>();
            var failed = reference.AskAsync(true, Bound, Token).AsTask();
            var handlerFault = await Assert
                .ThrowsAsync<ActorFaultException>(() => failed)
                .WaitAsync(Bound, Token);
            Task stopping;
            try
            {
                await cleanup.Started.Task.WaitAsync(Bound, Token);
                Assert.Equal(supervised, owner.IsAdmissionOpen);
                stopping = hosted.StopAsync(Token);
                Assert.Equal(ActorAdmission.Stopped, reference.TryTell(false));
                Assert.Equal(1, system.Snapshot.Actors);
                Assert.False(stopping.IsCompleted);
            }
            finally
            {
                cleanup.Release.TrySetResult();
            }
            var fault = await Assert
                .ThrowsAsync<ActorFaultException>(() => stopping)
                .WaitAsync(Bound, Token);
            Assert.Same(handlerFault, fault);
            Assert.Equal(1, resolutions);
            Assert.Equal(1, cleanup.Finished);
            Assert.Equal(0, system.Snapshot.Actors);
            shutdownFault = fault;
        }
        catch (ActorFaultException error) when (ReferenceEquals(error, shutdownFault))
        {
            // Disposing the provider observes the same completed system shutdown.
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HostedRestartOwnsEachScopeUntilItsCleanupFinishes(bool failReplacement)
    {
        var firstCleanup = new Cleanup();
        var secondCleanup = new Cleanup();
        var resolutions = 0;
        var services = new ServiceCollection();
        services.AddScoped(_ =>
        {
            if (Interlocked.Increment(ref resolutions) == 1)
                return new Dependency(firstCleanup, false);
            Assert.Equal(1, firstCleanup.Finished);
            return new Dependency(secondCleanup, failReplacement);
        });
        services
            .AddLocalActorSystem(1, 1, Bound)
            .AddLocalActor<bool, Dependency, Worker>(new ActorRestartOptions(1, Bound));
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        var reference = provider.GetRequiredService<IActorRef<bool, Dependency>>();
        var hosted = provider.GetRequiredService<IHostedService>();
        var system = provider.GetRequiredService<ActorSystem>();
        await hosted.StartAsync(Token);
        var owner = provider.GetRequiredService<ActorHandle<bool, Dependency>>();
        try
        {
            var original = await reference.AskAsync(false, Bound, Token);
            var failed = reference.AskAsync(true, Bound, Token).AsTask();
            var handlerFault = await Assert
                .ThrowsAsync<ActorFaultException>(() => failed)
                .WaitAsync(Bound, Token);
            await firstCleanup.Started.Task.WaitAsync(Bound, Token);
            var queued = reference.AskAsync(false, Bound, Token).AsTask();
            Assert.Equal(ActorAdmission.Full, reference.TryTell(false));
            Assert.Equal(1, resolutions);
            Assert.False(queued.IsCompleted);
            firstCleanup.Release.SetResult();

            Task stopping;
            if (failReplacement)
            {
                // A failed constructor has already resolved a scoped dependency. Its cleanup
                // is part of construction, so termination must join that pending factory.
                await secondCleanup.Started.Task.WaitAsync(Bound, Token);
                stopping = owner.StopAsync(Token);
            }
            else
            {
                var replacement = await queued.WaitAsync(Bound, Token);
                Assert.NotSame(original, replacement);
                Assert.Same(replacement, await reference.AskAsync(false, Bound, Token));
                stopping = hosted.StopAsync(Token);
                await secondCleanup.Started.Task.WaitAsync(Bound, Token);
            }

            Assert.Equal(1, system.Snapshot.Actors);
            Assert.Equal(ActorAdmission.Stopped, reference.TryTell(false));
            Assert.False(owner.Completion.IsCompleted);
            Assert.False(stopping.IsCompleted);
            secondCleanup.Release.SetResult();
            if (failReplacement)
            {
                await Assert
                    .ThrowsAsync<ActorTerminatedException>(() => queued)
                    .WaitAsync(Bound, Token);
                var error = await Assert
                    .ThrowsAsync<AggregateException>(() => stopping)
                    .WaitAsync(Bound, Token);
                Assert.Collection(
                    error.InnerExceptions,
                    cause => Assert.Same(handlerFault, cause),
                    cause => Assert.IsType<InvalidOperationException>(cause)
                );
                await hosted.StopAsync(Token).WaitAsync(Bound, Token);
            }
            else
                await stopping.WaitAsync(Bound, Token);

            Assert.Equal(2, resolutions);
            Assert.Equal(1, firstCleanup.Finished);
            Assert.Equal(1, secondCleanup.Finished);
            Assert.Equal(0, system.Snapshot.Actors);
        }
        finally
        {
            firstCleanup.Release.TrySetResult();
            secondCleanup.Release.TrySetResult();
        }
    }
}
