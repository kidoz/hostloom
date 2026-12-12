using HostLoom.Actors;
using HostLoom.Actors.DependencyInjection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace HostLoom.Tests;

public sealed class HostedActorReadinessTests
{
    private static readonly TimeSpan Bound = ActorTestKit.WaitBound;
    private static CancellationToken Token => TestContext.Current.CancellationToken;
    private const string Name = "hostloom-actors-ready";

    private sealed class Gate
    {
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal async ValueTask HoldAsync(CancellationToken token)
        {
            Entered.SetResult();
            await Release.Task.WaitAsync(Bound, token);
        }
    }

    private sealed class Scenario
    {
        internal int Created;
        internal int Disposed;
        internal int HoldGeneration { get; init; }
        internal Gate Startup { get; } = new();
        internal bool FailStartup { get; init; }
        internal ActorTestProbe<int, int> Turns { get; } =
            new(
                3,
                Bound,
                value => value < 0 ? throw new FormatException("Private handler error") : value
            );
    }

    private sealed class Worker(Scenario scenario)
        : IActor<int, int>,
            IActorLifecycle,
            IAsyncDisposable
    {
        private readonly int _generation = Interlocked.Increment(ref scenario.Created);

        public async ValueTask PreStartAsync(CancellationToken stopping)
        {
            if (_generation == scenario.HoldGeneration)
                await scenario.Startup.HoldAsync(stopping);
            if (scenario.FailStartup)
                throw new FormatException("Private startup error");
        }

        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping) =>
            scenario.Turns.ReceiveAsync(message, stopping);

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref scenario.Disposed);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class Peer : IActor<string, string>
    {
        public ValueTask<string> ReceiveAsync(string message, CancellationToken stopping) =>
            ValueTask.FromResult(message);
    }

    private static IServiceCollection Services(Scenario scenario) =>
        new ServiceCollection()
            .AddLogging()
            .AddSingleton(scenario)
            .AddLocalActorSystem(3, 1, Bound);

    private static ActorHostedService Hosted(IServiceProvider provider) =>
        provider.GetServices<IHostedService>().OfType<ActorHostedService>().Single();

    private static async Task CheckAsync(
        IServiceProvider provider,
        HealthStatus expected,
        params (string State, int Count)[] counts
    )
    {
        var system = provider.GetRequiredService<ActorSystem>();
        var before = system.Snapshot;
        var health = provider.GetRequiredService<HealthCheckService>();
        var report = await health.CheckHealthAsync(Token).WaitAsync(Bound, Token);
        var entry = Assert.Single(report.Entries);
        Assert.Equal(Name, entry.Key);
        Assert.Equal("ready", Assert.Single(entry.Value.Tags));
        Assert.Equal(expected, entry.Value.Status);
        Assert.Null(entry.Value.Exception);
        Assert.DoesNotContain(
            "Private",
            entry.Value.Description ?? string.Empty,
            StringComparison.Ordinal
        );
        Assert.Equal(9, entry.Value.Data.Count);
        foreach (var (key, _) in counts)
            Assert.True(entry.Value.Data.ContainsKey(key));
        foreach (var (key, value) in entry.Value.Data)
        {
            var count = counts.SingleOrDefault(pair => pair.State == key).Count;
            Assert.Equal(count, Assert.IsType<int>(value));
        }
        Assert.Equal(before, system.Snapshot);
    }

    [Fact]
    public async Task ReadinessIsPassiveBeforeStartupWhileBoundAtCapacityAndThroughDrain()
    {
        var scenario = new Scenario { HoldGeneration = 1 };
        var services = Services(scenario).AddLocalActor<int, int, Worker>();
        services.AddHealthChecks().AddLocalActorReadiness().AddLocalActorReadiness();
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        var sender = provider.GetRequiredService<IActorRef<int, int>>();
        await CheckAsync(provider, HealthStatus.Unhealthy, ("registered", 1), ("notStarted", 1));
        Assert.Equal(0, scenario.Created);
        Assert.Throws<InvalidOperationException>(() => sender.TryTell(0));

        var host = Hosted(provider);
        var starting = host.StartAsync(Token);
        try
        {
            await scenario.Startup.Entered.Task.WaitAsync(Bound, Token);
            await CheckAsync(provider, HealthStatus.Unhealthy, ("registered", 1), ("starting", 1));
            Assert.False(starting.IsCompleted);
            Assert.Throws<InvalidOperationException>(() => sender.TryTell(0));
            scenario.Startup.Release.SetResult();
            await starting.WaitAsync(Bound, Token);
            await CheckAsync(provider, HealthStatus.Healthy, ("registered", 1), ("ready", 1));
            Assert.Empty(scenario.Turns.Entries);
            Assert.Equal(ActorAdmission.Accepted, sender.TryTell(1));
            await scenario.Turns.WaitForFirstEntryAsync(Token);
            Assert.Equal(ActorAdmission.Accepted, sender.TryTell(2));
            var waiting = sender.TellAsync(3, Token).AsTask();
            for (var i = 0; i < 3; i++)
                await CheckAsync(
                    provider,
                    HealthStatus.Healthy,
                    ("registered", 1),
                    ("ready", 1),
                    ("full", 1)
                );
            Assert.False(waiting.IsCompleted);
            Assert.Equal([1], scenario.Turns.Entries);
            Assert.Equal(1, scenario.Created);
            var stop = host.StopAsync(Token);
            Assert.Equal(ActorAdmission.Stopped, await waiting.WaitAsync(Bound, Token));
            await CheckAsync(provider, HealthStatus.Unhealthy, ("registered", 1), ("stopping", 1));
            Assert.False(stop.IsCompleted);
            Assert.Equal(0, scenario.Disposed);
            scenario.Turns.Release();
            await stop.WaitAsync(Bound, Token);
            await CheckAsync(provider, HealthStatus.Unhealthy, ("registered", 1), ("stopped", 1));
            Assert.Equal([1, 2], scenario.Turns.Entries);
            Assert.Equal(1, scenario.Disposed);
        }
        finally
        {
            scenario.Startup.Release.TrySetResult();
            scenario.Turns.Release();
        }
    }

    [Fact]
    public async Task FailedStartupLeavesRolledBackRegistrationsUnavailable()
    {
        var scenario = new Scenario { HoldGeneration = 1, FailStartup = true };
        var services = Services(scenario)
            .AddLocalActor<string, string, Peer>()
            .AddLocalActor<int, int, Worker>();
        services.AddHealthChecks().AddLocalActorReadiness();
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        var startup = Hosted(provider).StartAsync(Token);
        try
        {
            await scenario.Startup.Entered.Task.WaitAsync(Bound, Token);
            await CheckAsync(
                provider,
                HealthStatus.Unhealthy,
                ("registered", 2),
                ("ready", 1),
                ("starting", 1)
            );
        }
        finally
        {
            scenario.Startup.Release.TrySetResult();
        }
        await Assert.ThrowsAsync<FormatException>(() => startup).WaitAsync(Bound, Token);
        await CheckAsync(
            provider,
            HealthStatus.Unhealthy,
            ("registered", 2),
            ("stopped", 1),
            ("faulted", 1)
        );
        Assert.Equal(1, scenario.Disposed);
        Assert.Empty(scenario.Turns.Entries);
    }

    [Fact]
    public async Task AHealthyPeerAndAnUnregisteredActorCannotHideATerminalFailure()
    {
        var scenario = new Scenario();
        scenario.Turns.Release();
        var services = Services(scenario)
            .AddLocalActor<int, int, Worker>()
            .AddLocalActor<string, string, Peer>();
        services.AddHealthChecks().AddLocalActorReadiness();
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        var host = Hosted(provider);
        await host.StartAsync(Token).WaitAsync(Bound, Token);
        var system = provider.GetRequiredService<ActorSystem>();
        var direct = system.Spawn<string, string>(() => new Peer());
        await CheckAsync(provider, HealthStatus.Healthy, ("registered", 2), ("ready", 2));
        var owner = provider.GetRequiredService<ActorHandle<int, int>>();
        Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(-1));
        Assert.IsType<ActorFaultException>(await owner.ExpectFaultedAsync(Token));
        await CheckAsync(
            provider,
            HealthStatus.Unhealthy,
            ("registered", 2),
            ("ready", 1),
            ("faulted", 1)
        );
        Assert.True(direct.IsAdmissionOpen);
        Assert.Equal(2, system.Snapshot.Actors);
        Assert.Equal([-1], scenario.Turns.Entries);
        await host.StopAsync(Token).WaitAsync(Bound, Token);
        await CheckAsync(
            provider,
            HealthStatus.Unhealthy,
            ("registered", 2),
            ("stopped", 1),
            ("faulted", 1)
        );
    }

    [Fact]
    public async Task OpenAdmissionDuringReplacementDoesNotSignalReadiness()
    {
        var scenario = new Scenario { HoldGeneration = 2 };
        scenario.Turns.Release();
        var services = Services(scenario)
            .AddLocalActor<int, int, Worker>(new ActorRestartOptions(1, Bound));
        services.AddHealthChecks().AddLocalActorReadiness();
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        var host = Hosted(provider);
        await host.StartAsync(Token).WaitAsync(Bound, Token);
        var owner = provider.GetRequiredService<ActorHandle<int, int>>();
        Assert.Equal(ActorAdmission.Accepted, owner.Ref.TryTell(-1));
        try
        {
            await scenario.Startup.Entered.Task.WaitAsync(Bound, Token);
            Assert.True(owner.IsAdmissionOpen);
            var queued = owner.Ref.AskAsync(1, Bound, Token).AsTask();
            await CheckAsync(
                provider,
                HealthStatus.Unhealthy,
                ("registered", 1),
                ("restarting", 1),
                ("full", 1)
            );
            Assert.False(queued.IsCompleted);
            Assert.Equal([-1], scenario.Turns.Entries);
            scenario.Startup.Release.SetResult();
            Assert.Equal(1, await queued.WaitAsync(Bound, Token));
            // The reply is published just before the turn's executing gauge drops.
            var system = provider.GetRequiredService<ActorSystem>();
            await TestWait.WaitUntilAsync(() => system.Snapshot.Executing == 0);
            await CheckAsync(provider, HealthStatus.Healthy, ("registered", 1), ("ready", 1));
            Assert.Equal(2, scenario.Created);
            Assert.Equal(1, scenario.Disposed);
        }
        finally
        {
            scenario.Startup.Release.TrySetResult();
        }
        await host.StopAsync(Token).WaitAsync(Bound, Token);
    }

    [Fact]
    public async Task ReadinessIsOptInAndNeverRegistersALivenessCheck()
    {
        var services = Services(new Scenario()).AddLocalActor<string, string, Peer>();
        var checks = services.AddHealthChecks();
        await using (var plain = services.BuildServiceProvider(validateScopes: true))
        {
            var health = plain.GetRequiredService<HealthCheckService>();
            Assert.Empty((await health.CheckHealthAsync(Token)).Entries);
        }

        Assert.Throws<ArgumentException>(() => checks.AddLocalActorReadiness(" "));
        checks.AddLocalActorReadiness("catalog-ready");
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        var registered = provider.GetRequiredService<HealthCheckService>();
        var live = await registered.CheckHealthAsync(r => r.Tags.Contains("live"), Token);
        var ready = await registered.CheckHealthAsync(r => r.Tags.Contains("ready"), Token);
        Assert.Empty(live.Entries);
        Assert.Equal("catalog-ready", Assert.Single(ready.Entries).Key);
        Assert.Equal(HealthStatus.Unhealthy, ready.Status);
    }

    [Fact]
    public async Task EmptyRegistrationSetCannotReportHealthyEvenWithDirectActors()
    {
        var services = Services(new Scenario());
        services.AddHealthChecks().AddLocalActorReadiness();
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        var host = Hosted(provider);
        await host.StartAsync(Token).WaitAsync(Bound, Token);
        var system = provider.GetRequiredService<ActorSystem>();
        var direct = system.Spawn<string, string>(() => new Peer());
        await CheckAsync(provider, HealthStatus.Unhealthy);
        Assert.True(direct.IsAdmissionOpen);
        await host.StopAsync(Token).WaitAsync(Bound, Token);
    }

    [Fact]
    public async Task ProvidersSharingServiceDescriptorsHaveIndependentReadiness()
    {
        var services = Services(new Scenario());
        services.AddHealthChecks().AddLocalActorReadiness();
        services.AddLocalActor<string, string, Peer>();
        await using var first = services.BuildServiceProvider(validateScopes: true);
        await using var second = services.BuildServiceProvider(validateScopes: true);
        var a = Hosted(first);
        var b = Hosted(second);
        await a.StartAsync(Token).WaitAsync(Bound, Token);
        await CheckAsync(first, HealthStatus.Healthy, ("registered", 1), ("ready", 1));
        await CheckAsync(second, HealthStatus.Unhealthy, ("registered", 1), ("notStarted", 1));
        await b.StartAsync(Token).WaitAsync(Bound, Token);
        await a.StopAsync(Token).WaitAsync(Bound, Token);
        await CheckAsync(first, HealthStatus.Unhealthy, ("registered", 1), ("stopped", 1));
        await CheckAsync(second, HealthStatus.Healthy, ("registered", 1), ("ready", 1));
        await b.StopAsync(Token).WaitAsync(Bound, Token);
    }

    [Fact]
    public async Task CancelledStartupCannotLeaveAReadyRegistration()
    {
        var scenario = new Scenario { HoldGeneration = 1 };
        var services = new ServiceCollection()
            .AddLogging()
            .AddSingleton(scenario)
            .AddLocalActorSystem(1, 1, TimeSpan.Zero)
            .AddLocalActor<int, int, Worker>();
        services.AddHealthChecks().AddLocalActorReadiness();
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Token);
        var startup = Hosted(provider).StartAsync(cancel.Token);
        try
        {
            await scenario.Startup.Entered.Task.WaitAsync(Bound, Token);
            await cancel.CancelAsync();
            await Assert
                .ThrowsAnyAsync<OperationCanceledException>(() => startup)
                .WaitAsync(Bound, Token);
            await CheckAsync(provider, HealthStatus.Unhealthy, ("registered", 1), ("stopped", 1));
            Assert.Equal(1, scenario.Disposed);
            Assert.Empty(scenario.Turns.Entries);
        }
        finally
        {
            scenario.Startup.Release.TrySetResult();
        }
    }
}
