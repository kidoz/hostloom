using HostLoom;
using HostLoom.Conformance;
using HostLoom.Pipelines;
using HostLoom.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using Echo = HostLoom.Tests.WireEnvelopeValidationTests.Echo;
using Echoed = HostLoom.Tests.WireEnvelopeValidationTests.Echoed;

namespace HostLoom.Tests;

public sealed class KillSwitchTests
{
    [Fact]
    public void The_trip_threshold_must_be_a_number()
    {
        var interval = TimeSpan.FromMinutes(1);
        Assert.Throws<ArgumentOutOfRangeException>(
            "tripThreshold",
            () => new KillSwitchPolicy(1, double.NaN, interval, interval)
        );
    }

    [Theory(Timeout = 30_000)]
    [InlineData(true, 1)]
    [InlineData(false, 1)]
    [InlineData(false, 60)]
    public async Task Paused_requests_release_the_timer_when_the_caller_leaves(
        bool cancel,
        int days
    )
    {
        var clock = new TestClock();
        var token = TestContext.Current.CancellationToken;
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(token);
        await using var broker = new InMemoryRequestBroker(null, clock);
        var attempts = 0;
        RequestFrameHandler refuse = (_, _) =>
        {
            Interlocked.Increment(ref attempts);
            throw new ReceiveSuspendedException("catalog", null, clock.GetUtcNow().AddDays(days));
        };
        await using var listener = await broker.ListenAsync("catalog", refuse, token);
        var timeout = TimeSpan.FromSeconds(10);
        var request = broker
            .RequestAsync("catalog", new byte[1], Guid.NewGuid(), timeout, caller.Token)
            .AsTask();
        await TestWait.WaitUntilAsync(() => clock.PendingTimers == 2 || request.IsCompleted);
        if (cancel)
        {
            await caller.CancelAsync();
            var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request);
            Assert.Equal(caller.Token, error.CancellationToken);
        }
        else
        {
            clock.Advance(timeout);
            await Assert.ThrowsAsync<RequestTimeoutException>(() => request);
        }
        await TestWait.WaitUntilAsync(() => clock.PendingTimers == 0);
        clock.Advance(TimeSpan.FromDays(days));
        Assert.Equal(1, Volatile.Read(ref attempts));
    }

    [Fact]
    public async Task A_request_waiting_before_the_switch_is_deferred_if_another_request_trips_it()
    {
        var token = TestContext.Current.CancellationToken;
        var clock = new ManualTimeProvider();
        var pause = TimeSpan.FromMinutes(1);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var attempts = 0;
        using var host = await WireEnvelopeValidationTests.StartAsync(
            () =>
            {
                if (++attempts == 1)
                    throw new InvalidOperationException("Catalog unavailable.");
            },
            builder =>
            {
                builder.Services.AddSingleton<TimeProvider>(clock);
                builder
                    .Services.AddHostLoom()
                    .ConfigureReceivePipeline(pipe =>
                        pipe.UseExecute(async context =>
                            {
                                if (context.Message is Echo { Value: "waiting" })
                                {
                                    entered.TrySetResult();
                                    await release.Task.WaitAsync(token);
                                }
                            })
                            .UseKillSwitch(new KillSwitchPolicy(1, 1, pause, pause))
                    );
            }
        );
        var client = host.Services.GetRequiredService<IRequestClient<Echo, Echoed>>();
        var waiting = client
            .GetResponseAsync("echo", new Echo("waiting"), cancellationToken: token)
            .AsTask();
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
            await Assert.ThrowsAsync<RemoteRequestException>(async () =>
                await client.GetResponseAsync("echo", new Echo("trip"), cancellationToken: token)
            );
        }
        finally
        {
            release.TrySetResult();
        }
        var refusal = await Assert.ThrowsAsync<ReceiveSuspendedException>(() => waiting);
        Assert.Equal(clock.GetUtcNow() + pause, refusal.ResumeAt);
        Assert.Equal(1, attempts);
        clock.Advance(pause);
        var reply = await client.GetResponseAsync(
            "echo",
            new Echo("waiting"),
            cancellationToken: token
        );
        Assert.Equal("waiting", reply.Value);
        Assert.Equal(2, attempts);
    }

    [Fact]
    public async Task Refusing_an_in_process_retry_does_not_replay_a_started_request()
    {
        var attempts = 0;
        var pause = TimeSpan.FromMinutes(1);
        using var host = await WireEnvelopeValidationTests.StartAsync(
            () =>
            {
                attempts++;
                throw new InvalidOperationException("Catalog unavailable.");
            },
            builder =>
                builder
                    .Services.AddHostLoom()
                    .ConfigureReceivePipeline(pipe =>
                        pipe.UseRetry(RetryPolicy.Immediate(1))
                            .UseKillSwitch(new KillSwitchPolicy(1, 1, pause, pause))
                    )
        );
        var client = host.Services.GetRequiredService<IRequestClient<Echo, Echoed>>();
        var failure = await Assert.ThrowsAsync<RemoteRequestException>(async () =>
            await client.GetResponseAsync(
                "echo",
                new Echo("retry"),
                cancellationToken: TestContext.Current.CancellationToken
            )
        );
        Assert.Equal("HandlerFault", failure.ErrorType);
        Assert.Equal(1, attempts);
    }

    [Fact]
    public async Task A_suspension_from_inside_a_request_handler_is_still_a_handler_fault()
    {
        using var host = await WireEnvelopeValidationTests.StartAsync(() =>
            throw new ReceiveSuspendedException("echo", null, DateTimeOffset.MaxValue)
        );
        var client = host.Services.GetRequiredService<IRequestClient<Echo, Echoed>>();
        var failure = await Assert.ThrowsAsync<RemoteRequestException>(async () =>
            await client.GetResponseAsync(
                "echo",
                new Echo("nested"),
                cancellationToken: TestContext.Current.CancellationToken
            )
        );
        Assert.Equal("HandlerFault", failure.ErrorType);
    }

    [Fact]
    public async Task The_ratio_pauses_the_next_delivery_until_the_restart_timeout()
    {
        var clock = new ManualTimeProvider();
        var state = new State();
        using var host = await StartAsync(
            clock,
            state,
            new KillSwitchPolicy(
                activationThreshold: 2,
                tripThreshold: 1,
                trackingPeriod: TimeSpan.FromMinutes(1),
                restartTimeout: TimeSpan.FromMinutes(1)
            )
        );
        var client = host.Services.GetRequiredService<IRequestClient<Work, Done>>();

        await Assert.ThrowsAsync<RemoteRequestException>(async () =>
            await client.GetResponseAsync(
                "work",
                new Work(),
                timeout: TimeSpan.FromMinutes(10),
                cancellationToken: TestContext.Current.CancellationToken
            )
        );
        await Assert.ThrowsAsync<RemoteRequestException>(async () =>
            await client.GetResponseAsync(
                "work",
                new Work(),
                timeout: TimeSpan.FromMinutes(10),
                cancellationToken: TestContext.Current.CancellationToken
            )
        );
        Assert.Equal(2, state.Attempts);

        var third = client.GetResponseAsync(
            "work",
            new Work(),
            timeout: TimeSpan.FromMinutes(10),
            cancellationToken: TestContext.Current.CancellationToken
        );
        await Task.Delay(50, TestContext.Current.CancellationToken);
        Assert.Equal(2, state.Attempts);
        clock.Advance(TimeSpan.FromMinutes(1));
        var done = await third;
        Assert.Equal("ok", done.Value);
        Assert.Equal(3, state.Attempts);
    }

    [Theory]
    [InlineData(1, false)]
    [InlineData(0.4, true)]
    public async Task A_success_at_the_activation_count_applies_the_window_ratio(
        double threshold,
        bool expectedPause
    )
    {
        var clock = new ManualTimeProvider();
        var state = new State();
        using var host = await StartAsync(
            clock,
            state,
            new KillSwitchPolicy(
                activationThreshold: 2,
                tripThreshold: threshold,
                trackingPeriod: TimeSpan.FromMinutes(1),
                restartTimeout: TimeSpan.FromMinutes(1)
            )
        );
        var client = host.Services.GetRequiredService<IRequestClient<Work, Done>>();
        await Assert.ThrowsAsync<RemoteRequestException>(async () =>
            await client.GetResponseAsync(
                "work",
                new Work(),
                timeout: TimeSpan.FromMinutes(10),
                cancellationToken: TestContext.Current.CancellationToken
            )
        );
        state.Allow = true;
        var done = await client.GetResponseAsync(
            "work",
            new Work(),
            timeout: TimeSpan.FromMinutes(10),
            cancellationToken: TestContext.Current.CancellationToken
        );
        Assert.Equal("ok", done.Value);
        Assert.Equal(2, state.Attempts);
        Assert.Equal(
            expectedPause,
            host.Services.GetRequiredService<ReceiveAdmission>()
                .TryGetSuspension(new ReceiveDestination("work", null), clock.GetUtcNow(), out _)
        );
    }

    [Fact]
    public async Task An_ignored_exception_does_not_trip()
    {
        var clock = new ManualTimeProvider();
        var state = new State();
        using var host = await StartAsync(
            clock,
            state,
            new KillSwitchPolicy(
                activationThreshold: 1,
                tripThreshold: 1,
                trackingPeriod: TimeSpan.FromMinutes(1),
                restartTimeout: TimeSpan.FromMinutes(1),
                shouldCount: exception => exception is not InvalidOperationException
            )
        );
        var client = host.Services.GetRequiredService<IRequestClient<Work, Done>>();
        await Assert.ThrowsAsync<RemoteRequestException>(async () =>
            await client.GetResponseAsync(
                "work",
                new Work(),
                timeout: TimeSpan.FromMinutes(10),
                cancellationToken: TestContext.Current.CancellationToken
            )
        );
        state.Allow = true;
        var done = await client.GetResponseAsync(
            "work",
            new Work(),
            timeout: TimeSpan.FromMinutes(10),
            cancellationToken: TestContext.Current.CancellationToken
        );
        Assert.Equal("ok", done.Value);
    }

    [Fact]
    public async Task A_paused_event_publish_stays_in_the_outbox()
    {
        var clock = new ManualTimeProvider();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder
            .Services.AddHostLoom()
            .UseInMemory()
            .UseInMemoryOutbox()
            .AddSubscriber<Notice, NoticeHandler>("notices");
        using var host = builder.Build();
        await host.StartAsync(TestContext.Current.CancellationToken);
        host.Services.GetRequiredService<ReceiveAdmission>()
            .Suspend(new ReceiveDestination("notices", "default"), clock.GetUtcNow().AddMinutes(5));

        await host
            .Services.GetRequiredService<IPublishEndpoint>()
            .PublishAsync("notices", new Notice("n1"), TestContext.Current.CancellationToken);

        var store = host.Services.GetRequiredService<InMemoryOutboxStore>();
        var held = false;
        for (var attempt = 0; attempt < 50 && !held; attempt++)
        {
            held =
                store.Pending.Count == 1
                && store.Pending[0].Attempts >= 1
                && store.Published.Count == 0;
            if (!held)
            {
                await Task.Delay(20, TestContext.Current.CancellationToken);
            }
        }

        Assert.True(held);
    }

    [Fact]
    public async Task The_probe_reports_the_kill_switch()
    {
        var clock = new ManualTimeProvider();
        using var host = await StartAsync(
            clock,
            new State(),
            new KillSwitchPolicy(2, 0.5, TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(10))
        );
        var probe = host
            .Services.GetRequiredService<HostLoomProbe>()
            .ReceivePipeline(TestContext.Current.CancellationToken);
        var filter = Assert.Single(probe.Children, child => child.Name == "kill-switch");
        Assert.Equal(2, filter.Properties["activationThreshold"]);
        Assert.Equal(0, filter.Properties["suspended"]);
    }

    private static async Task<IHost> StartAsync(
        ManualTimeProvider clock,
        State state,
        KillSwitchPolicy policy
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddSingleton(state);
        builder
            .Services.AddHostLoom()
            .UseInMemory()
            .ConfigureReceivePipeline(pipe => pipe.UseKillSwitch(policy, clock))
            .AddHandler<Work, Done, WorkHandler>("work");
        var host = builder.Build();
        await host.StartAsync(TestContext.Current.CancellationToken);
        return host;
    }

    public sealed record Work : IRequest<Done>;

    public sealed record Done(string Value);

    public sealed record Notice(string Reference) : IEvent;

    public sealed class State
    {
        public int Attempts { get; set; }

        public bool Allow { get; set; }
    }

    public sealed class WorkHandler(State state) : IRequestHandler<Work, Done>
    {
        public ValueTask<Done> HandleAsync(Work request, CancellationToken cancellationToken)
        {
            state.Attempts++;
            if (!state.Allow && state.Attempts <= 2)
            {
                throw new InvalidOperationException("no");
            }

            return ValueTask.FromResult(new Done("ok"));
        }
    }

    public sealed class NoticeHandler : IEventHandler<Notice>
    {
        public ValueTask HandleAsync(Notice @event, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }
}
