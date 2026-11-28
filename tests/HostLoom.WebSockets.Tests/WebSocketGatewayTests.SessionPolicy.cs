using System.Net.WebSockets;
using System.Security.Claims;
using HostLoom.AspNetCore.WebSockets;
using HostLoom.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace HostLoom.Tests;

public sealed partial class WebSocketGatewayTests
{
    [Fact]
    public async Task Subject_cap_rejects_extra_session_then_releases_its_place()
    {
        var token = TestContext.Current.CancellationToken;
        using var metrics = new WebSocketMetricRecorder();
        var services = new ServiceCollection();
        services
            .AddHostLoom()
            .UseInMemory()
            .AddWebSocketGateway(o => o.MaximumSessionsPerSubject = 1);
        await using var provider = services.BuildServiceProvider();
        var factory = provider.GetRequiredService<WebSocketSessionFactory>();
        var directory = provider.GetRequiredService<IWebSocketSessionDirectory>();
        var codec = new JsonWebSocketHubProtocol();
        var firstUser = SessionUser("customer-1");
        using var first = new ScriptedWebSocket();
        using var extra = new ScriptedWebSocket();
        using var other = new ScriptedWebSocket();
        using var replacement = new ScriptedWebSocket();
        var firstRun = factory.Create(first, codec, firstUser).RunAsync(token);
        var otherRun = factory.Create(other, codec, SessionUser("customer-2")).RunAsync(token);
        try
        {
            await first.ReadSentAsync(token);
            await other.ReadSentAsync(token);
            await factory.Create(extra, codec, firstUser).RunAsync(token);
            Assert.Equal(WebSocketCloseStatus.PolicyViolation, extra.CloseStatus);
            Assert.Equal("subject_session_limit", extra.CloseStatusDescription);
            Assert.Equal(2, directory.Count);
            Assert.Contains(
                metrics.Measurements("hostloom.websocket.handshake.rejected"),
                metric => metric.Tag(WebSocketDiagnostics.ReasonTag) is "subject_session_limit"
            );
            first.EnqueueClose();
            await firstRun;
            Assert.Empty(directory.GetSessionsBySubject("customer-1"));
            var restored = factory.Create(replacement, codec, firstUser);
            var run = restored.RunAsync(token);
            try
            {
                await replacement.ReadSentAsync(token);
                Assert.Equal(
                    restored.Id,
                    Assert.Single(directory.GetSessionsBySubject("customer-1")).SessionId
                );
            }
            finally
            {
                replacement.EnqueueClose();
                await run;
            }
        }
        finally
        {
            first.EnqueueClose();
            other.EnqueueClose();
            await Task.WhenAll(firstRun, otherRun);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Session_revalidation_closes_revoked_or_unverifiable_sessions(bool revoked)
    {
        var clock = new TestClock();
        var token = TestContext.Current.CancellationToken;
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        var check = new SessionCheck(revoked);
        services.AddScoped<IWebSocketSessionRevalidator>(_ => check);
        services
            .AddHostLoom()
            .UseInMemory()
            .AddWebSocketGateway(o => o.RevalidationInterval = TimeSpan.FromMinutes(1));
        await using var provider = services.BuildServiceProvider();
        using var socket = new ScriptedWebSocket();
        var principal = SessionUser("customer-1");
        var session = provider
            .GetRequiredService<WebSocketSessionFactory>()
            .Create(socket, new JsonWebSocketHubProtocol(), principal);
        var run = session.RunAsync(token);
        await socket.ReadSentAsync(token);
        clock.Advance(TimeSpan.FromMinutes(1));
        await run.WaitAsync(TimeSpan.FromSeconds(5), token);
        Assert.Same(principal, check.Observed);
        Assert.Equal(revoked ? "revoked" : "revalidation_failed", socket.CloseStatusDescription);
        Assert.Equal(
            revoked
                ? WebSocketCloseStatus.PolicyViolation
                : WebSocketCloseStatus.InternalServerError,
            socket.CloseStatus
        );
    }

    [Fact]
    public async Task Revalidation_timeout_closes_a_session_while_the_checker_is_pending()
    {
        var clock = new TestClock();
        var token = TestContext.Current.CancellationToken;
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        var checker = new PendingSessionCheck();
        services.AddScoped<IWebSocketSessionRevalidator>(_ => checker);
        services
            .AddHostLoom()
            .UseInMemory()
            .AddWebSocketGateway(o => o.RevalidationInterval = TimeSpan.FromMinutes(1));
        await using var provider = services.BuildServiceProvider();
        using var socket = new ScriptedWebSocket();
        var session = provider
            .GetRequiredService<WebSocketSessionFactory>()
            .Create(socket, new JsonWebSocketHubProtocol(), SessionUser("customer-1"));
        var run = session.RunAsync(token);
        try
        {
            await socket.ReadSentAsync(token);
            clock.Advance(TimeSpan.FromMinutes(1));
            await checker.Started.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
            clock.Advance(TimeSpan.FromMinutes(1));
            await run.WaitAsync(TimeSpan.FromSeconds(5), token);
            Assert.Equal("revalidation_failed", socket.CloseStatusDescription);
            Assert.Empty(provider.GetRequiredService<IWebSocketSessionDirectory>().GetSessions());
        }
        finally
        {
            checker.Result.TrySetResult(true);
            socket.EnqueueClose();
            await run.WaitAsync(TimeSpan.FromSeconds(5), token);
        }
    }

    private sealed class PendingSessionCheck : IWebSocketSessionRevalidator
    {
        internal TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<bool> Result { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<bool> RevalidateAsync(
            ClaimsPrincipal principal,
            CancellationToken cancellationToken
        )
        {
            Started.TrySetResult();
            return new(Result.Task);
        }
    }

    [Fact]
    public async Task Periodic_validation_requires_an_application_checker_at_startup()
    {
        var builder = Host.CreateApplicationBuilder();
        builder
            .Services.AddHostLoom()
            .UseInMemory()
            .AddWebSocketGateway(o => o.RevalidationInterval = TimeSpan.FromMinutes(1));
        using var host = builder.Build();
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            host.StartAsync(TestContext.Current.CancellationToken)
        );
        Assert.Contains(
            nameof(IWebSocketSessionRevalidator),
            failure.Message,
            StringComparison.Ordinal
        );
    }

    private static ClaimsPrincipal SessionUser(string subject) =>
        new(new ClaimsIdentity([new Claim(ClaimTypes.NameIdentifier, subject)], "test"));

    private sealed class SessionCheck(bool revoked) : IWebSocketSessionRevalidator
    {
        public ClaimsPrincipal? Observed { get; private set; }

        public ValueTask<bool> RevalidateAsync(
            ClaimsPrincipal principal,
            CancellationToken cancellationToken
        )
        {
            Observed = principal;
            return revoked
                ? ValueTask.FromResult(false)
                : throw new IOException("Credential service unavailable.");
        }
    }
}
