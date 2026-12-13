using Microsoft.AspNetCore.Authorization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace HostLoom.AspNetCore.WebSockets;

/// <summary>
/// Proves at host start that every authorization policy a request or topic references can be
/// resolved, so a misspelled or unregistered name fails the deployment instead of surfacing as an
/// exception on the first client that reaches the route.
/// </summary>
internal sealed class WebSocketGatewayStartupValidation(
    GatewayConfiguration configuration,
    IOptions<HostLoomOptions> messaging,
    IServiceScopeFactory scopeFactory,
    IServiceProviderIsService services,
    ILogger<WebSocketGatewayStartupValidation> logger
) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        if (
            configuration.Options.RevalidationInterval.HasValue
            && !services.IsService(typeof(IWebSocketSessionRevalidator))
        )
            throw new InvalidOperationException(
                "Register an IWebSocketSessionRevalidator when configuring RevalidationInterval."
            );
        var gateway = configuration.Describe();
        foreach (
            var topic in gateway.Topics.Where(static topic =>
                topic.Keyed && topic.AuthorizationPolicy is null
            )
        )
            logger.LogWarning(
                WebSocketEvents.KeyedTopicWithoutPolicy,
                "Keyed WebSocket topic {Topic} has no authorization policy. Subscribers may select any key.",
                topic.Topic
            );

        var production = messaging.Value.RequireProductionSecurity;
        if (production)
        {
            var options = configuration.Options;
            if (
                !options.RequireAuthenticatedUser
                || options.OriginMode == WebSocketOriginMode.Disabled
                || options.IncludeRemoteFaultMessages
            )
                throw new InvalidOperationException(
                    "Production WebSockets require authentication, origin validation and sanitized remote faults."
                );

            foreach (var topic in gateway.Topics.Where(static t => t.Keyed))
            {
                var policy = topic.AuthorizationPolicy;
                if (
                    string.IsNullOrWhiteSpace(policy)
                    || policy.Equals(
                        WebSocketRoutePolicy.AnyAuthenticatedUser,
                        StringComparison.OrdinalIgnoreCase
                    )
                    || (
                        policy != TopicKeyPolicy.SubjectOnly
                        && !options.KeyAwareAuthorizationPolicies.Contains(policy)
                    )
                )
                    throw new InvalidOperationException(
                        $"Keyed WebSocket topic '{topic.Topic}' requires TopicKeyPolicy.SubjectOnly or a policy listed in KeyAwareAuthorizationPolicies."
                    );
            }
        }

        if (production || configuration.Options.RequireExplicitAuthorization)
        {
            var missingPolicies = gateway
                .Requests.Where(static r => string.IsNullOrWhiteSpace(r.AuthorizationPolicy))
                .Select(static r => r.Operation)
                .Concat(
                    gateway
                        .Topics.Where(static t => string.IsNullOrWhiteSpace(t.AuthorizationPolicy))
                        .Select(static t => t.Topic)
                )
                .ToArray();
            if (missingPolicies.Length > 0)
                throw new InvalidOperationException(
                    $"WebSocket routes require an authorization policy: {string.Join(", ", missingPolicies)}."
                );
        }
        var usages = configuration.GetAuthorizationPolicyUsages();
        if (usages.Count == 0)
        {
            return;
        }

        var scope = scopeFactory.CreateAsyncScope();
        try
        {
            var policies = scope.ServiceProvider.GetRequiredService<IAuthorizationPolicyProvider>();
            var missing = new List<string>();
            foreach (var usage in usages)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (await policies.GetPolicyAsync(usage.Policy).ConfigureAwait(false) is null)
                {
                    missing.Add($"'{usage.Policy}' (used by {string.Join(", ", usage.Routes)})");
                }
            }

            if (missing.Count > 0)
            {
                throw new InvalidOperationException(
                    "The WebSocket gateway references authorization policies that are not registered: "
                        + string.Join("; ", missing)
                        + ". Register each policy with AddAuthorization before the host starts."
                );
            }
        }
        finally
        {
            await scope.DisposeAsync().ConfigureAwait(false);
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
