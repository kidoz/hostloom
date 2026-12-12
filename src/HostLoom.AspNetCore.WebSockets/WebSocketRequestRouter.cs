using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Security.Claims;
using Microsoft.AspNetCore.Authorization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace HostLoom.AspNetCore.WebSockets;

internal sealed class WebSocketRequestRouter(
    GatewayConfiguration configuration,
    IServiceScopeFactory scopeFactory,
    ILogger<WebSocketRequestRouter> logger,
    TimeProvider timeProvider
)
{
    public async ValueTask<HubFrame> RouteAsync(
        HubFrame frame,
        ClaimsPrincipal user,
        CancellationToken cancellationToken,
        string? protocol = null
    )
    {
        if (
            string.IsNullOrWhiteSpace(frame.Operation)
            || !configuration.TryGetRequest(frame.Operation, out var route)
        )
        {
            return Fault(
                frame.StreamId,
                HubFaultCodes.OperationNotFound,
                "The requested operation is not registered."
            );
        }

        using var activity = WebSocketDiagnostics.StartRequestActivity(route.Name, protocol);
        try
        {
            var authorized = await OpenAuthorizedScopeAsync(
                    user,
                    new WebSocketOperationResource(route.Name, route.Destination),
                    route.AuthorizationPolicy,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (authorized is not { } scope)
            {
                return CompleteActivity(
                    activity,
                    cancellationToken.IsCancellationRequested
                        ? Fault(frame.StreamId, HubFaultCodes.Canceled, "The request was canceled.")
                        : Fault(
                            frame.StreamId,
                            HubFaultCodes.Forbidden,
                            "The caller is not authorized for this operation."
                        )
                );
            }

            try
            {
                if (frame.Payload is not { } payload)
                {
                    return CompleteActivity(
                        activity,
                        Fault(
                            frame.StreamId,
                            HubFaultCodes.InvalidPayload,
                            "A request payload is required."
                        )
                    );
                }

                var timeout = configuration.Options.DefaultRequestTimeout;
                if (frame.TimeoutMilliseconds is { } milliseconds)
                {
                    if (
                        milliseconds <= 0
                        || milliseconds
                            > configuration.Options.MaximumRequestTimeout.TotalMilliseconds
                    )
                    {
                        return CompleteActivity(
                            activity,
                            Fault(
                                frame.StreamId,
                                HubFaultCodes.InvalidFrame,
                                "The request timeout is outside the allowed range."
                            )
                        );
                    }

                    timeout = TimeSpan.FromMilliseconds(milliseconds);
                }

                try
                {
                    var invoker = (IWebSocketRequestInvoker)
                        scope.ServiceProvider.GetRequiredService(route.InvokerType);
                    var response = await invoker
                        .InvokeAsync(payload, route.Destination, timeout, cancellationToken)
                        .ConfigureAwait(false);
                    return CompleteActivity(
                        activity,
                        new HubFrame
                        {
                            Kind = HubFrameKind.Response,
                            StreamId = frame.StreamId,
                            Payload = response,
                        }
                    );
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    return CompleteActivity(
                        activity,
                        Fault(frame.StreamId, HubFaultCodes.Canceled, "The request was canceled.")
                    );
                }
                catch (RequestTimeoutException)
                {
                    return CompleteActivity(
                        activity,
                        Fault(
                            frame.StreamId,
                            HubFaultCodes.RequestTimeout,
                            "The downstream request timed out."
                        )
                    );
                }
                catch (Exception exception)
                    when (exception is MalformedEnvelopeException or InvalidDataException)
                {
                    return CompleteActivity(
                        activity,
                        Fault(
                            frame.StreamId,
                            HubFaultCodes.InvalidPayload,
                            "The request payload could not be decoded."
                        )
                    );
                }
                catch (RemoteRequestException exception)
                {
                    var message = configuration.Options.IncludeRemoteFaultMessages
                        ? exception.Message
                        : "The downstream request failed.";
                    return CompleteActivity(
                        activity,
                        Fault(frame.StreamId, HubFaultCodes.RequestFailed, message)
                    );
                }
                catch (Exception exception)
                {
                    WebSocketLog.OperationFailed(logger, route.Name, exception);
                    return CompleteActivity(
                        activity,
                        Fault(
                            frame.StreamId,
                            HubFaultCodes.RequestFailed,
                            "The request could not be completed."
                        )
                    );
                }
            }
            finally
            {
                await scope.DisposeAsync().ConfigureAwait(false);
            }
        }
        catch
        {
            activity?.SetTag(WebSocketDiagnostics.OutcomeTag, "exception");
            activity?.SetStatus(ActivityStatusCode.Error);
            throw;
        }
    }

    public async ValueTask<bool> AuthorizeTopicAsync(
        TopicRoute topic,
        string? key,
        ClaimsPrincipal user,
        CancellationToken cancellationToken
    )
    {
        var authorized = await OpenAuthorizedScopeAsync(
                user,
                new WebSocketTopicResource(topic.Name, key),
                topic.AuthorizationPolicy,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (authorized is not { } scope)
            return false;
        await scope.DisposeAsync().ConfigureAwait(false);
        return true;
    }

    public async IAsyncEnumerable<SerializedWebSocketSnapshot> GetTopicSnapshotAsync(
        TopicRoute topic,
        WebSocketTopicSnapshotContext context,
        [EnumeratorCancellation] CancellationToken cancellationToken
    )
    {
        if (topic.SnapshotInvokerType is null)
        {
            yield break;
        }

        var scope = scopeFactory.CreateAsyncScope();
        try
        {
            var invoker = (IWebSocketTopicSnapshotInvoker)
                scope.ServiceProvider.GetRequiredService(topic.SnapshotInvokerType);
            await foreach (
                var item in invoker
                    .GetSnapshotAsync(context, topic.KeySelector, cancellationToken)
                    .WithCancellation(cancellationToken)
                    .ConfigureAwait(false)
            )
            {
                yield return item;
            }
        }
        finally
        {
            await scope.DisposeAsync().ConfigureAwait(false);
        }
    }

    // A successful request keeps the policy's scope through invocation. A late policy
    // owns its scope until completion, but can no longer admit a request or subscription.
    private async ValueTask<AsyncServiceScope?> OpenAuthorizedScopeAsync(
        ClaimsPrincipal user,
        object resource,
        string? policy,
        CancellationToken cancellationToken
    )
    {
        if (cancellationToken.IsCancellationRequested)
            return null;

        var scope = scopeFactory.CreateAsyncScope();
        if (policy is null)
            return scope;

        Task<AuthorizationResult>? pending = null;
        try
        {
            var authorization = scope.ServiceProvider.GetRequiredService<IAuthorizationService>();
            pending = authorization.AuthorizeAsync(user, resource, policy);
            var result = await pending
                .WaitAsync(
                    configuration.Options.AuthorizationTimeout,
                    timeProvider,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (result.Succeeded && !cancellationToken.IsCancellationRequested)
                return scope;
        }
        catch (Exception exception)
        {
            if (pending is not null && exception is TimeoutException or OperationCanceledException)
            {
                // IAuthorizationService has no cancellation token. Observe a late fault
                // without letting the policy hold a session open during shutdown.
                _ = ReleaseAfterAuthorizationAsync(pending, scope, policy);
                if (!cancellationToken.IsCancellationRequested)
                    WebSocketLog.AuthorizationFailed(logger, policy, exception);
                return null;
            }
            WebSocketLog.AuthorizationFailed(logger, policy, exception);
        }

        await scope.DisposeAsync().ConfigureAwait(false);
        return null;
    }

    private async Task ReleaseAfterAuthorizationAsync(
        Task pending,
        AsyncServiceScope scope,
        string policy
    )
    {
        await pending.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        try
        {
            await scope.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            WebSocketLog.AuthorizationFailed(logger, policy, exception);
        }
    }

    private static HubFrame CompleteActivity(Activity? activity, HubFrame response)
    {
        if (response.Kind is not HubFrameKind.Fault)
        {
            activity?.SetTag(WebSocketDiagnostics.OutcomeTag, "success");
            activity?.SetStatus(ActivityStatusCode.Ok);
            return response;
        }

        activity?.SetTag(WebSocketDiagnostics.FaultCodeTag, response.Code);
        if (response.Code is HubFaultCodes.Canceled)
        {
            activity?.SetTag(WebSocketDiagnostics.OutcomeTag, "canceled");
            return response;
        }

        activity?.SetTag(WebSocketDiagnostics.OutcomeTag, "fault");
        activity?.SetStatus(ActivityStatusCode.Error);
        return response;
    }

    internal static HubFrame Fault(Guid streamId, string code, string message) =>
        new()
        {
            Kind = HubFrameKind.Fault,
            StreamId = streamId,
            Code = code,
            Message = message,
        };
}
