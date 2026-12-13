using System.Security.Claims;

namespace HostLoom.AspNetCore.WebSockets;

public sealed class HostLoomWebSocketOptions
{
    /// <summary>Gets or sets how browser-supplied Origin headers are validated.</summary>
    public WebSocketOriginMode OriginMode { get; set; } = WebSocketOriginMode.SameOrigin;

    /// <summary>
    /// Gets or sets whether clients without an Origin header are accepted. Browsers supply Origin,
    /// while native and service clients commonly do not.
    /// </summary>
    public bool AllowMissingOrigin { get; set; } = true;

    /// <summary>Gets the exact origins accepted when <see cref="OriginMode"/> is AllowList.</summary>
    public IList<string> AllowedOrigins { get; } = [];

    /// <summary>Policy applied to every operation or topic registered without its own policy.</summary>
    public string? DefaultAuthorizationPolicy { get; set; }

    /// <summary>Fail startup if any route has neither a route policy nor a gateway default.</summary>
    public bool RequireExplicitAuthorization { get; set; }

    /// <summary>
    /// Custom policies that check the requested key against the caller's permissions.
    /// Production security accepts these and <see cref="TopicKeyPolicy.SubjectOnly"/> for keyed topics.
    /// </summary>
    public ISet<string> KeyAwareAuthorizationPolicies { get; } =
        new HashSet<string>(StringComparer.Ordinal);

    /// <summary>Maximum wait for a request or subscription policy. A timeout denies the operation.</summary>
    public TimeSpan AuthorizationTimeout { get; set; } = TimeSpan.FromSeconds(10);

    public int MaximumMessageSize { get; set; } = 64 * 1024;

    public int ReceiveBufferSize { get; set; } = 4 * 1024;

    public int MaximumQueuedBytesPerConnection { get; set; } = 256 * 1024;

    public int MaximumQueuedFramesPerConnection { get; set; } = 512;

    public int MaximumConcurrentRequestsPerConnection { get; set; } = 8;

    /// <summary>
    /// Gets or sets the maximum number of simultaneous gateway sessions. Null leaves the count
    /// unbounded. A session above the limit closes with 1008 <c>session_limit</c>.
    /// </summary>
    public int? MaximumConcurrentSessions { get; set; } = 10_000;

    /// <summary>Maximum active sessions with the same authenticated subject. Null disables this limit.</summary>
    public int? MaximumSessionsPerSubject { get; set; } = 16;

    /// <summary>Interval between application checks of an established session. Null disables periodic checks.</summary>
    public TimeSpan? RevalidationInterval { get; set; }

    public int MaximumSubscriptionsPerConnection { get; set; } = 32;

    public int MaximumCreditPerSubscription { get; set; } = 1024;

    /// <summary>
    /// Gets or sets the maximum number of client control frames accepted in a one-second window.
    /// </summary>
    public int MaximumControlFramesPerSecond { get; set; } = 50;

    /// <summary>
    /// Gets or sets the maximum number of client <c>request</c> frames accepted in a one-second
    /// window. The budget is checked before any scope, authorization, or payload work, so
    /// unregistered operations count as well. Exceeding it closes with 1008 <c>rate_limited</c>.
    /// </summary>
    public int MaximumRequestsPerSecond { get; set; } = 100;

    /// <summary>
    /// Gets or sets how long a subscription may spend loading its snapshot, including time spent
    /// waiting for the client to add credit. When it elapses the stream is faulted with
    /// <c>snapshot_stalled</c>, the subscription is removed, and the provider is disposed.
    /// </summary>
    public TimeSpan SnapshotInitializationTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets the longest a session may remain connected, even when its credential has no
    /// expiry or expires later.
    /// </summary>
    public TimeSpan MaximumSessionLifetime { get; set; } = TimeSpan.FromHours(12);

    /// <summary>
    /// Gets or sets how long a close started by the server waits for the peer's close frame. The
    /// server sends its close frame after the frames already queued and keeps reading until the
    /// peer answers; when this elapses first, the connection is aborted.
    /// </summary>
    public TimeSpan CloseTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Gets or sets the claim used to identify sessions belonging to one subject.</summary>
    public string SubjectClaimType { get; set; } = ClaimTypes.NameIdentifier;

    public TimeSpan DefaultRequestTimeout { get; set; } = TimeSpan.FromSeconds(10);

    public TimeSpan MaximumRequestTimeout { get; set; } = TimeSpan.FromSeconds(30);

    public bool RequireAuthenticatedUser { get; set; } = true;

    public bool IncludeRemoteFaultMessages { get; set; }

    public IList<string> ProtocolPreference { get; } =
    [
        MessagePackWebSocketHubProtocol.ProtocolName,
        ProtobufWebSocketHubProtocol.ProtocolName,
        JsonWebSocketHubProtocol.ProtocolName,
    ];

    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaximumMessageSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(ReceiveBufferSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaximumQueuedBytesPerConnection);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaximumQueuedFramesPerConnection);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaximumConcurrentRequestsPerConnection);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(AuthorizationTimeout, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(
            AuthorizationTimeout,
            TimerLimits.MaximumDelay
        );
        if (MaximumConcurrentSessions is { } maximumSessions)
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maximumSessions);
        if (MaximumSessionsPerSubject is { } subjectLimit)
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(subjectLimit);
        if (RevalidationInterval is { } interval)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(interval, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(interval, TimerLimits.MaximumDelay);
        }
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaximumSubscriptionsPerConnection);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaximumCreditPerSubscription);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaximumControlFramesPerSecond);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaximumRequestsPerSecond);

        if (MaximumSessionLifetime <= TimeSpan.Zero)
        {
            throw new InvalidOperationException("The maximum session lifetime must be positive.");
        }

        if (
            SnapshotInitializationTimeout <= TimeSpan.Zero
            || SnapshotInitializationTimeout > TimerLimits.MaximumDelay
        )
        {
            throw new InvalidOperationException(
                "The snapshot initialization timeout must be positive and at most "
                    + $"{TimerLimits.MaximumDelay.TotalDays:F0} days."
            );
        }

        if (CloseTimeout <= TimeSpan.Zero || CloseTimeout > TimerLimits.MaximumDelay)
        {
            throw new InvalidOperationException(
                "The close timeout must be positive and at most "
                    + $"{TimerLimits.MaximumDelay.TotalDays:F0} days."
            );
        }

        if (string.IsNullOrWhiteSpace(SubjectClaimType))
        {
            throw new InvalidOperationException("The session subject claim type is required.");
        }

        if (DefaultRequestTimeout <= TimeSpan.Zero || DefaultRequestTimeout > MaximumRequestTimeout)
        {
            throw new InvalidOperationException(
                "The default request timeout must be positive and no greater than the maximum request timeout."
            );
        }

        if (MaximumRequestTimeout <= TimeSpan.Zero)
        {
            throw new InvalidOperationException("The maximum request timeout must be positive.");
        }

        if (ProtocolPreference.Count == 0 || ProtocolPreference.Any(string.IsNullOrWhiteSpace))
        {
            throw new InvalidOperationException(
                "At least one valid WebSocket subprotocol must be preferred."
            );
        }

        if (!Enum.IsDefined(OriginMode))
        {
            throw new InvalidOperationException("The WebSocket origin mode is invalid.");
        }

        if (OriginMode is WebSocketOriginMode.AllowList && AllowedOrigins.Count == 0)
        {
            throw new InvalidOperationException(
                "At least one allowed origin is required when the WebSocket origin mode is AllowList."
            );
        }

        foreach (var origin in AllowedOrigins)
        {
            if (!DefaultWebSocketOriginValidator.NormalizedOrigin.TryParse(origin, out _))
            {
                throw new InvalidOperationException(
                    $"The configured WebSocket origin '{origin}' is invalid."
                );
            }
        }
    }
}
