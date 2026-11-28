using System.Security.Claims;

namespace HostLoom.AspNetCore.WebSockets;

/// <summary>Checks whether a session may continue using its handshake principal and existing subscriptions.</summary>
public interface IWebSocketSessionRevalidator
{
    /// <summary>Return false after revocation or a permissions change that requires a fresh handshake.</summary>
    ValueTask<bool> RevalidateAsync(ClaimsPrincipal principal, CancellationToken cancellationToken);
}
