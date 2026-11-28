namespace HostLoom;

/// <summary>
/// Consumption is deferred, for example by a kill switch or an inbox processing lease.
/// Transports keep the delivery and stop reading until <see cref="ResumeAt"/>.
/// </summary>
/// <remarks>
/// A transport that supports deferral must retain the delivery for retry. Inbox completion can
/// be uncertain even after a handler has performed side effects.
/// </remarks>
public sealed class ReceiveSuspendedException : Exception
{
    public ReceiveSuspendedException(
        RequestAddress destination,
        string? subscription,
        DateTimeOffset resumeAt
    )
        : base(
            subscription is null
                ? $"Consumption of '{destination.Value}' is paused until {resumeAt:O}."
                : $"Consumption of '{destination.Value}' subscription '{subscription}' is paused until {resumeAt:O}."
        )
    {
        Destination = destination;
        Subscription = subscription;
        ResumeAt = resumeAt;
    }

    public RequestAddress Destination { get; }

    public string? Subscription { get; }

    public DateTimeOffset ResumeAt { get; }
}
