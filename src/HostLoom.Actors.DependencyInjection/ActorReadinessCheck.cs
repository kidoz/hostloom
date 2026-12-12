using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace HostLoom.Actors.DependencyInjection;

internal enum HostedActorState
{
    NotStarted,
    Starting,
    Ready,
    Restarting,
    Stopping,
    Stopped,
    Faulted,
}

internal sealed class ActorReadinessCheck(IEnumerable<IActorRegistration> registrations)
    : IHealthCheck
{
    private static readonly int StateCount = Enum.GetValues<HostedActorState>().Length;

    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var counts = new int[StateCount];
        var registered = 0;
        var full = 0;
        foreach (var registration in registrations)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var sample = registration.Readiness;
            counts[(int)sample.State]++;
            registered++;
            if (sample.Full)
                full++;
        }

        // Keep the response bounded and independent of actor types, messages and failures.
        var data = new Dictionary<string, object>(StringComparer.Ordinal)
        {
            ["registered"] = registered,
            ["notStarted"] = counts[(int)HostedActorState.NotStarted],
            ["starting"] = counts[(int)HostedActorState.Starting],
            ["ready"] = counts[(int)HostedActorState.Ready],
            ["restarting"] = counts[(int)HostedActorState.Restarting],
            ["stopping"] = counts[(int)HostedActorState.Stopping],
            ["stopped"] = counts[(int)HostedActorState.Stopped],
            ["faulted"] = counts[(int)HostedActorState.Faulted],
            ["full"] = full,
        };
        return Task.FromResult(
            registered > 0 && counts[(int)HostedActorState.Ready] == registered
                ? HealthCheckResult.Healthy("All hosted actors are ready.", data)
                : HealthCheckResult.Unhealthy(
                    registered == 0
                        ? "No hosted actors are registered."
                        : "One or more hosted actors are unavailable.",
                    data: data
                )
        );
    }
}
