using Microsoft.CodeAnalysis;

namespace HostLoom.Analyzers.Infrastructure;

/// <summary>Diagnostic identifiers reported by HostLoom analyzers.</summary>
public static class HostLoomDiagnosticDescriptors
{
    public const string MissingCancellationTokenDiagnosticId = "HLM0001";

    public const string SyncOverAsyncDiagnosticId = "HLM0002";

    public const string SingletonHandlerRegistrationDiagnosticId = "HLM0003";

    public const string UnassignedDestinationMemberDiagnosticId = "HLM0004";

    public const string MappingNotVerifiableDiagnosticId = "HLM0005";

    public const string SingletonMapperInjectionDiagnosticId = "HLM0006";

    public const string SensitiveCacheKeyDiagnosticId = "HLM0007";

    public const string FactoryIgnoresCancellationTokenDiagnosticId = "HLM0008";

    public const string GenericMapNotCheckedDiagnosticId = "HLM0017";

    public const string MutableActorMessageDiagnosticId = "HLM0018";

    public const string ActorAsyncVoidDiagnosticId = "HLM0019";

    public const string ActorDiscardedTaskDiagnosticId = "HLM0020";

    public const string ActorBlockingCallDiagnosticId = "HLM0021";

    internal static readonly DiagnosticDescriptor MissingCancellationToken = new(
        MissingCancellationTokenDiagnosticId,
        "Pass an available cancellation token to HostLoom async calls",
        "Async HostLoom call '{0}' does not pass the cancellation token available as '{1}'",
        "Usage",
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "HostLoom operations should observe the cancellation token already available in the enclosing method or pipeline context.",
        helpLinkUri: "https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Analyzers#hlm0001"
    );

    internal static readonly DiagnosticDescriptor SyncOverAsync = new(
        SyncOverAsyncDiagnosticId,
        "Avoid blocking on HostLoom async operations",
        "Blocking on async HostLoom call '{0}' with '{1}' can deadlock; await it instead",
        "Usage",
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Blocking on HostLoom Task or ValueTask results can exhaust the thread pool and deadlock applications.",
        helpLinkUri: "https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Analyzers#hlm0002"
    );

    internal static readonly DiagnosticDescriptor SingletonHandlerRegistration = new(
        SingletonHandlerRegistrationDiagnosticId,
        "Register HostLoom handlers and behaviors as scoped",
        "HostLoom handler or behavior '{0}' is registered as a singleton; use a scoped registration",
        "Usage",
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "HostLoom creates one dependency-injection scope per delivery and registers request handlers, stream handlers, event handlers, and behaviors as scoped services. Singleton registrations can share mutable state between deliveries or capture scoped dependencies.",
        helpLinkUri: "https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Analyzers#hlm0003"
    );

    internal static readonly DiagnosticDescriptor UnassignedDestinationMember = new(
        UnassignedDestinationMemberDiagnosticId,
        "Assign every settable member of a mapped destination",
        "Map to '{0}' never assigns {1}; assign each one or name it in UnmappedMembers",
        "Usage",
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "An explicit map makes a forgotten destination member a silent data loss rather than a compile error, because nothing requires the member to be written. This reports members a map never assigns, so omission has to be deliberate and named.",
        helpLinkUri: "https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Analyzers#hlm0004"
    );

    internal static readonly DiagnosticDescriptor MappingNotVerifiable = new(
        MappingNotVerifiableDiagnosticId,
        "Keep a map body in a shape completeness can be verified in",
        "Completeness of the map to '{0}' cannot be verified: {1}",
        "Usage",
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Completeness analysis recognises a destination returned directly, and one local constructed and then assigned before being returned. A body outside both shapes is reported rather than skipped, so that 'not checked' is never mistaken for 'checked and complete'.",
        helpLinkUri: "https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Analyzers#hlm0005"
    );

    internal static readonly DiagnosticDescriptor SingletonMapperInjection = new(
        SingletonMapperInjectionDiagnosticId,
        "Do not capture the scoped mapping dispatcher in a singleton",
        "'{0}' is registered as a singleton but takes the scoped IMapper dispatcher; inject a closed IMapper<TSource, TDestination> whose graph is singleton-safe instead",
        "Usage",
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "The non-generic IMapper dispatcher is registered scoped. Capturing it in a singleton throws at host build where scope validation is enabled and succeeds where it is not, so the failure appears in Development and hides in Production. Inject a closed IMapper<TSource, TDestination> instead, provided that map's own graph is singleton-safe: a transient map captured by a singleton is promoted to one, so a scoped dependency inside it reproduces the same asymmetry.",
        helpLinkUri: "https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Analyzers#hlm0006"
    );

    internal static readonly DiagnosticDescriptor SensitiveCacheKey = new(
        SensitiveCacheKeyDiagnosticId,
        "Hash a secret before it becomes part of a cache or lock key",
        "Key passed to '{0}' includes '{1}'; wrap it in {2}.FromSensitive so the secret never reaches the store, a log, or a span",
        "Usage",
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "A cache or lock key is written to the backend, appears in logs, and is tagged on spans. A key built from a token, secret, password, or API key therefore copies the credential into all three. FromSensitive hashes the value so the key stays unique without carrying it; use the keyed overload for a low-entropy secret such as a password or PIN so the hash cannot be brute-forced offline.",
        helpLinkUri: "https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Analyzers#hlm0007"
    );

    internal static readonly DiagnosticDescriptor FactoryIgnoresCancellationToken = new(
        FactoryIgnoresCancellationTokenDiagnosticId,
        "Forward the cancellation token a get-or-create factory receives",
        "The factory passed to '{0}' never uses its cancellation token '{1}'; forward it to the work it starts, or name the parameter '_' to opt out",
        "Usage",
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "GetOrCreateAsync hands the caller's cancellation token to the factory so the work it starts stops with the request. A factory that declares the token and never forwards it keeps running after the caller has gone, and holds the per-key guard while it does.",
        helpLinkUri: "https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Analyzers#hlm0008"
    );

    internal static readonly DiagnosticDescriptor GenericMapNotChecked = new(
        GenericMapNotCheckedDiagnosticId,
        "Completeness of a generic map is not checked",
        "The destination of '{0}' is the type parameter '{1}', so its members cannot be enumerated and HLM0004 does not apply; test each closed pair of this map for completeness",
        "Usage",
        DiagnosticSeverity.Info,
        isEnabledByDefault: true,
        description: "HLM0004 enumerates the settable members of a concrete destination type. A map whose destination is a type parameter has no members to enumerate until it is closed, so a forgotten assignment in it is not reported. This diagnostic makes that silence visible at the map, so the closed pairs can be covered by tests instead.",
        helpLinkUri: "https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Analyzers#hlm0017"
    );

    internal static readonly DiagnosticDescriptor MutableActorMessage = new(
        MutableActorMessageDiagnosticId,
        "Send immutable data to local actors",
        "Actor message passed to '{0}' exposes mutable data in {1}. Send an immutable snapshot instead.",
        "Usage",
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Local actor sends share object references with the caller. Changes after admission can affect what the actor observes.",
        helpLinkUri: "https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Analyzers#hlm0018"
    );

    internal static readonly DiagnosticDescriptor ActorAsyncVoid = new(
        ActorAsyncVoidDiagnosticId,
        "Keep asynchronous work inside the actor turn",
        "An async void operation can outlive the actor turn. Return a Task or ValueTask and await it in ReceiveAsync.",
        "Usage",
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "A local actor can start the next message as soon as ReceiveAsync completes. An async void operation can resume later and change the same state.",
        helpLinkUri: "https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Analyzers#hlm0019"
    );

    internal static readonly DiagnosticDescriptor ActorDiscardedTask = new(
        ActorDiscardedTaskDiagnosticId,
        "Keep tasks that access the actor inside its turn",
        "Discarded work from '{0}' can access the actor after the turn ends. Await it or include it in the result of ReceiveAsync.",
        "Usage",
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Discarding a task lets ReceiveAsync finish before the work completes. A later turn can observe stale state or race the unfinished work.",
        helpLinkUri: "https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Analyzers#hlm0020"
    );

    internal static readonly DiagnosticDescriptor ActorBlockingCall = new(
        ActorBlockingCallDiagnosticId,
        "Avoid blocking the actor handler thread",
        "'{0}' can block the actor handler thread. Use an asynchronous wait in ReceiveAsync.",
        "Usage",
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "A synchronous wait ties up a worker thread while the actor waits. Await the operation or use Task.Delay for a delay.",
        helpLinkUri: "https://github.com/kidoz/hostloom/tree/main/src/HostLoom.Analyzers#hlm0021"
    );
}
