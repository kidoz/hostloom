using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Operations;

namespace HostLoom.Analyzers.Infrastructure;

internal static class AnalyzerSymbolHelpers
{
    private const string DependencyInjectionAssembly = "Microsoft.Extensions.DependencyInjection";
    private const string HostingAssembly = "Microsoft.Extensions.Hosting";

    /// <summary>Recognises the container calls that register an implementation as a singleton.</summary>
    public static bool IsSingletonRegistration(IMethodSymbol method)
    {
        if (!IsDependencyInjectionCall(method))
        {
            return false;
        }

        return string.Equals(method.Name, "AddSingleton", StringComparison.Ordinal)
            || string.Equals(method.Name, "TryAddSingleton", StringComparison.Ordinal)
            || string.Equals(method.Name, "AddKeyedSingleton", StringComparison.Ordinal)
            || string.Equals(method.Name, "TryAddKeyedSingleton", StringComparison.Ordinal)
            || string.Equals(method.Name, "Singleton", StringComparison.Ordinal);
    }

    /// <summary>
    /// Recognises hosted service registration, which is a singleton registration by another name —
    /// the host resolves an <c>IHostedService</c> once and holds it for the process. The extension
    /// ships in the hosting assembly rather than the dependency-injection one.
    /// </summary>
    public static bool IsHostedServiceRegistration(IMethodSymbol method) =>
        method.ContainingAssembly?.Name is string assemblyName
        && assemblyName.StartsWith(HostingAssembly, StringComparison.Ordinal)
        && string.Equals(method.Name, "AddHostedService", StringComparison.Ordinal);

    /// <summary>The implementation types a registration call names, by type argument or by value.</summary>
    public static IEnumerable<ITypeSymbol> RegistrationTypes(IInvocationOperation invocation)
    {
        foreach (ITypeSymbol type in invocation.TargetMethod.TypeArguments)
        {
            yield return type;
        }

        foreach (IArgumentOperation argument in invocation.Arguments)
        {
            IOperation value = argument.Value;
            while (value is IConversionOperation conversion)
            {
                value = conversion.Operand;
            }

            if (value is ITypeOfOperation typeOf)
            {
                yield return typeOf.TypeOperand;
            }
            else if (value is IObjectCreationOperation creation && creation.Type is not null)
            {
                yield return creation.Type;
            }
        }
    }

    private static bool IsDependencyInjectionCall(IMethodSymbol method)
    {
        string? assemblyName = method.ContainingAssembly?.Name;
        return assemblyName is not null
            && assemblyName.StartsWith(DependencyInjectionAssembly, StringComparison.Ordinal);
    }

    private const string AssemblyMetadataAttribute = "System.Reflection.AssemblyMetadataAttribute";
    private const string FrameworkAssemblyMarker = "HostLoom.FrameworkAssembly";
    private const string HostLoomNamespace = "HostLoom";
    private const string PipelineNamespace = "HostLoom.Pipelines";
    private const string CachingNamespace = "HostLoom.Caching";
    private const string LockingNamespace = "HostLoom.Locking";

    public static bool IsHostLoomSymbol(ISymbol? symbol)
    {
        IAssemblySymbol? assembly = symbol?.ContainingAssembly;
        if (assembly is null)
        {
            return false;
        }

        foreach (AttributeData attribute in assembly.GetAttributes())
        {
            if (
                string.Equals(
                    attribute.AttributeClass?.ToDisplayString(),
                    AssemblyMetadataAttribute,
                    StringComparison.Ordinal
                )
                && attribute.ConstructorArguments.Length == 2
                && attribute.ConstructorArguments[0].Value is string key
                && attribute.ConstructorArguments[1].Value is string value
                && string.Equals(key, FrameworkAssemblyMarker, StringComparison.Ordinal)
                && string.Equals(value, "true", StringComparison.OrdinalIgnoreCase)
            )
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// The consumer contracts of the caching and locking kernels, recognised by metadata name so
    /// the analyzer never references those packages and works against any assembly that declares
    /// them, including a test stub.
    /// </summary>
    public static bool IsCacheOrLockContract(ITypeSymbol? type) =>
        IsNamedType(type, CachingNamespace, "ICache")
        || IsNamedType(type, LockingNamespace, "IDistributedLock")
        || IsNamedType(type, LockingNamespace, "ILockHandle");

    /// <summary>Whether <paramref name="method"/> is declared on one of the cache or lock contracts.</summary>
    public static bool IsCacheOrLockContractMember(IMethodSymbol? method) =>
        method is not null && IsCacheOrLockContract(method.ContainingType);

    /// <summary>
    /// An asynchronous HostLoom operation: an <c>…Async</c> method returning a task-like type,
    /// declared in a framework assembly or on a cache or lock contract.
    /// </summary>
    public static bool IsHostLoomAsyncOperation(IMethodSymbol? method) =>
        method is not null
        && (IsHostLoomSymbol(method) || IsCacheOrLockContractMember(method))
        && method.Name.EndsWith("Async", StringComparison.Ordinal)
        && IsAwaitable(method.ReturnType);

    // Completion is a task property on the experimental owner handle. Require
    // the framework marker so a consumer's lookalike cannot opt in by name.
    public static bool IsActorCompletion(IPropertySymbol property) =>
        property.Name == "Completion"
        && IsNamedType(property.ContainingType, "HostLoom.Actors", "ActorHandle`2")
        && IsHostLoomSymbol(property);

    public static bool IsTaskWaitAsync(IMethodSymbol method) =>
        method.Name == "WaitAsync"
        && (
            IsNamedType(method.ContainingType, "System.Threading.Tasks", "Task")
            || IsNamedType(method.ContainingType, "System.Threading.Tasks", "Task`1")
        );

    /// <summary>Whether <paramref name="method"/> is <c>ICache.GetOrCreateAsync</c>, in any overload.</summary>
    public static bool IsGetOrCreate(IMethodSymbol? method) =>
        method is not null
        && string.Equals(method.Name, "GetOrCreateAsync", StringComparison.Ordinal)
        && IsNamedType(method.ContainingType, CachingNamespace, "ICache");

    /// <summary><c>CacheKey.FromSensitive</c> or <c>LockKey.FromSensitive</c>, the sanctioned way to key on a secret.</summary>
    public static bool IsSensitiveKeyHelper(IMethodSymbol? method) =>
        method is not null
        && string.Equals(method.Name, "FromSensitive", StringComparison.Ordinal)
        && (
            IsNamedType(method.ContainingType, CachingNamespace, "CacheKey")
            || IsNamedType(method.ContainingType, LockingNamespace, "LockKey")
        );

    /// <summary>The helper a consumer of <paramref name="contract"/> should wrap a secret in.</summary>
    public static string SensitiveKeyHelperName(ITypeSymbol? contract) =>
        IsNamedType(contract, CachingNamespace, "ICache") ? "CacheKey" : "LockKey";

    public static bool IsCancellationToken(ITypeSymbol? type) =>
        IsNamedType(type, "System.Threading", "CancellationToken");

    public static bool IsPipeContext(ITypeSymbol? type)
    {
        if (IsNamedType(type, PipelineNamespace, "IPipeContext"))
        {
            return true;
        }

        if (type is not INamedTypeSymbol namedType)
        {
            return false;
        }

        foreach (INamedTypeSymbol @interface in namedType.AllInterfaces)
        {
            if (IsNamedType(@interface, PipelineNamespace, "IPipeContext"))
            {
                return true;
            }
        }

        return false;
    }

    public static bool IsAwaitable(ITypeSymbol? type)
    {
        if (type is not INamedTypeSymbol namedType)
        {
            return false;
        }

        string metadataName = namedType.OriginalDefinition.MetadataName;
        string? ns = namedType.ContainingNamespace?.ToDisplayString();
        if (
            string.Equals(ns, "System.Collections.Generic", StringComparison.Ordinal)
            && string.Equals(metadataName, "IAsyncEnumerable`1", StringComparison.Ordinal)
        )
        {
            return true;
        }

        return string.Equals(ns, "System.Threading.Tasks", StringComparison.Ordinal)
            && (
                string.Equals(metadataName, "Task", StringComparison.Ordinal)
                || string.Equals(metadataName, "Task`1", StringComparison.Ordinal)
                || string.Equals(metadataName, "ValueTask", StringComparison.Ordinal)
                || string.Equals(metadataName, "ValueTask`1", StringComparison.Ordinal)
            );
    }

    public static bool IsHostLoomHandlerOrBehavior(ITypeSymbol? type)
    {
        if (type is not INamedTypeSymbol namedType)
        {
            return false;
        }

        if (IsHandlerContract(namedType))
        {
            return true;
        }

        foreach (INamedTypeSymbol @interface in namedType.AllInterfaces)
        {
            if (IsHandlerContract(@interface))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsHandlerContract(INamedTypeSymbol type)
    {
        INamedTypeSymbol definition = type.OriginalDefinition;
        if (
            !string.Equals(
                definition.ContainingNamespace?.ToDisplayString(),
                HostLoomNamespace,
                StringComparison.Ordinal
            )
        )
        {
            return false;
        }

        return string.Equals(definition.MetadataName, "IRequestHandler`2", StringComparison.Ordinal)
            || string.Equals(
                definition.MetadataName,
                "IStreamRequestHandler`2",
                StringComparison.Ordinal
            )
            || string.Equals(definition.MetadataName, "IEventHandler`1", StringComparison.Ordinal)
            || string.Equals(
                definition.MetadataName,
                "IRequestBehavior`2",
                StringComparison.Ordinal
            );
    }

    private static bool IsNamedType(ITypeSymbol? type, string @namespace, string metadataName) =>
        type is INamedTypeSymbol namedType
        && string.Equals(
            namedType.OriginalDefinition.MetadataName,
            metadataName,
            StringComparison.Ordinal
        )
        && string.Equals(
            namedType.ContainingNamespace?.ToDisplayString(),
            @namespace,
            StringComparison.Ordinal
        );
}
