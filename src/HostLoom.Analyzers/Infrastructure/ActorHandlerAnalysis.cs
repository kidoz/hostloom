using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace HostLoom.Analyzers.Infrastructure;

internal static class ActorHandlerAnalysis
{
    public static void Register(
        AnalysisContext context,
        Action<OperationAnalysisContext> analyze,
        params OperationKind[] kinds
    )
    {
        context.RegisterCompilationStartAction(start =>
        {
            var actor = GetContract(start.Compilation);
            if (actor is null)
                return;

            start.RegisterOperationBlockStartAction(block =>
            {
                if (block.OwningSymbol is IMethodSymbol method && IsHandler(method, actor))
                    block.RegisterOperationAction(analyze, kinds);
            });
        });
    }

    public static INamedTypeSymbol? GetContract(Compilation compilation)
    {
        var actor = compilation.GetTypeByMetadataName("HostLoom.Actors.IActor`2");
        return AnalyzerSymbolHelpers.IsHostLoomSymbol(actor) ? actor : null;
    }

    public static bool IsHandler(IMethodSymbol method, INamedTypeSymbol actor)
    {
        if (
            method.IsStatic
            || method.Parameters.Length != 2
            || (
                method.Name != "ReceiveAsync"
                && method.MethodKind != MethodKind.ExplicitInterfaceImplementation
            )
        )
            return false;

        foreach (var contract in method.ContainingType.AllInterfaces)
        {
            if (!SymbolEqualityComparer.Default.Equals(contract.OriginalDefinition, actor))
                continue;
            foreach (var member in contract.GetMembers("ReceiveAsync"))
            {
                var implementation = method.ContainingType.FindImplementationForInterfaceMember(
                    member
                );
                // The interface can map to a base method whose override runs the turn.
                for (
                    var candidate = method;
                    candidate is not null;
                    candidate = candidate.OverriddenMethod
                )
                    if (SymbolEqualityComparer.Default.Equals(candidate, implementation))
                        return true;
            }
        }
        return false;
    }

    // Nested functions have their own execution boundaries, even in a handler block.
    public static bool IsNested(IOperation operation)
    {
        for (var parent = operation.Parent; parent is not null; parent = parent.Parent)
            if (parent is IAnonymousFunctionOperation or ILocalFunctionOperation)
                return true;
        return false;
    }
}
