using System.Collections.Immutable;
using HostLoom.Analyzers.Infrastructure;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace HostLoom.Analyzers.Usage;

/// <summary>Reports async void calls and callbacks in local actor handlers.</summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class ActorAsyncVoidAnalyzer : DiagnosticAnalyzer
{
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        ImmutableArray.Create(HostLoomDiagnosticDescriptors.ActorAsyncVoid);

    public override void Initialize(AnalysisContext context)
    {
        if (context is null)
            throw new ArgumentNullException(nameof(context));
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterCompilationStartAction(start =>
        {
            var actor = start.Compilation.GetTypeByMetadataName("HostLoom.Actors.IActor`2");
            if (actor is null || !AnalyzerSymbolHelpers.IsHostLoomSymbol(actor))
                return;

            start.RegisterOperationBlockStartAction(block =>
            {
                if (block.OwningSymbol is IMethodSymbol method && IsHandler(method, actor))
                    block.RegisterOperationAction(
                        AnalyzeOperation,
                        OperationKind.Invocation,
                        OperationKind.DelegateCreation
                    );
            });
        });
    }

    private static bool IsHandler(IMethodSymbol method, INamedTypeSymbol actor)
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

    private static void AnalyzeOperation(OperationAnalysisContext context)
    {
        var operation = context.Operation;
        if (operation is IDelegateCreationOperation creation)
        {
            if (creation.Parent is IEventAssignmentOperation)
                return;
            operation = creation.Target;
        }

        var target = operation switch
        {
            IInvocationOperation invocation => invocation.TargetMethod,
            IAnonymousFunctionOperation lambda => lambda.Symbol,
            IMethodReferenceOperation reference => reference.Method,
            _ => null,
        };
        if (target is not { IsAsync: true, ReturnsVoid: true })
            return;

        // A nested function has its own execution boundary. Check its call or
        // conversion in the handler, not operations inside an unrelated body.
        for (var parent = operation.Parent; parent is not null; parent = parent.Parent)
            if (parent is IAnonymousFunctionOperation or ILocalFunctionOperation)
                return;

        context.ReportDiagnostic(
            Diagnostic.Create(
                HostLoomDiagnosticDescriptors.ActorAsyncVoid,
                operation.Syntax.GetLocation()
            )
        );
    }
}
