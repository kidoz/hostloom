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
        ActorHandlerAnalysis.Register(
            context,
            AnalyzeOperation,
            OperationKind.Invocation,
            OperationKind.DelegateCreation
        );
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

        if (ActorHandlerAnalysis.IsNested(operation))
            return;

        context.ReportDiagnostic(
            Diagnostic.Create(
                HostLoomDiagnosticDescriptors.ActorAsyncVoid,
                operation.Syntax.GetLocation()
            )
        );
    }
}
