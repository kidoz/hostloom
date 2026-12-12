using System.Collections.Immutable;
using HostLoom.Analyzers.Infrastructure;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace HostLoom.Analyzers.Usage;

/// <summary>Reports discarded tasks that can access the current actor after its turn.</summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class ActorDiscardedTaskAnalyzer : DiagnosticAnalyzer
{
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        ImmutableArray.Create(HostLoomDiagnosticDescriptors.ActorDiscardedTask);

    public override void Initialize(AnalysisContext context)
    {
        if (context is null)
            throw new ArgumentNullException(nameof(context));
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        ActorHandlerAnalysis.Register(context, AnalyzeInvocation, OperationKind.Invocation);
    }

    private static void AnalyzeInvocation(OperationAnalysisContext context)
    {
        var call = (IInvocationOperation)context.Operation;
        if (
            call.Parent is not IExpressionStatementOperation
            && call.Parent is not ISimpleAssignmentOperation { Target: IDiscardOperation }
        )
            return;

        if (!AnalyzerSymbolHelpers.IsTask(call.Type) || ActorHandlerAnalysis.IsNested(call))
            return;

        var work = call;
        if (
            call.TargetMethod.Name == "AsTask"
            && call.Instance is IInvocationOperation wrapped
            && AnalyzerSymbolHelpers.IsTask(wrapped.Type)
        )
            work = wrapped;

        if (!UsesActor(work, context.CancellationToken))
            return;

        context.ReportDiagnostic(
            Diagnostic.Create(
                HostLoomDiagnosticDescriptors.ActorDiscardedTask,
                call.Syntax.GetLocation(),
                work.TargetMethod.Name
            )
        );
    }

    private static bool UsesActor(IInvocationOperation call, CancellationToken token)
    {
        if (IsActor(call.Instance))
            return true;

        if (call.TargetMethod.MethodKind == MethodKind.LocalFunction)
            return CapturesActor(call.TargetMethod, call.SemanticModel, token);

        // Only the callback executes later. Reading an actor field to obtain a
        // service or a snapshot while evaluating arguments does not capture this.
        if (
            call.TargetMethod.Name != "Run"
            || !AnalyzerSymbolHelpers.IsTask(call.TargetMethod.ContainingType)
        )
            return false;

        foreach (var argument in call.Arguments)
        {
            if (argument.Value is not IDelegateCreationOperation creation)
                continue;
            return creation.Target switch
            {
                IAnonymousFunctionOperation lambda => ReferencesActor(lambda.Body),
                IMethodReferenceOperation reference => IsActor(reference.Instance)
                    || CapturesActor(reference.Method, call.SemanticModel, token),
                _ => false,
            };
        }
        return false;
    }

    private static bool CapturesActor(
        IMethodSymbol method,
        SemanticModel? model,
        CancellationToken token
    ) =>
        method.MethodKind == MethodKind.LocalFunction
        && !method.IsStatic
        && method.DeclaringSyntaxReferences.FirstOrDefault()?.GetSyntax(token) is { } declaration
        && model?.GetOperation(declaration, token) is ILocalFunctionOperation local
        && local.Body is { } body
        && ReferencesActor(body);

    private static bool ReferencesActor(IBlockOperation body)
    {
        foreach (var reference in body.Descendants().Where(IsActor))
        {
            // nameof(_field) binds to the actor but reads no state at run time.
            var parent = reference.Parent;
            while (parent is not null && parent != body && parent is not INameOfOperation)
                parent = parent.Parent;
            if (parent == body)
                return true;
        }
        return false;
    }

    private static bool IsActor(IOperation? operation) =>
        operation
            is IInstanceReferenceOperation
            {
                ReferenceKind: InstanceReferenceKind.ContainingTypeInstance
            };
}
