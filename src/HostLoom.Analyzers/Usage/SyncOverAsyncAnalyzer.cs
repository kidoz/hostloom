using System.Collections.Immutable;
using HostLoom.Analyzers.Infrastructure;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace HostLoom.Analyzers.Usage;

/// <summary>Reports synchronous waits on HostLoom operations and blocking calls in local actor turns.</summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class SyncOverAsyncAnalyzer : DiagnosticAnalyzer
{
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        ImmutableArray.Create(
            HostLoomDiagnosticDescriptors.SyncOverAsync,
            HostLoomDiagnosticDescriptors.ActorBlockingCall
        );

    public override void Initialize(AnalysisContext context)
    {
        if (context is null)
            throw new ArgumentNullException(nameof(context));
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterCompilationStartAction(start =>
        {
            var actor = ActorHandlerAnalysis.GetContract(start.Compilation);
            start.RegisterOperationAction(
                operation => Analyze(operation, actor),
                OperationKind.Invocation,
                OperationKind.PropertyReference
            );
        });
    }

    private static void Analyze(OperationAnalysisContext context, INamedTypeSymbol? actor)
    {
        IOperation receiver;
        string member;
        switch (context.Operation)
        {
            case IInvocationOperation { TargetMethod.Name: "Sleep" } sleep:
                if (
                    actor is not null
                    && sleep.TargetMethod.ContainingType.ToDisplayString()
                        == "System.Threading.Thread"
                    && !TaskCompletionAnalysis.IsZeroTimeout(sleep)
                    && InHandler(context, actor)
                )
                    ReportActor(context, "Thread.Sleep");
                return;
            case IInvocationOperation { TargetMethod.Name: "Wait", Instance: { } task } wait
                when AnalyzerSymbolHelpers.IsTask(wait.TargetMethod.ContainingType):
                if (TaskCompletionAnalysis.IsZeroTimeout(wait))
                    return;
                receiver = task;
                member = ".Wait()";
                break;
            case IPropertyReferenceOperation { Property.Name: "Result", Instance: { } task } result
                when AnalyzerSymbolHelpers.IsTask(result.Property.ContainingType):
                if (result.Parent is INameOfOperation)
                    return;
                receiver = task;
                member = ".Result";
                break;
            case IInvocationOperation { TargetMethod.Name: "GetResult", Instance: { } awaiter } get
                when IsTaskAwaiter(get.TargetMethod.ContainingType):
                receiver = awaiter;
                member = ".GetAwaiter().GetResult()";
                break;
            default:
                return;
        }

        // Resolve once. An actor waiting on a HostLoom operation gets only HLM0002.
        var origin = ResolveOrigin(receiver, context.CancellationToken);
        var name = origin switch
        {
            IInvocationOperation call
                when AnalyzerSymbolHelpers.IsHostLoomAsyncOperation(call.TargetMethod) =>
                call.TargetMethod.Name,
            IPropertyReferenceOperation property
                when AnalyzerSymbolHelpers.IsActorCompletion(property.Property) => property
                .Property
                .Name,
            _ => null,
        };
        if (name is null && (actor is null || !InHandler(context, actor)))
            return;
        if (
            TaskCompletionAnalysis.IsCompleted(origin) || TaskCompletionAnalysis.IsGuarded(receiver)
        )
            return;

        if (name is null)
            ReportActor(context, member);
        else
            context.ReportDiagnostic(
                Diagnostic.Create(
                    HostLoomDiagnosticDescriptors.SyncOverAsync,
                    context.Operation.Syntax.GetLocation(),
                    name,
                    member
                )
            );
    }

    private static bool InHandler(OperationAnalysisContext context, INamedTypeSymbol actor) =>
        context.ContainingSymbol is IMethodSymbol method
        && ActorHandlerAnalysis.IsHandler(method, actor)
        && !ActorHandlerAnalysis.IsNested(context.Operation);

    private static bool IsTaskAwaiter(INamedTypeSymbol type) =>
        type.Name
            is "TaskAwaiter"
                or "ValueTaskAwaiter"
                or "ConfiguredTaskAwaiter"
                or "ConfiguredValueTaskAwaiter"
        && type.ContainingNamespace.ToDisplayString() == "System.Runtime.CompilerServices";

    private static IOperation ResolveOrigin(IOperation value, CancellationToken token)
    {
        for (var depth = 0; depth < 16; depth++)
        {
            switch (value)
            {
                case ILocalReferenceOperation local
                    when Initializer(local, token) is { } initializer:
                    value = initializer;
                    break;
                case IInvocationOperation { Instance: { } instance } call
                    when call.TargetMethod.Name is "AsTask" or "ConfigureAwait" or "GetAwaiter"
                        || AnalyzerSymbolHelpers.IsTaskWaitAsync(call.TargetMethod):
                    value = instance;
                    break;
                default:
                    return value;
            }
        }
        return value;
    }

    private static IOperation? Initializer(
        ILocalReferenceOperation reference,
        CancellationToken token
    )
    {
        var local = reference.Local;
        if (
            reference.SemanticModel is not { } model
            || local.DeclaringSyntaxReferences.FirstOrDefault()?.GetSyntax(token)
                is not VariableDeclaratorSyntax { Initializer: { } initializer } declaration
        )
            return null;

        var scope = declaration
            .Ancestors()
            .FirstOrDefault(node =>
                node
                    is BaseMethodDeclarationSyntax
                        or AccessorDeclarationSyntax
                        or AnonymousFunctionExpressionSyntax
                        or LocalFunctionStatementSyntax
                        or CompilationUnitSyntax
            );
        // Reassignment or passing by reference invalidates a local's original source.
        // Top-level statements share a scope, excluding types and namespaces in the file.
        bool IsLocal(ExpressionSyntax expression) =>
            SymbolEqualityComparer.Default.Equals(
                model.GetSymbolInfo(expression, token).Symbol,
                local
            );

        if (
            scope is null
            || scope
                .DescendantNodes(node =>
                    node is not BaseTypeDeclarationSyntax and not BaseNamespaceDeclarationSyntax
                )
                .Any(node =>
                    node is AssignmentExpressionSyntax assignment
                        && assignment
                            .Left.DescendantNodesAndSelf()
                            .OfType<IdentifierNameSyntax>()
                            .Any(IsLocal)
                    || node is ArgumentSyntax argument
                        && !argument.RefKindKeyword.IsKind(SyntaxKind.None)
                        && IsLocal(argument.Expression)
                )
        )
            return null;
        return model.GetOperation(initializer.Value, token);
    }

    private static void ReportActor(OperationAnalysisContext context, string member) =>
        context.ReportDiagnostic(
            Diagnostic.Create(
                HostLoomDiagnosticDescriptors.ActorBlockingCall,
                context.Operation.Syntax.GetLocation(),
                member
            )
        );
}
