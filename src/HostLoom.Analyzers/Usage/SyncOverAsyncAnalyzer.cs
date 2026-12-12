using System.Collections.Immutable;
using HostLoom.Analyzers.Infrastructure;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace HostLoom.Analyzers.Usage;

/// <summary>
/// Reports synchronous blocking over HostLoom Task and ValueTask operations,
/// including actor completion and the cache and lock contracts.
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class SyncOverAsyncAnalyzer : DiagnosticAnalyzer
{
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        ImmutableArray.Create(HostLoomDiagnosticDescriptors.SyncOverAsync);

    public override void Initialize(AnalysisContext context)
    {
        if (context is null)
        {
            throw new ArgumentNullException(nameof(context));
        }

        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterSyntaxNodeAction(
            AnalyzeMemberAccess,
            SyntaxKind.SimpleMemberAccessExpression
        );
        context.RegisterSyntaxNodeAction(AnalyzeInvocation, SyntaxKind.InvocationExpression);
    }

    private static void AnalyzeMemberAccess(SyntaxNodeAnalysisContext context)
    {
        var memberAccess = (MemberAccessExpressionSyntax)context.Node;
        if (
            string.Equals(
                memberAccess.Name.Identifier.ValueText,
                "Result",
                StringComparison.Ordinal
            ) && TryGetHostLoomOperationName(context, memberAccess.Expression) is { } operationName
        )
        {
            Report(context, memberAccess, operationName, ".Result");
        }
    }

    private static void AnalyzeInvocation(SyntaxNodeAnalysisContext context)
    {
        var invocation = (InvocationExpressionSyntax)context.Node;
        if (invocation.Expression is not MemberAccessExpressionSyntax memberAccess)
        {
            return;
        }

        string memberName = memberAccess.Name.Identifier.ValueText;
        if (
            string.Equals(memberName, "Wait", StringComparison.Ordinal)
            && TryGetHostLoomOperationName(context, memberAccess.Expression) is { } waitTarget
        )
        {
            Report(context, invocation, waitTarget, ".Wait()");
            return;
        }

        if (
            string.Equals(memberName, "GetResult", StringComparison.Ordinal)
            && TryGetHostLoomOperationName(context, memberAccess.Expression) is { } awaiterTarget
        )
        {
            Report(context, invocation, awaiterTarget, ".GetAwaiter().GetResult()");
        }
    }

    private static string? TryGetHostLoomOperationName(
        SyntaxNodeAnalysisContext context,
        ExpressionSyntax expression,
        int depth = 0
    )
    {
        if (depth > 16)
            return null;
        if (expression is ParenthesizedExpressionSyntax parenthesized)
        {
            return TryGetHostLoomOperationName(context, parenthesized.Expression, depth + 1);
        }

        if (
            expression is IdentifierNameSyntax
            && context.SemanticModel.GetSymbolInfo(expression).Symbol is ILocalSymbol local
            && local
                .DeclaringSyntaxReferences.FirstOrDefault()
                ?.GetSyntax(context.CancellationToken)
                is VariableDeclaratorSyntax { Initializer: { } initializer } declaration
        )
        {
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
            // Reassigned and by-reference locals have no single provable origin.
            // Top-level statements share a scope, excluding types and namespaces in the file.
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
                                .Any(id =>
                                    SymbolEqualityComparer.Default.Equals(
                                        context.SemanticModel.GetSymbolInfo(id).Symbol,
                                        local
                                    )
                                )
                        || node is ArgumentSyntax argument
                            && !argument.RefKindKeyword.IsKind(SyntaxKind.None)
                            && SymbolEqualityComparer.Default.Equals(
                                context.SemanticModel.GetSymbolInfo(argument.Expression).Symbol,
                                local
                            )
                    )
            )
                return null;
            return TryGetHostLoomOperationName(context, initializer.Value, depth + 1);
        }

        if (
            expression is MemberAccessExpressionSyntax { Name.Identifier.ValueText: "Completion" }
            && context.SemanticModel.GetSymbolInfo(expression, context.CancellationToken).Symbol
                is IPropertySymbol property
            && AnalyzerSymbolHelpers.IsActorCompletion(property)
        )
            return property.Name;

        if (
            expression is not InvocationExpressionSyntax invocation
            || context.SemanticModel.GetSymbolInfo(invocation, context.CancellationToken).Symbol
                is not IMethodSymbol method
        )
        {
            return null;
        }

        if (AnalyzerSymbolHelpers.IsHostLoomAsyncOperation(method))
        {
            return method.Name;
        }

        if (
            invocation.Expression is MemberAccessExpressionSyntax memberAccess
            && (
                method.Name is "AsTask" or "ConfigureAwait" or "GetAwaiter"
                || AnalyzerSymbolHelpers.IsTaskWaitAsync(method)
            )
        )
        {
            return TryGetHostLoomOperationName(context, memberAccess.Expression, depth + 1);
        }

        return null;
    }

    private static void Report(
        SyntaxNodeAnalysisContext context,
        SyntaxNode node,
        string operationName,
        string blockingMember
    ) =>
        context.ReportDiagnostic(
            Diagnostic.Create(
                HostLoomDiagnosticDescriptors.SyncOverAsync,
                node.GetLocation(),
                operationName,
                blockingMember
            )
        );
}
