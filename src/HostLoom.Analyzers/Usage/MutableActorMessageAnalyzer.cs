using System.Collections.Immutable;
using HostLoom.Analyzers.Infrastructure;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace HostLoom.Analyzers.Usage;

/// <summary>Reports mutable data shared with a local actor at the point of sending.</summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class MutableActorMessageAnalyzer : DiagnosticAnalyzer
{
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        ImmutableArray.Create(HostLoomDiagnosticDescriptors.MutableActorMessage);

    public override void Initialize(AnalysisContext context)
    {
        if (context is null)
            throw new ArgumentNullException(nameof(context));
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterCompilationStartAction(start =>
        {
            var actorRef = start.Compilation.GetTypeByMetadataName("HostLoom.Actors.IActorRef`2");
            if (actorRef is not null && AnalyzerSymbolHelpers.IsHostLoomSymbol(actorRef))
                start.RegisterOperationAction(
                    operation => AnalyzeInvocation(operation, actorRef),
                    OperationKind.Invocation
                );
        });
    }

    private static void AnalyzeInvocation(
        OperationAnalysisContext context,
        INamedTypeSymbol actorRef
    )
    {
        var invocation = (IInvocationOperation)context.Operation;
        var method = invocation.TargetMethod;
        if (
            method.Name is not ("TryTell" or "AskAsync")
            || !SymbolEqualityComparer.Default.Equals(
                method.ContainingType.OriginalDefinition,
                actorRef
            )
        )
            return;

        var message = invocation.Arguments.FirstOrDefault(a => a.Parameter?.Ordinal == 0)?.Value;
        // A reference upcast preserves the command. A user conversion can create a snapshot.
        while (
            message
                is IConversionOperation
                {
                    IsImplicit: true,
                    Conversion.IsReference: true
                } conversion
        )
            message = conversion.Operand;

        if (
            message?.Type is not { } type
            || message.ConstantValue is { HasValue: true, Value: null }
        )
            return;

        var mutable = MutableData(type, context)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(name => name, StringComparer.Ordinal)
            .ToArray();
        if (mutable.Length == 0)
            return;

        context.ReportDiagnostic(
            Diagnostic.Create(
                HostLoomDiagnosticDescriptors.MutableActorMessage,
                message.Syntax.GetLocation(),
                method.Name,
                string.Join(", ", mutable.Select(name => $"'{name}'"))
            )
        );
    }

    private static IEnumerable<string> MutableData(
        ITypeSymbol type,
        OperationAnalysisContext context
    )
    {
        if (IsMutableCollection(type, context.Compilation))
        {
            yield return type.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat);
            yield break;
        }

        if (type is not INamedTypeSymbol { TypeKind: TypeKind.Class or TypeKind.Struct } named)
            yield break;

        // Structs are copied, but their collection references are still shared.
        for (
            var current = named;
            current is not null && current.SpecialType == SpecialType.None;
            current = current.BaseType
        )
        {
            foreach (var member in current.GetMembers())
            {
                if (member.IsStatic)
                    continue;

                if (member is IPropertySymbol property && type.IsReferenceType)
                {
                    if (
                        property.SetMethod is
                        { DeclaredAccessibility: Accessibility.Public, IsInitOnly: false }
                    )
                        yield return $"{current.Name}.{property.Name}";
                    continue;
                }

                if (member is not IFieldSymbol field)
                    continue;

                if (
                    field.DeclaredAccessibility == Accessibility.Public
                    && (
                        type.IsReferenceType && !field.IsReadOnly
                        || IsMutableCollection(field.Type, context.Compilation)
                    )
                )
                    yield return $"{current.Name}.{field.Name}";

                if (
                    field.AssociatedSymbol is IPropertySymbol stored
                    && IsMutableCollection(field.Type, context.Compilation)
                    && HasPublicAutoGetter(stored, context.CancellationToken)
                )
                    yield return $"{current.Name}.{stored.Name}";
            }
        }
    }

    // A custom getter can use the C# field keyword to return a defensive copy.
    private static bool HasPublicAutoGetter(IPropertySymbol property, CancellationToken token) =>
        property.GetMethod is { DeclaredAccessibility: Accessibility.Public } getter
        && (
            getter.IsImplicitlyDeclared
            || getter.DeclaringSyntaxReferences.Any(reference =>
                reference.GetSyntax(token)
                    is AccessorDeclarationSyntax { Body: null, ExpressionBody: null }
            )
        );

    private static bool IsMutableCollection(ITypeSymbol type, Compilation compilation)
    {
        if (type is IArrayTypeSymbol)
            return true;

        if (
            type
            is not INamedTypeSymbol
            {
                MetadataName: "List`1" or "Dictionary`2" or "HashSet`1"
            } named
        )
            return false;

        return SymbolEqualityComparer.Default.Equals(
            named.OriginalDefinition,
            compilation.GetTypeByMetadataName("System.Collections.Generic." + named.MetadataName)
        );
    }
}
