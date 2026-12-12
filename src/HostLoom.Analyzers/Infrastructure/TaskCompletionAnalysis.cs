using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Operations;

namespace HostLoom.Analyzers.Infrastructure;

internal static class TaskCompletionAnalysis
{
    public static bool IsZeroTimeout(IInvocationOperation call)
    {
        foreach (var argument in call.Arguments)
        {
            var value = argument.Value;
            if (argument.Parameter?.Type.SpecialType == SpecialType.System_Int32)
                return value.ConstantValue is { HasValue: true, Value: 0 };
            if (argument.Parameter?.Type.ToDisplayString() == "System.TimeSpan")
                return value switch
                {
                    IDefaultValueOperation => true,
                    IFieldReferenceOperation { Field.Name: "Zero" } field =>
                        field.Field.ContainingType.ToDisplayString() == "System.TimeSpan",
                    IObjectCreationOperation duration => duration.Arguments.All(IsZeroComponent),
                    IInvocationOperation factory
                        when factory.TargetMethod.ContainingType.ToDisplayString()
                            == "System.TimeSpan"
                            && factory.TargetMethod.Name.StartsWith(
                                "From",
                                StringComparison.Ordinal
                            ) => factory.Arguments.All(IsZeroComponent),
                    _ => false,
                };
        }
        return false;
    }

    private static bool IsZeroComponent(IArgumentOperation argument) =>
        argument.Value.ConstantValue is { HasValue: true, Value: 0 or 0L or 0d };

    public static bool IsCompleted(IOperation origin) =>
        origin switch
        {
            IPropertyReferenceOperation { Property.Name: "CompletedTask" } property =>
                AnalyzerSymbolHelpers.IsTask(property.Property.ContainingType),
            IInvocationOperation call
                when AnalyzerSymbolHelpers.IsTask(call.TargetMethod.ContainingType) =>
                call.TargetMethod.Name is "FromResult" or "FromException" or "FromCanceled"
                    || call.TargetMethod.Name == "Delay" && IsZeroTimeout(call),
            IDefaultValueOperation => origin.Type?.Name == "ValueTask"
                && AnalyzerSymbolHelpers.IsTask(origin.Type),
            IObjectCreationOperation creation
                when creation.Type?.Name == "ValueTask"
                    && AnalyzerSymbolHelpers.IsTask(creation.Type) => creation.Arguments.IsEmpty
                || creation.Constructor?.OriginalDefinition.Parameters.FirstOrDefault()?.Type
                    is ITypeParameterSymbol,
            _ => false,
        };

    // Restrict flow checks to a direct branch or the next statement. Re-reading
    // an arbitrary property could produce a different task.
    public static bool IsGuarded(IOperation receiver)
    {
        while (
            receiver
                is IInvocationOperation
                {
                    TargetMethod.Name: "GetAwaiter" or "ConfigureAwait",
                    Instance: { } source
                }
        )
            receiver = source;
        var symbol = Variable(receiver);
        if (symbol is null)
            return false;

        for (var current = receiver; current.Parent is { } parent; current = parent)
        {
            if (parent is IBlockOperation block)
            {
                var index = block.Operations.IndexOf(current);
                if (index > 0)
                    return block.Operations[index - 1]
                            is IExpressionStatementOperation { Operation: IAwaitOperation awaited }
                        && Awaits(awaited.Operation, symbol);
            }
            if (parent is IConditionalOperation conditional)
            {
                var tested = conditional.Condition switch
                {
                    IPropertyReferenceOperation
                    {
                        Property.Name: "IsCompleted" or "IsCompletedSuccessfully"
                    } check => check.Instance,
                    IInvocationOperation { TargetMethod.Name: "Wait" } poll => poll.Instance,
                    _ => null,
                };
                return conditional.WhenTrue == current
                    && SymbolEqualityComparer.Default.Equals(Variable(tested), symbol);
            }
            if (parent is IAnonymousFunctionOperation or ILocalFunctionOperation)
                break;
        }
        return false;
    }

    private static bool Awaits(IOperation work, ISymbol symbol)
    {
        if (
            work is IInvocationOperation { TargetMethod.Name: "ConfigureAwait", Instance: { } task }
        )
            work = task;
        if (SymbolEqualityComparer.Default.Equals(Variable(work), symbol))
            return true;
        if (
            work is not IInvocationOperation { TargetMethod.Name: "WhenAll" } join
            || !AnalyzerSymbolHelpers.IsTask(join.TargetMethod.ContainingType)
        )
            return false;

        // Inspect only direct inputs, never a reference inside an unrelated task factory.
        foreach (var argument in join.Arguments)
        {
            var elements = argument.Value switch
            {
                IArrayCreationOperation { Initializer: { } array } => array.ElementValues,
                ICollectionExpressionOperation collection => collection.Elements,
                _ => default,
            };
            if (
                !elements.IsDefault
                && elements.Any(item =>
                    SymbolEqualityComparer.Default.Equals(Variable(item), symbol)
                )
            )
                return true;
        }
        return false;
    }

    private static ISymbol? Variable(IOperation? value) =>
        value switch
        {
            ILocalReferenceOperation local => local.Local,
            IParameterReferenceOperation parameter => parameter.Parameter,
            IConversionOperation { IsImplicit: true, Conversion.IsReference: true } conversion =>
                Variable(conversion.Operand),
            _ => null,
        };
}
