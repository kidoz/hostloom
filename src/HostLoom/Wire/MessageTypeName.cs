using System.Text.RegularExpressions;

namespace HostLoom;

internal static partial class MessageTypeName
{
    public static string For<T>() => For(typeof(T));

    public static string For(Type type) => Normalize(Legacy(type));

    public static string Legacy(Type type) =>
        $"{type.Assembly.GetName().Name}:{type.FullName ?? type.Name}";

    // FullName embeds the assembly-qualified name of each closed generic argument.
    // Normalize only version fields. Keep culture, public key token and type structure
    // intact, and never load a type or assembly named by the sender.
    public static string Normalize(string name) =>
        name.Contains("[[", StringComparison.Ordinal)
        && name.Contains(", Version=", StringComparison.Ordinal)
            ? ArgumentVersion().Replace(name, string.Empty)
            : name;

    [GeneratedRegex(
        @", Version=[0-9]{1,5}\.[0-9]{1,5}\.[0-9]{1,5}\.[0-9]{1,5}(?=, Culture=)",
        RegexOptions.CultureInvariant
    )]
    private static partial Regex ArgumentVersion();
}

/// <summary>Names are configured once per application and resolve only to local registration keys.</summary>
internal sealed class MessageNames
{
    private readonly Dictionary<Type, string> _outbound = [];
    private readonly Dictionary<string, string> _inbound = new(StringComparer.Ordinal);

    public void Add(Type contract, string name, string[] aliases)
    {
        ArgumentNullException.ThrowIfNull(aliases);
        if (_outbound.ContainsKey(contract))
            throw new InvalidOperationException(
                $"A wire name for '{contract}' is already registered."
            );

        // ':' is reserved for automatic names, so custom names cannot shadow a CLR contract.
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var candidate in aliases.Prepend(name))
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(candidate);
            if (
                candidate.Length > 256
                || candidate.Any(c => !char.IsAsciiLetterOrDigit(c) && c is not ('.' or '-' or '_'))
            )
                throw new ArgumentException(
                    "Message names must contain 1–256 ASCII letters, digits, dots, underscores or hyphens.",
                    nameof(name)
                );
            if (!names.Add(candidate) || _inbound.ContainsKey(candidate))
                throw new InvalidOperationException(
                    $"Message name '{candidate}' is already registered."
                );
        }

        var key = MessageTypeName.For(contract);
        _outbound.Add(contract, name);
        foreach (var candidate in names)
            _inbound.Add(candidate, key);
    }

    public string Resolve(string name) =>
        _inbound.TryGetValue(name, out var key) ? key : MessageTypeName.Normalize(name);

    public string Outbound(Type type, HostLoomOptions options) =>
        _outbound.TryGetValue(type, out var name) ? name
        : options.UseLegacyGenericMessageNames ? MessageTypeName.Legacy(type)
        : MessageTypeName.For(type);
}
