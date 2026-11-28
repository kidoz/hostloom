using System.Text;

namespace HostLoom.Logging;

internal sealed partial class LogEntry
{
    /// <summary>
    /// Field writers for values that are not part of the rendered message — the standard
    /// <c>ILogger</c> path captures its state pairs through these. Values land in the value
    /// buffer; the message stays exactly what the caller's formatter rendered.
    /// </summary>
    public void AddFieldText(
        LogFieldName name,
        ReadOnlySpan<char> value,
        LogFieldSource source = LogFieldSource.Hole
    )
    {
        if (CaptureFull(source))
        {
            return;
        }

        var start = _valuesLength;
        var written = EncodeText(ref _values, start, value, _maxTextFieldLength, out _);
        _valuesLength = start + written;
        RecordField(name, LogFieldKind.Text, valueInMessage: false, start, written, 0, -1, source);
    }

    /// <summary>Copies an already-encoded UTF-8 value — the static-field path, where the value
    /// bytes were encoded once at provider start.</summary>
    public void AddFieldUtf8Text(
        LogFieldName name,
        ReadOnlySpan<byte> utf8Value,
        LogFieldSource source
    )
    {
        if (CaptureFull(source))
        {
            return;
        }

        var start = _valuesLength;
        var written = CopyText(ref _values, start, utf8Value, _maxTextFieldLength, out _);
        _valuesLength = start + written;
        RecordField(name, LogFieldKind.Text, valueInMessage: false, start, written, 0, -1, source);
    }

    public void AddFieldBoolean(
        LogFieldName name,
        bool value,
        LogFieldSource source = LogFieldSource.Hole
    )
    {
        if (CaptureFull(source))
        {
            return;
        }

        var start = _valuesLength;
        var text = value ? "true"u8 : "false"u8;
        EnsureValues(text.Length);
        text.CopyTo(_values.AsSpan(_valuesLength));
        _valuesLength += text.Length;
        RecordField(
            name,
            LogFieldKind.Boolean,
            valueInMessage: false,
            start,
            text.Length,
            0,
            -1,
            source
        );
    }

    public void AddFieldNull(LogFieldName name, LogFieldSource source = LogFieldSource.Hole) =>
        RecordField(
            name,
            LogFieldKind.Null,
            valueInMessage: false,
            _valuesLength,
            0,
            0,
            -1,
            source
        );

    /// <summary>
    /// Appends a captured field's value bytes to the message — the safe-render path for events
    /// with '@' holes, whose message must come from the masked representations rather than from
    /// a ToString() that may print excluded members. First matching name wins.
    /// </summary>
    public bool AppendFieldValueToMessage(ReadOnlySpan<char> name)
    {
        for (var i = 0; i < _fieldCount; i++)
        {
            var field = _fields[i];
            if (!field.CaptureName.Span.SequenceEqual(name))
            {
                continue;
            }

            if (_messageTruncated)
            {
                return true;
            }

            if (field.Kind == LogFieldKind.Null)
            {
                AppendUtf8ToMessage("null"u8);
                return true;
            }

            var source = field.ValueInMessage ? _message : _values;
            AppendUtf8ToMessage(source.AsSpan(field.ValueStart, field.ValueLength));
            return true;
        }

        return false;
    }

    /// <summary>
    /// Appends the value of the first field named <paramref name="name"/> at or after
    /// <paramref name="firstIndex"/> to <paramref name="target"/> — the scope-text renderer,
    /// which must resolve a hole against the fields captured for that one scope rather than
    /// against an event hole or an outer scope carrying the same name.
    /// </summary>
    public bool TryAppendFieldValue(ReadOnlySpan<char> name, int firstIndex, StringBuilder target)
    {
        for (var i = firstIndex; i < _fieldCount; i++)
        {
            var field = _fields[i];
            if (!field.CaptureName.Span.SequenceEqual(name))
            {
                continue;
            }

            if (field.Kind == LogFieldKind.Null)
            {
                target.Append("null");
                return true;
            }

            var source = field.ValueInMessage ? _message : _values;
            target.Append(Encoding.UTF8.GetString(source, field.ValueStart, field.ValueLength));
            return true;
        }

        return false;
    }

    /// <summary>A complete, pre-validated JSON fragment produced by the library itself.</summary>
    public void AddFieldJson(
        LogFieldName name,
        ReadOnlySpan<byte> json,
        LogFieldSource source = LogFieldSource.Hole
    )
    {
        if (CaptureFull(source))
        {
            return;
        }

        var start = _valuesLength;
        EnsureValues(json.Length);
        json.CopyTo(_values.AsSpan(_valuesLength));
        _valuesLength += json.Length;
        RecordField(
            name,
            LogFieldKind.Json,
            valueInMessage: false,
            start,
            json.Length,
            0,
            -1,
            source
        );
    }

    /// <summary>Rendered texts of active scopes, outer-to-inner, gathered during the producer-side
    /// scope walk and emitted as the <c>Scope</c> array. Retained with the pooled entry.</summary>
    public List<string>? ScopeTexts { get; private set; }

    public List<string> EnsureScopeTexts() => ScopeTexts ??= [];

    /// <summary>Renderings of the template's formatted tokens, in template order, captured on the
    /// standard path for CLEF <c>@r</c>. Retained with the pooled entry.</summary>
    public List<string>? TemplateRenderings { get; private set; }

    public List<string> EnsureTemplateRenderings() => TemplateRenderings ??= [];

    public void AddFieldFormattable<T>(
        LogFieldName name,
        T value,
        LogFieldKind kind,
        string? format = null,
        LogFieldSource source = LogFieldSource.Hole
    )
        where T : IUtf8SpanFormattable
    {
        if (CaptureFull(source))
        {
            return;
        }

        var start = _valuesLength;
        if (
            !TryFormatBounded(
                ref _values,
                start,
                kind == LogFieldKind.Number
                    ? PrimitiveFormatBudget
                    : Math.Max(PrimitiveFormatBudget, _maxTextFieldLength),
                value,
                format,
                out var written,
                out var failed
            )
        )
        {
            if (failed)
            {
                CaptureFailures++;
            }
            AddFieldText(name, failed ? "[DestructuringFailed]" : "…", source);
            return;
        }

        if (kind == LogFieldKind.Text && written > _maxTextFieldLength)
        {
            written = CopyText(
                ref _values,
                start,
                _values.AsSpan(start, written),
                _maxTextFieldLength,
                out _
            );
        }
        _valuesLength += written;
        RecordField(name, kind, valueInMessage: false, start, written, 0, -1, source);
    }

    private void RecordField(
        LogFieldName name,
        LogFieldKind kind,
        bool valueInMessage,
        int valueStart,
        int valueLength,
        int renderingStart,
        int renderingLength,
        LogFieldSource source = LogFieldSource.Hole
    )
    {
        // The AddField* writers check before encoding a value; the message-slicing fast path
        // reaches this check with its hole text already in the message, where it stays.
        if (name.Text is null || CaptureFull(source))
        {
            return;
        }

        // Keep the already captured value available to safe rendering, but never encode an
        // invalid name. Both names and values remain subject to the field capture ceiling.
        var rejected =
            !_deferNameValidation
            && (
                name.Length > _maxFieldNameLength
                || Encoding.UTF8.GetByteCount(name.Span) > _maxFieldNameLength
            );
        if (rejected)
            _nameTooLong[(int)source]++;

        if (_fieldCount == _fields.Length)
            Array.Resize(ref _fields, _fields.Length * 2);

        var nameStart = _namesLength;
        if (!rejected && !_deferNameValidation)
        {
            var required = Encoding.UTF8.GetMaxByteCount(name.Length);
            if (_namesLength + required > _names.Length)
                Array.Resize(ref _names, Math.Max(_names.Length * 2, _namesLength + required));
            _namesLength += Encoding.UTF8.GetBytes(name.Span, _names.AsSpan(_namesLength));
        }
        _fields[_fieldCount++] = new LogField(
            nameStart,
            _namesLength - nameStart,
            valueStart,
            valueLength,
            kind,
            source,
            valueInMessage,
            renderingStart,
            renderingLength,
            name,
            rejected
        );
    }
}
