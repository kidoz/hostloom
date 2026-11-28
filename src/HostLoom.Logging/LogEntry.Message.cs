using System.Globalization;

namespace HostLoom.Logging;

internal sealed partial class LogEntry
{
    /// <summary>
    /// Formats directly into the message buffer. The constraint keeps the call devirtualized, so a
    /// value type never boxes on the way in — the reason the concrete overloads exist on the handler.
    /// An explicit caller format may render a token JSON cannot hold ("00042", "FF", "1,234"), so
    /// the field value is then re-formatted canonically into the value buffer while the message
    /// keeps the rendering. <paramref name="canonicalFormat"/> is the format that produces the
    /// canonical token when the type's default format does not (ISO-8601 for date/time).
    /// </summary>
    public void AppendFormattable<T>(
        T value,
        string? format,
        string? name,
        LogFieldKind kind,
        string? canonicalFormat = null
    )
        where T : IUtf8SpanFormattable
    {
        if (_messageTruncated)
        {
            // The message is closed; the value still ships as a field in its canonical form.
            if (name is not null)
            {
                AddFieldFormattable(name, value, kind, canonicalFormat);
            }

            return;
        }

        var renderingStart = _messageLength;
        // A small fixed allowance preserves complete primitive tokens even with tiny message
        // caps. Text formatters never get an input-sized buffer or an unlimited retry loop.
        var budget = Math.Max(PrimitiveFormatBudget, _maxMessageLength - _messageLength);
        if (format is null)
        {
            budget = Math.Max(budget, _maxTextFieldLength);
        }

        if (
            !TryFormatBounded(
                ref _message,
                _messageLength,
                budget,
                value,
                format ?? canonicalFormat,
                out var written,
                out var failed
            )
        )
        {
            if (failed && format is null)
            {
                AppendCaptureFailure(name);
            }
            else
            {
                // A display format can fail while the canonical value remains valid. Keep
                // its type and capture it independently of the failed message rendering.
                if (failed)
                    CaptureFailures++;
                AppendLiteral(failed ? "[DestructuringFailed]" : "…");
                if (name is not null)
                {
                    AddFieldFormattable(name, value, kind, canonicalFormat);
                }
            }
            return;
        }

        _messageLength += written;
        if (name is null)
        {
            CapMessage();
            return;
        }

        if (format is null && (kind != LogFieldKind.Text || written <= _maxTextFieldLength))
        {
            RecordField(name, kind, true, renderingStart, written, 0, -1);
            CapMessage();
            return;
        }

        var valueStart = _valuesLength;
        if (format is null)
        {
            // The rendering fitted the message budget but not the text-field budget.
            written = CopyText(
                ref _values,
                valueStart,
                _message.AsSpan(renderingStart, written),
                _maxTextFieldLength,
                out _
            );
        }
        else if (
            !TryFormatBounded(
                ref _values,
                valueStart,
                kind == LogFieldKind.Number
                    ? PrimitiveFormatBudget
                    : Math.Max(PrimitiveFormatBudget, _maxTextFieldLength),
                value,
                canonicalFormat,
                out written,
                out failed
            )
        )
        {
            _messageLength = renderingStart;
            if (failed)
            {
                AppendCaptureFailure(name);
            }
            else
            {
                AppendText("…", name);
            }
            return;
        }
        else if (kind == LogFieldKind.Text && written > _maxTextFieldLength)
        {
            written = CopyText(
                ref _values,
                valueStart,
                _values.AsSpan(valueStart, written),
                _maxTextFieldLength,
                out _
            );
        }

        _valuesLength += written;
        RecordField(
            name,
            kind,
            false,
            valueStart,
            written,
            format is null ? 0 : renderingStart,
            format is null ? -1 : _messageLength - renderingStart
        );
        CapMessage();
    }

    public void AppendCaptureFailure(string? name)
    {
        CaptureFailures++;
        AppendText("[DestructuringFailed]", name);
    }

    /// <summary>Caller formatting may fail or refuse every buffer. Neither can grow storage
    /// beyond the budget; partially written bytes are never committed.</summary>
    internal static bool TryFormatBounded<T>(
        ref byte[] buffer,
        int start,
        int budget,
        T value,
        string? format,
        out int written,
        out bool failed
    )
        where T : IUtf8SpanFormattable
    {
        written = 0;
        failed = false;
        try
        {
            while (true)
            {
                var available = Math.Min(buffer.Length - start, budget);
                if (
                    value.TryFormat(
                        buffer.AsSpan(start, available),
                        out written,
                        format,
                        CultureInfo.InvariantCulture
                    )
                )
                {
                    if ((uint)written > (uint)available)
                    {
                        failed = true;
                        return false;
                    }
                    return true;
                }
                if (available == budget)
                {
                    return false;
                }
                var next = (int)Math.Min(budget, Math.Max(64L, (long)available * 2));
                EnsureTextBuffer(ref buffer, checked(start + next));
            }
        }
        catch (Exception)
        {
            failed = true;
            return false;
        }
    }

    /// <summary>Booleans get their own path: <see cref="bool"/> has no UTF-8 formatter to constrain to.</summary>
    public void AppendBoolean(bool value, string? name)
    {
        if (_messageTruncated)
        {
            if (name is not null)
            {
                AddFieldBoolean(name, value);
            }

            return;
        }

        var start = _messageLength;
        var text = value ? "true"u8 : "false"u8;
        EnsureMessage(text.Length);
        text.CopyTo(_message.AsSpan(_messageLength));
        _messageLength += text.Length;
        RecordField(
            name,
            LogFieldKind.Boolean,
            valueInMessage: true,
            start,
            _messageLength - start,
            0,
            -1
        );
        CapMessage();
    }

    public void AppendText(ReadOnlySpan<char> value, string? name)
    {
        if (name is not null && !CaptureFull(LogFieldSource.Hole))
        {
            // Keep the bounded field independent of the message budget, including when the
            // message is already closed or only part of this hole fits in it.
            var start = _valuesLength;
            AddFieldText(name, value);
            AppendUtf8ToMessage(_values.AsSpan(start, _valuesLength - start));
            return;
        }

        if (_messageTruncated || value.IsEmpty)
        {
            return;
        }

        _messageLength += EncodeText(
            ref _message,
            _messageLength,
            value,
            _maxMessageLength - _messageLength,
            out _messageTruncated
        );
    }

    private void AppendUtf8ToMessage(ReadOnlySpan<byte> value)
    {
        if (_messageTruncated)
        {
            return;
        }

        _messageLength += CopyText(
            ref _message,
            _messageLength,
            value,
            _maxMessageLength - _messageLength,
            out _messageTruncated
        );
    }
}
