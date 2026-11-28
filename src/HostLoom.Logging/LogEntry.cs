using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Unicode;
using Microsoft.Extensions.Logging;

namespace HostLoom.Logging;

/// <summary>
/// Where a field came from. Lower values win name collisions: an event hole beats a scope value,
/// which beats an enricher, which beats a static field. Within one source the last occurrence
/// wins. All four sources are ranked today; the enum doubles as the precedence order.
/// </summary>
internal enum LogFieldSource : byte
{
    Hole = 0,
    Scope = 1,
    Enricher = 2,
    Static = 3,
}

/// <summary>A borrowed caller name; stripping a template operator never copies the string.</summary>
internal readonly record struct LogFieldName(string? Text, int Offset = 0)
{
    public ReadOnlySpan<char> Span => Text.AsSpan(Offset);
    public int Length => Span.Length;

    public override string ToString() => Offset == 0 ? Text ?? string.Empty : Span.ToString();

    public static implicit operator LogFieldName(string? text) => new(text);
}

/// <summary>
/// Offsets of one structured field. The value slices the message buffer when the rendered text is
/// already a canonical token, and the value buffer when an explicit format made the two diverge.
/// A rendering length of -1 means the message text and the value are the same bytes. A name
/// length of -1 marks a field suppressed during normalization.
/// </summary>
internal readonly record struct LogField(
    int NameStart,
    int NameLength,
    int ValueStart,
    int ValueLength,
    LogFieldKind Kind,
    LogFieldSource Source,
    bool ValueInMessage,
    int RenderingStart,
    int RenderingLength,
    LogFieldName CaptureName,
    bool NameRejected
);

/// <summary>
/// One log record, rendered straight to UTF-8. Pooled and reused, so a steady-state write allocates
/// nothing: the message, the field names, and the field table all live in buffers the entry retains.
/// </summary>
internal sealed partial class LogEntry
{
    private const int MaxRetainedBuffer = 64 * 1024;

    // Enough for complete canonical primitive tokens even when text caps are very small.
    private const int PrimitiveFormatBudget = 128;

    private byte[] _message = new byte[512];
    private byte[] _names = new byte[256];
    private byte[] _values = new byte[256];
    private LogField[] _fields = new LogField[8];
    private int _messageLength;
    private int _namesLength;
    private int _valuesLength;
    private int _fieldCount;
    private bool _deferNameValidation;
    private int _maxFieldNameLength = HostLoomLoggerOptions.DefaultMaxFieldNameLength;
    private int _maxMessageLength = HostLoomLoggerOptions.DefaultMaxMessageLength;
    private int _maxTextFieldLength = HostLoomLoggerOptions.DefaultMaxTextFieldLength;
    private int _maxCapturedFields = CaptureCeiling(
        HostLoomLoggerOptions.DefaultMaxFieldsPerRecord
    );
    private bool _messageTruncated;

    /// <summary>Fields refused at capture, by source, reported when the writer normalizes.</summary>
    private readonly int[] _overflow = new int[4];
    private readonly int[] _nameTooLong = new int[4];

    /// <summary>Open-addressing table of field indexes (plus one) for deduplicating large
    /// records; reused, and trimmed with the entry.</summary>
    private int[] _slots = [];

    public LogLevel Level { get; set; }

    /// <summary>Fast-path formatting failures, reported when the event reaches its provider.</summary>
    public int CaptureFailures { get; set; }

    /// <summary>Whether this entry participates in its pipeline's outstanding-record count.</summary>
    public bool AccountingPending { get; set; }

    public string Category { get; set; } = string.Empty;

    /// <summary>The <c>{OriginalFormat}</c> message template when the standard path supplied one.
    /// Stored for template-aware formatters (CLEF <c>@mt</c>); never emitted as a field.</summary>
    public string? Template { get; set; }

    public EventId EventId { get; set; }

    public Exception? Exception { get; set; }

    /// <summary>Wall-clock time read at capture on the calling thread, never reconstructed later.</summary>
    public DateTimeOffset Timestamp { get; set; }

    public int ThreadId { get; set; }

    public ActivityTraceId TraceId { get; set; }

    public ActivitySpanId SpanId { get; set; }

    public bool HasActivity { get; set; }

    public ReadOnlySpan<byte> Message => _message.AsSpan(0, _messageLength);

    /// <summary>Whether the message reached its cap and was closed with the "…" sentinel. Hole
    /// values captured afterwards still ship as fields; only the text stops growing.</summary>
    public bool MessageTruncated => _messageTruncated;

    /// <summary>
    /// Encoded destructured bytes this record may still spend, shared by its event holes and its
    /// scope values so one record's destructured output stays bounded as a whole. Negative until
    /// the first destructuring consumer initializes it from the options; spending clamps at zero.
    /// </summary>
    public int DestructuringBudget { get; set; } = -1;

    public int FieldCount => _fieldCount;

    /// <summary>Length of the retained field table, for the pool's trimming tests.</summary>
    internal int FieldCapacity => _fields.Length;

    /// <summary>Applies the record-size caps of the provider this entry is captured for. An entry
    /// rented for a foreign logger keeps the defaults.</summary>
    public void ApplyCaps(HostLoomLoggerOptions options)
    {
        _maxFieldNameLength = options.MaxFieldNameLength;
        ApplyCaptureLimits(LogCaptureLimits.From(options));
    }

    public void ApplyCaptureLimits(LogCaptureLimits limits)
    {
        _maxMessageLength = limits.Message;
        _maxTextFieldLength = limits.Text;
        _maxCapturedFields = CaptureCeiling(limits.Fields);
    }

    /// <summary>
    /// How many fields capture records before refusing more: four times the per-record cap. The
    /// exact cap applies later, after duplicates and reserved names are resolved on the writer
    /// thread; this ceiling only bounds what a pathological state (thousands of pairs) can make
    /// the caller encode and the writer examine. Fields past it are counted as over the cap.
    /// </summary>
    private static int CaptureCeiling(int maxFieldsPerRecord) =>
        (int)Math.Min(4L * maxFieldsPerRecord, int.MaxValue);

    /// <summary>Whether capture has reached its ceiling; a refused field is counted.</summary>
    private bool CaptureFull(LogFieldSource source)
    {
        if (_fieldCount < _maxCapturedFields)
        {
            return false;
        }

        _overflow[(int)source]++;
        return true;
    }

    // A foreign logger can dispatch to providers with different limits. Borrow names until
    // handoff; each receiving provider validates and encodes them under its own options.
    public void DeferNameValidation() => _deferNameValidation = true;

    public int OverflowHoleFields => _overflow[(int)LogFieldSource.Hole];

    public void ImportOverflowHoleFields(int count) => _overflow[(int)LogFieldSource.Hole] += count;

    public void GetHandoffField(
        int index,
        out string name,
        out ReadOnlySpan<byte> value,
        out LogFieldKind kind
    )
    {
        name = _fields[index].CaptureName.ToString();
        GetField(index, out _, out value, out kind);
    }

    /// <summary>Rendering is done. Drop rejected fields and release every caller-name reference
    /// before an entry crosses into the queue (or a synchronous formatter).</summary>
    public void FinalizeCapture()
    {
        var write = 0;
        for (var i = 0; i < _fieldCount; i++)
        {
            var field = _fields[i];
            if (!field.NameRejected)
                _fields[write++] = field with { CaptureName = default };
        }
        Array.Clear(_fields, write, _fieldCount - write);
        _fieldCount = write;
    }

    public void GetField(
        int index,
        out ReadOnlySpan<byte> name,
        out ReadOnlySpan<byte> value,
        out LogFieldKind kind
    )
    {
        var field = _fields[index];
        name = _names.AsSpan(field.NameStart, field.NameLength);
        var source = field.ValueInMessage ? _message : _values;
        value = source.AsSpan(field.ValueStart, field.ValueLength);
        kind = field.Kind;
    }

    public bool TryGetRendering(int index, out ReadOnlySpan<byte> rendering)
    {
        var field = _fields[index];
        if (field.RenderingLength < 0)
        {
            rendering = default;
            return false;
        }

        rendering = _message.AsSpan(field.RenderingStart, field.RenderingLength);
        return true;
    }

    public void AppendLiteral(string value) => AppendText(value, null);

    /// <summary>Drop oversized template metadata only after safe rendering has used it. CLEF
    /// then emits the capped rendered message without retaining or emitting the large template.</summary>
    public void FinalizeTemplate()
    {
        if (Template is { } template && !CanKeepTemplate(template))
        {
            Template = null;
            TemplateRenderings?.Clear();
        }
    }

    /// <summary>Use the same byte cap before capturing CLEF renderings and before enqueueing
    /// template metadata. Oversized templates remain available for safe message rendering.</summary>
    internal bool CanKeepTemplate(string template) =>
        template.Length <= _maxMessageLength
        && Encoding.UTF8.GetByteCount(template) <= _maxMessageLength;

    public void Reset()
    {
        _messageLength = 0;
        CaptureFailures = 0;
        AccountingPending = false;
        _namesLength = 0;
        _valuesLength = 0;
        Array.Clear(_fields, 0, _fieldCount);
        _fieldCount = 0;
        _deferNameValidation = false;
        _maxFieldNameLength = HostLoomLoggerOptions.DefaultMaxFieldNameLength;
        _messageTruncated = false;
        _maxMessageLength = HostLoomLoggerOptions.DefaultMaxMessageLength;
        _maxTextFieldLength = HostLoomLoggerOptions.DefaultMaxTextFieldLength;
        _maxCapturedFields = CaptureCeiling(HostLoomLoggerOptions.DefaultMaxFieldsPerRecord);
        Array.Clear(_overflow);
        Array.Clear(_nameTooLong);
        DestructuringBudget = -1;
        Exception = null;
        Category = string.Empty;
        Template = null;
        EventId = default;
        HasActivity = false;
        ScopeTexts?.Clear();
        TemplateRenderings?.Clear();
    }

    /// <summary>
    /// Closes the message at <see cref="HostLoomLoggerOptions.MaxMessageLength"/>: the cut lands
    /// on a UTF-8 character boundary and is marked with "…". A hole whose value lived in the cut
    /// region is moved to the value buffer first, so the field survives the text cap intact.
    /// </summary>
    private void CapMessage()
    {
        if (_messageLength <= _maxMessageLength)
        {
            return;
        }

        var cut = BoundaryBefore(_message, _maxMessageLength);
        for (var i = 0; i < _fieldCount; i++)
        {
            var field = _fields[i];
            if (field.ValueInMessage && field.ValueStart + field.ValueLength > cut)
            {
                var start = _valuesLength;
                EnsureValues(field.ValueLength);
                _message.AsSpan(field.ValueStart, field.ValueLength).CopyTo(_values.AsSpan(start));
                _valuesLength += field.ValueLength;
                _fields[i] = field with
                {
                    ValueInMessage = false,
                    ValueStart = start,
                    RenderingStart = 0,
                    RenderingLength = -1,
                };
            }
            else if (
                field.RenderingLength >= 0
                && field.RenderingStart + field.RenderingLength > cut
            )
            {
                _fields[i] = field with { RenderingStart = 0, RenderingLength = -1 };
            }
        }

        _messageLength = cut;
        EnsureMessage(Ellipsis.Length);
        Ellipsis.CopyTo(_message.AsSpan(_messageLength));
        _messageLength += Ellipsis.Length;
        _messageTruncated = true;
    }

    private static ReadOnlySpan<byte> Ellipsis => "…"u8;

    // Allocate against the remaining budget, never against an unbounded caller input.
    private static int EncodeText(
        ref byte[] buffer,
        int start,
        ReadOnlySpan<char> text,
        int max,
        out bool truncated
    )
    {
        var capacity = (int)Math.Min((long)text.Length * 3, max);
        EnsureTextBuffer(ref buffer, start + capacity + Ellipsis.Length);
        var status = Utf8.FromUtf16(
            text,
            buffer.AsSpan(start, capacity),
            out _,
            out var written,
            replaceInvalidSequences: true,
            isFinalBlock: true
        );
        truncated = status != OperationStatus.Done;
        if (truncated)
        {
            Ellipsis.CopyTo(buffer.AsSpan(start + written));
            written += Ellipsis.Length;
        }

        return written;
    }

    private static int CopyText(
        ref byte[] buffer,
        int start,
        ReadOnlySpan<byte> text,
        int max,
        out bool truncated
    )
    {
        truncated = text.Length > max;
        var length = truncated ? BoundaryBefore(text, max) : text.Length;
        EnsureTextBuffer(ref buffer, start + length + (truncated ? Ellipsis.Length : 0));
        text[..length].CopyTo(buffer.AsSpan(start));
        if (truncated)
        {
            Ellipsis.CopyTo(buffer.AsSpan(start + length));
            length += Ellipsis.Length;
        }

        return length;
    }

    private static void EnsureTextBuffer(ref byte[] buffer, int required)
    {
        if (required > buffer.Length)
        {
            Array.Resize(ref buffer, Math.Max(buffer.Length * 2, required));
        }
    }

    /// <summary>The largest offset at most <paramref name="max"/> that does not split a UTF-8
    /// sequence. The byte at <paramref name="max"/> must exist in <paramref name="text"/>.</summary>
    private static int BoundaryBefore(ReadOnlySpan<byte> text, int max)
    {
        var cut = max;
        while (cut > 0 && (text[cut] & 0xC0) == 0x80)
        {
            cut--;
        }

        return cut;
    }

    private void EnsureMessage(int additional)
    {
        if (_messageLength + additional <= _message.Length)
        {
            return;
        }

        Array.Resize(ref _message, Math.Max(_message.Length * 2, _messageLength + additional));
    }

    private void EnsureValues(int additional)
    {
        if (_valuesLength + additional <= _values.Length)
        {
            return;
        }

        Array.Resize(ref _values, Math.Max(_values.Length * 2, _valuesLength + additional));
    }

    /// <summary>Drops buffers a burst grew beyond the retention cap, so one huge line is not held forever.</summary>
    public void TrimIfOversized()
    {
        if (_message.Length > MaxRetainedBuffer)
        {
            _message = new byte[512];
        }

        if (_names.Length > MaxRetainedBuffer)
        {
            _names = new byte[256];
        }

        if (_values.Length > MaxRetainedBuffer)
        {
            _values = new byte[256];
        }

        if (ScopeTexts is { Capacity: > 64 })
        {
            ScopeTexts = null;
        }

        if (TemplateRenderings is { Capacity: > 64 })
        {
            TemplateRenderings = null;
        }

        // A record with thousands of fields must not leave every later use of this pooled entry
        // holding a table that size.
        if (_fields.Length > MaxRetainedFields)
        {
            _fields = new LogField[8];
        }

        if (_slots.Length > MaxRetainedFields * 2)
        {
            _slots = [];
        }
    }

    private const int MaxRetainedFields = 64;
}

/// <summary>
/// Shared free list. Entries cross from the calling thread to the writer thread, so a thread-local
/// pool cannot return them; Log4j2 hits the same constraint and solves it the same way.
/// </summary>
internal static class LogEntryPool
{
    private const int MaxRetained = 1024;

    private static readonly ConcurrentQueue<LogEntry> Free = new();
    private static int _retained;

    public static LogEntry Rent()
    {
        if (!Free.TryDequeue(out var entry))
        {
            return new LogEntry();
        }

        Interlocked.Decrement(ref _retained);
        return entry;
    }

    public static void Return(LogEntry entry)
    {
        // Free entries must not keep exception graphs or other event metadata alive.
        entry.Reset();
        if (Interlocked.Increment(ref _retained) > MaxRetained)
        {
            Interlocked.Decrement(ref _retained);
            return;
        }

        entry.TrimIfOversized();
        Free.Enqueue(entry);
    }
}
