using System.Numerics;

namespace HostLoom.Logging;

internal sealed partial class LogEntry
{
    /// <summary>
    /// Applies the collision policy on the writer thread, before formatting: validates names,
    /// escapes a leading <c>@</c> to <c>@@</c>, resolves duplicates by source rank (last
    /// occurrence wins within a source), drops names the formatter reserves for itself, and
    /// enforces the caps. After this runs, the fields a formatter sees contain no duplicate and
    /// no reserved names, so even a <c>SkipValidation</c> writer cannot emit duplicate keys.
    /// Precedence losers are replaced silently — that is documented semantics; only invalid,
    /// reserved, and over-cap fields are counted as dropped.
    /// </summary>
    public void NormalizeFields(
        int maxNameLength,
        int maxFields,
        ILogFormatter formatter,
        LoggingMetrics? metrics
    )
    {
        FinalizeCapture();
        for (var source = 0; source < _overflow.Length; source++)
        {
            if (_nameTooLong[source] > 0)
            {
                metrics?.RecordFieldDropped(
                    LoggingMetrics.FieldReasonNameTooLong,
                    SourceName((LogFieldSource)source),
                    _nameTooLong[source]
                );
            }
            if (_overflow[source] > 0)
            {
                metrics?.RecordFieldDropped(
                    LoggingMetrics.FieldReasonRecordCap,
                    SourceName((LogFieldSource)source),
                    _overflow[source]
                );
            }
        }

        if (_fieldCount == 0)
        {
            return;
        }

        for (var i = 0; i < _fieldCount; i++)
        {
            var field = _fields[i];
            if (field.NameLength == 0)
            {
                DropField(i, metrics, LoggingMetrics.FieldReasonEmptyName);
                continue;
            }

            if (field.NameLength > maxNameLength)
            {
                DropField(i, metrics, LoggingMetrics.FieldReasonNameTooLong);
                continue;
            }

            if (_names[field.NameStart] == (byte)'@')
            {
                EscapeName(i);
            }
        }

        if (_fieldCount <= SmallRecordFields)
        {
            ResolveCollisionsPairwise();
        }
        else
        {
            ResolveCollisionsHashed();
        }

        for (var i = 0; i < _fieldCount; i++)
        {
            var field = _fields[i];
            if (field.NameLength < 0)
            {
                continue;
            }

            if (formatter.OwnsFieldName(_names.AsSpan(field.NameStart, field.NameLength)))
            {
                DropField(i, metrics, LoggingMetrics.FieldReasonReserved);
            }
        }

        var write = 0;
        for (var i = 0; i < _fieldCount; i++)
        {
            var field = _fields[i];
            if (field.NameLength < 0)
            {
                continue;
            }

            if (write == maxFields)
            {
                metrics?.RecordFieldDropped(
                    LoggingMetrics.FieldReasonRecordCap,
                    SourceName(field.Source)
                );
                continue;
            }

            _fields[write++] = field;
        }

        _fieldCount = write;
    }

    /// <summary>Records up to this many fields compare names pairwise, which beats hashing at
    /// the sizes nearly every record has.</summary>
    private const int SmallRecordFields = 16;

    /// <summary>Per name, the field of the lowest source rank wins, the last one within it.</summary>
    private void ResolveCollisionsPairwise()
    {
        for (var i = 0; i < _fieldCount; i++)
        {
            var field = _fields[i];
            if (field.NameLength < 0)
            {
                continue;
            }

            for (var j = 0; j < _fieldCount; j++)
            {
                if (j == i)
                {
                    continue;
                }

                var other = _fields[j];
                if (other.NameLength < 0 || !SameName(field, other))
                {
                    continue;
                }

                var beaten = other.Source < field.Source || (other.Source == field.Source && j > i);
                if (beaten)
                {
                    _fields[i] = field with { NameLength = -1 };
                    break;
                }
            }
        }
    }

    /// <summary>
    /// The same rule in one pass for large records: a table keyed by name keeps the current
    /// winner, which a later field replaces when its source ranks the same or higher — the same
    /// winner the pairwise comparison picks, at linear instead of quadratic cost.
    /// </summary>
    private void ResolveCollisionsHashed()
    {
        var size = (int)BitOperations.RoundUpToPowerOf2((uint)_fieldCount * 2);
        if (_slots.Length < size)
        {
            _slots = new int[size];
        }
        else
        {
            Array.Clear(_slots, 0, size);
        }

        var mask = size - 1;
        for (var i = 0; i < _fieldCount; i++)
        {
            var field = _fields[i];
            if (field.NameLength < 0)
            {
                continue;
            }

            var hash = new HashCode();
            hash.AddBytes(_names.AsSpan(field.NameStart, field.NameLength));
            var slot = hash.ToHashCode() & mask;
            while (true)
            {
                var occupant = _slots[slot] - 1;
                if (occupant < 0)
                {
                    _slots[slot] = i + 1;
                    break;
                }

                var winner = _fields[occupant];
                if (!SameName(field, winner))
                {
                    slot = (slot + 1) & mask;
                    continue;
                }

                if (field.Source <= winner.Source)
                {
                    _fields[occupant] = winner with { NameLength = -1 };
                    _slots[slot] = i + 1;
                }
                else
                {
                    _fields[i] = field with { NameLength = -1 };
                }

                break;
            }
        }
    }

    private void DropField(int index, LoggingMetrics? metrics, string reason)
    {
        var field = _fields[index];
        metrics?.RecordFieldDropped(reason, SourceName(field.Source));
        _fields[index] = field with { NameLength = -1 };
    }

    /// <summary>CLEF-style escape: a user name beginning with <c>@</c> doubles the first
    /// <c>@</c>, so it can never impersonate a formatter-reified property.</summary>
    private void EscapeName(int index)
    {
        var field = _fields[index];
        var length = field.NameLength + 1;
        if (_namesLength + length > _names.Length)
        {
            Array.Resize(ref _names, Math.Max(_names.Length * 2, _namesLength + length));
        }

        var start = _namesLength;
        _names[start] = (byte)'@';
        _names.AsSpan(field.NameStart, field.NameLength).CopyTo(_names.AsSpan(start + 1));
        _namesLength += length;
        _fields[index] = field with { NameStart = start, NameLength = length };
    }

    private bool SameName(in LogField a, in LogField b) =>
        _names
            .AsSpan(a.NameStart, a.NameLength)
            .SequenceEqual(_names.AsSpan(b.NameStart, b.NameLength));

    private static string SourceName(LogFieldSource source) =>
        source switch
        {
            LogFieldSource.Scope => "scope",
            LogFieldSource.Enricher => "enricher",
            LogFieldSource.Static => "static",
            _ => "hole",
        };
}
