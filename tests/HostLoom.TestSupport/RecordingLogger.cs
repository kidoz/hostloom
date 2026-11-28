using Microsoft.Extensions.Logging;

namespace HostLoom.Tests;

/// <summary>Captures every log line so a test asserts on events rather than on output.</summary>
public sealed class RecordingLogger<T> : ILogger<T>
{
    private readonly Lock _gate = new();
    private readonly List<(
        LogLevel Level,
        EventId Event,
        string Message,
        Exception? Exception
    )> _entries = [];

    public IReadOnlyList<(
        LogLevel Level,
        EventId Event,
        string Message,
        Exception? Exception
    )> Entries
    {
        get
        {
            lock (_gate)
            {
                return [.. _entries];
            }
        }
    }

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(
        LogLevel logLevel,
        EventId eventId,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter
    )
    {
        lock (_gate)
        {
            _entries.Add((logLevel, eventId, formatter(state, exception), exception));
        }
    }

    public bool Has(EventId eventId) => Entries.Any(entry => entry.Event.Id == eventId.Id);
}
