using System.Diagnostics;

namespace HostLoom.Actors;

// Only the patched copy calls these hooks. One system and one reader run at a time.
internal sealed class Probe(int count)
{
    internal readonly record struct Timing(long Gate, long Wake, long Yield);

    [ThreadStatic]
    private static int _calls;

    [ThreadStatic]
    private static List<long>? _admissions;

    internal static Probe Current { get; set; } = new(0);
    internal Timing[] Timings { get; } = new Timing[count];
    internal int Recorded { get; private set; }

    private long _signal;
    private long _wake;
    private long _yield;

    internal static List<long> PrepareProducer(int count) => _admissions = new(count / 64 + 1);

    internal static long SampleStart() => (++_calls & 63) == 0 ? Stopwatch.GetTimestamp() : 0;

    internal static void Admission(long elapsed) => _admissions!.Add(elapsed);

    internal void Signal() => Volatile.Write(ref _signal, Stopwatch.GetTimestamp());

    internal void Resumed() => _wake = Stopwatch.GetTimestamp() - Volatile.Read(ref _signal);

    internal void Yielded(long started) => _yield = Stopwatch.GetTimestamp() - started;

    internal void Dequeued(long gate)
    {
        Timings[Recorded++] = new Timing(gate, _wake, _yield);
        _wake = _yield = 0;
    }
}
