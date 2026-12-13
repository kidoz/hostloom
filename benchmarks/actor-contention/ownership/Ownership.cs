using System.Diagnostics;
using System.Runtime.InteropServices;

namespace HostLoom.Actors;

// Single reader. The producer timelines are private to each dedicated thread until drain.
internal sealed partial class Ownership
{
    internal const string Header =
        ",long_entries,gate_us,accepted_us,full_us,uncovered_us,off_min_us,off_max_us,overlap_min_us,overlap_max_us,residual_min_us,residual_max_us";
    internal static Ownership Current { get; private set; } = null!;
    private const long LongEntry = 10_000;
    private const long Margin = 200;

    private readonly record struct Hold(long Start, long End, ActorAdmission Outcome);

    [ThreadStatic]
    private static List<Hold>? _local;

    private readonly List<Hold>[] _producers;
    private readonly Entry[] _entries;
    private readonly List<Entry> _busy = [];
    internal int Recorded { get; private set; }

    internal Ownership(int count, int producers)
    {
        _entries = new Entry[count + 1];
        Array.Clear(_entries);
        _producers = new List<Hold>[producers];
        for (var i = 0; i < producers; i++)
        {
            var holds = new List<Hold>(count / producers);
            // Touch buffers before timing both builds.
            for (var j = 0; j < count / producers; j++)
                holds.Add(default);
            holds.Clear();
            _producers[i] = holds;
        }
        Current = this;
    }

    [LibraryImport("/usr/lib/libSystem.B.dylib", EntryPoint = "clock_gettime_nsec_np")]
    private static partial long Clock(int clockId);

    private static long ThreadCpu() => Clock(16); // Darwin CLOCK_THREAD_CPUTIME_ID

    internal static void CheckClock()
    {
        if (!OperatingSystem.IsMacOS() || Stopwatch.Frequency != 1_000_000_000)
            throw new PlatformNotSupportedException(
                "Expected macOS and nanosecond stopwatch ticks."
            );
        var start = ThreadCpu();
        if (start <= 0 || !SpinWait.SpinUntil(() => ThreadCpu() > start, 100))
            throw new InvalidOperationException("The thread CPU clock did not advance.");
    }

    internal void Prepare(int index) => _local = _producers[index];

    internal static void Held(long start, long end, ActorAdmission outcome) =>
        _local!.Add(new(start, end, outcome));

    internal readonly record struct Entry(long Start, long End, long OffMin, long OffMax);

    // CPU samples enclose the wall interval. Bound the outside CPU charge by the
    // extra wall time on both sides. No await or thread switch occurs in this code.
    internal static Stamp Begin() =>
        new(Stopwatch.GetTimestamp(), ThreadCpu(), Stopwatch.GetTimestamp());

    internal readonly record struct Stamp(long Before, long Cpu, long Start)
    {
        internal Entry Finish()
        {
            var end = Stopwatch.GetTimestamp();
            var wall = end - Start;
            if (wall < LongEntry)
                return default;
            var cpu = ThreadCpu() - Cpu;
            var outer = Stopwatch.GetTimestamp() - Before;
            if (cpu < 0 || cpu > outer + Margin)
                return new(Start, end, 0, wall);
            return new(
                Start,
                end,
                Math.Max(0, wall - cpu - Margin),
                Math.Min(wall, outer - cpu + Margin)
            );
        }
    }

    internal void Dequeued(Entry entry)
    {
        if (entry.End != 0)
            _entries[Recorded] = entry;
        Recorded++;
    }

    internal void MarkBusy(int index, long previous, long current)
    {
        var entry = _entries[index];
        if (entry.End == 0)
            return;
        if (entry.Start < previous || entry.End > current)
            throw new InvalidOperationException("Dequeue entry outside handler gap.");
        _busy.Add(entry);
    }

    internal string Summarize(int accepted, int full, bool profile)
    {
        if (
            _producers.Sum(p => p.Count) != (profile ? accepted + full : 0)
            || _producers.Sum(p => p.Count(h => h.Outcome == ActorAdmission.Accepted))
                != (profile ? accepted : 0)
        )
            throw new InvalidOperationException("Producer timeline disagrees with admissions.");
        if (!profile)
            return new string(',', Header.Count(c => c == ','));

        var cursors = new int[_producers.Length];
        long wall = 0,
            admitted = 0,
            refused = 0,
            offMin = 0,
            offMax = 0,
            overlapMin = 0,
            overlapMax = 0,
            residualMin = 0,
            residualMax = 0;
        foreach (var e in _busy)
        {
            var duration = e.End - e.Start;
            long held = 0;
            for (var i = 0; i < cursors.Length; i++)
            {
                var history = _producers[i];
                while (cursors[i] < history.Count && history[cursors[i]].Start < e.End)
                {
                    var h = history[cursors[i]++];
                    // A producer must have released the same lock before this dequeue.
                    if (h.End > e.End || h.End < h.Start)
                        throw new InvalidOperationException("Inconsistent ownership interval.");
                    var intersection = Math.Max(0, h.End - Math.Max(h.Start, e.Start));
                    held += intersection;
                    if (h.Outcome == ActorAdmission.Accepted)
                        admitted += intersection;
                    else
                        refused += intersection;
                }
            }
            if (held > duration)
                throw new InvalidOperationException("Overlapping producer intervals.");
            wall += duration;
            offMin += e.OffMin;
            offMax += e.OffMax;
            // CPU totals give no order within this entry. Bound the intersection per
            // entry before summing so unrelated waits cannot overlap each other.
            overlapMin += Math.Max(0, held + e.OffMin - duration);
            overlapMax += Math.Min(held, e.OffMax);
            residualMin += Math.Max(0, duration - held - e.OffMax);
            residualMax += duration - Math.Max(held, e.OffMin);
        }
        return FormattableString.Invariant(
            $",{_busy.Count},{wall / 1000d:F3},{admitted / 1000d:F3},{refused / 1000d:F3},{(wall - admitted - refused) / 1000d:F3},{offMin / 1000d:F3},{offMax / 1000d:F3},{overlapMin / 1000d:F3},{overlapMax / 1000d:F3},{residualMin / 1000d:F3},{residualMax / 1000d:F3}"
        );
    }
}
