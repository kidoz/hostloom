using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Runtime.InteropServices;
using HostLoom.Actors;

namespace HostLoom.Benchmarks;

/// <summary>One mailbox, one common arrival clock and an uninterrupted return to low load.</summary>
internal static class ActorOverload
{
    private const int Capacity = 64;
    private const int RecoveryCount = 100;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static readonly int[] Rates =
    [
        20_000,
        100_000,
        500_000,
        1_000_000,
        2_000_000,
        4_000_000,
        20_000,
    ];
    private static readonly long PhaseTicks = Stopwatch.Frequency / 4;
    private static readonly int Total = Rates.Sum() / 4;

    private readonly record struct Turn(int Id, long Finished, double DelayUs);

    private sealed class Reader : IActor<int, int>
    {
        private int _id;
        internal Turn[] Turns { get; } = new Turn[Total + 1];
        internal int Received { get; private set; }
        internal int Recorded { get; private set; }

        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
        {
            _id = message;
            Received++;
            return ValueTask.FromResult(message);
        }

        // The kernel publishes queue delay synchronously after each handler, before the next turn.
        internal void Record(double seconds) =>
            Turns[Recorded++] = new Turn(_id, Stopwatch.GetTimestamp(), seconds * 1_000_000);
    }

    private sealed class Phase
    {
        internal int Accepted;
        internal int Full;
        internal int BusyPairs;
        internal long LongestGap;
        internal readonly List<double> Delays = [];

        internal double? Percentile(double fraction) =>
            Delays.Count == 0 ? null : Delays[(int)Math.Ceiling(Delays.Count * fraction) - 1];
    }

    [SuppressMessage("Globalization", "CA1303", Justification = "Invariant benchmark CSV header.")]
    internal static async Task RunAsync()
    {
        Console.WriteLine(
            FormattableString.Invariant(
                $"# {RuntimeInformation.OSDescription}, {RuntimeInformation.ProcessArchitecture}, {RuntimeInformation.FrameworkDescription}, CPUs={Environment.ProcessorCount}, server_gc={System.Runtime.GCSettings.IsServerGC}"
            )
        );
        Console.WriteLine(
            "trial,producers,capacity,phase,target_per_s,scheduled,missed,offered,accepted,full,completed,completed_per_s,queue_p50_us,queue_p99_us,busy_pairs,max_busy_gap_us,tail,backlog_ms,recovery_ms"
        );
        for (var trial = 0; trial <= 4; trial++)
        {
            await MeasureAsync(trial, trial % 2 == 0 ? 1 : 8).ConfigureAwait(false);
            await MeasureAsync(trial, trial % 2 == 0 ? 8 : 1).ConfigureAwait(false);
        }
    }

    private static async Task MeasureAsync(int trial, int producers)
    {
        var reader = new Reader();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, owner) =>
        {
            if (
                instrument.Meter.Name == "HostLoom.Actors"
                && instrument.Name == "hostloom.actors.queue_delay"
            )
                owner.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<double>((_, seconds, _, _) => reader.Record(seconds));
        listener.Start();
        var system = new ActorSystem(1, Capacity, Bound);
        await using var lifetime = system.ConfigureAwait(false);
        var sender = system.Spawn<int, int>(() => reader).Ref;
        if (await sender.AskAsync(-1, Bound).ConfigureAwait(false) != -1)
            throw new InvalidOperationException("Unexpected warm-up reply.");

        // One result per scheduled ID. Zero is missed, -1 is full, positive is the return timestamp.
        var outcomes = new long[Total];
        long start = 0;
        using var barrier = new Barrier(
            producers,
            _ => start = Stopwatch.GetTimestamp() + Stopwatch.Frequency / 50
        );
        void Produce(int index)
        {
            if (!barrier.SignalAndWait(Bound))
                throw new TimeoutException("Producers did not reach the start barrier.");
            var offset = 0;
            var phaseStart = start;
            foreach (var rate in Rates)
            {
                var count = rate / 4;
                for (var i = index; i < count; i += producers)
                {
                    var due = phaseStart + i * PhaseTicks / count;
                    var expires = phaseStart + (i + 1) * PhaseTicks / count;
                    long now;
                    do
                    {
                        now = Stopwatch.GetTimestamp();
                    } while (now < due);
                    // Never replay missed arrivals as a burst.
                    if (now >= expires)
                        continue;
                    var id = offset + i;
                    outcomes[id] = sender.TryTell(id) switch
                    {
                        ActorAdmission.Accepted => Stopwatch.GetTimestamp(),
                        ActorAdmission.Full => -1,
                        _ => throw new InvalidOperationException("Admission closed during replay."),
                    };
                }
                offset += count;
                phaseStart += PhaseTicks;
            }
        }

        var tasks = new Task[producers];
        for (var i = 0; i < tasks.Length; i++)
        {
            var index = i;
            tasks[i] = Task.Factory.StartNew(
                () => Produce(index),
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default
            );
        }
        await Task.WhenAll(tasks).ConfigureAwait(false);
        await system.StopAsync().ConfigureAwait(false);
        Report(trial, producers, start, outcomes, reader, system.Snapshot);
    }

    private static void Report(
        int trial,
        int producers,
        long start,
        long[] outcomes,
        Reader reader,
        ActorSnapshot snapshot
    )
    {
        var phases = Rates.Select(_ => new Phase()).ToArray();
        var offset = 0;
        for (var p = 0; p < phases.Length; p++)
        {
            var end = offset + Rates[p] / 4;
            for (; offset < end; offset++)
            {
                if (outcomes[offset] > 0)
                    phases[p].Accepted++;
                else if (outcomes[offset] == -1)
                    phases[p].Full++;
            }
        }
        var accepted = phases.Sum(p => p.Accepted);
        var full = phases.Sum(p => p.Full);
        if (
            reader.Received != accepted + 1
            || reader.Recorded != reader.Received
            || reader.Turns[0].Id != -1
            || snapshot != new ActorSnapshot(0, 0, 0, full, 0, 0, 0, 0)
        )
            throw new InvalidOperationException($"Drain or timing counts disagree. {snapshot}");

        var recoveryStart = start + (phases.Length - 1) * PhaseTicks;
        var recovery = new long[Rates[^1] / 4];
        var firstRecoveryId = Total - recovery.Length;
        var cleared = recoveryStart;
        var tail = 0;
        for (var i = 1; i < reader.Recorded; i++)
        {
            var turn = reader.Turns[i];
            var acknowledged = outcomes[turn.Id];
            if (acknowledged <= 0)
                throw new InvalidOperationException("Duplicate or unadmitted message.");
            outcomes[turn.Id] = 0;
            if (turn.Id < firstRecoveryId)
                cleared = Math.Max(cleared, turn.Finished);
            else
                recovery[turn.Id - firstRecoveryId] = turn.Finished;

            // Throughput follows the completion clock even when an offer crossed a phase boundary.
            var p = (int)((turn.Finished - start) / PhaseTicks);
            if (p >= phases.Length)
            {
                tail++;
                continue;
            }
            var phase = phases[p];
            phase.Delays.Add(turn.DelayUs);
            var previous = reader.Turns[i - 1].Finished;
            if (i > 1 && acknowledged <= previous)
            {
                phase.BusyPairs++;
                phase.LongestGap = Math.Max(phase.LongestGap, turn.Finished - previous);
            }
        }

        if (trial == 0)
            return;
        for (var p = 0; p < phases.Length; p++)
        {
            var phase = phases[p];
            phase.Delays.Sort();
            var scheduled = Rates[p] / 4;
            var offered = phase.Accepted + phase.Full;
            var done = phase.Delays.Count;
            double? gap =
                phase.BusyPairs == 0 ? null : phase.LongestGap * 1_000_000d / Stopwatch.Frequency;
            var last = p == phases.Length - 1;
            double? backlog = last ? Milliseconds(cleared - recoveryStart) : null;
            var recovered = last ? RecoveryTime(recovery, recoveryStart, cleared) : null;
            Console.WriteLine(
                FormattableString.Invariant(
                    $"{trial},{producers},{Capacity},{p + 1},{Rates[p]},{scheduled},{scheduled - offered},{offered},{phase.Accepted},{phase.Full},{done},{done * 4},{phase.Percentile(.50):F2},{phase.Percentile(.99):F2},{phase.BusyPairs},{gap:F2},{(last ? tail : null)},{backlog:F4},{recovered:F4}"
                )
            );
        }
    }

    private static double Milliseconds(long ticks) => ticks * 1000d / Stopwatch.Frequency;

    private static double? RecoveryTime(long[] finished, long start, long cleared)
    {
        var consecutive = 0;
        long latest = 0;
        for (var i = 0; i < finished.Length; i++)
        {
            var due = start + i * PhaseTicks / finished.Length;
            if (due < cleared || finished[i] == 0 || finished[i] - due > Stopwatch.Frequency / 1000)
            {
                consecutive = 0;
                continue;
            }
            latest = Math.Max(latest, finished[i]);
            if (++consecutive == RecoveryCount)
                return Milliseconds(latest - start);
        }
        return null;
    }
}
