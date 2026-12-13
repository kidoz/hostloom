using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using HostLoom.Actors;

namespace HostLoom.Benchmarks;

internal static partial class Program
{
    private const int Capacity = 64;
    private const int Count = 1_000_000;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static readonly long Duration = Stopwatch.Frequency / 2;
    private static readonly int[] CutoffsUs = [1, 10, 25, 50, 75, 100, 150, 250, 1000];

    private readonly record struct Turn(int Id, long Entered);

    private sealed class Reader : IActor<int, int>
    {
        internal Turn[] Turns { get; } = new Turn[Count + 1];
        internal int Completed { get; private set; }

        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
        {
            Turns[Completed++] = new Turn(message, Stopwatch.GetTimestamp());
            return ValueTask.FromResult(message);
        }
    }

    [SuppressMessage("Globalization", "CA1303", Justification = "Invariant benchmark CSV header.")]
    public static async Task Main(string[] args)
    {
        if (
            args
            is not (
                ["control" or "profile" or "yield" or "isolation"]
                or ["control" or "profile", "ownership"]
            )
        )
            throw new ArgumentException(
                "Expected isolation, yield, or control or profile optionally followed by ownership.",
                nameof(args)
            );
        var ownership = args.Length == 2;
        if (ownership)
            Ownership.CheckClock();
        Console.WriteLine(
            FormattableString.Invariant(
                $"# {RuntimeInformation.OSDescription}, {RuntimeInformation.ProcessArchitecture}, {RuntimeInformation.FrameworkDescription}, CPUs={Environment.ProcessorCount}, server_gc={System.Runtime.GCSettings.IsServerGC}"
            )
        );
        if (args[0] == "isolation")
        {
            await RunIsolationAsync().ConfigureAwait(false);
            return;
        }
        const string header =
            "mode,trial,producers,scheduled,missed,offered,accepted,full,completed,elapsed_ms,offers_per_s,completed_per_s,full_pct,busy_pairs,max_busy_us,long_gaps,long_gap_us";
        if (args[0] == "yield")
        {
            Console.WriteLine(
                header
                    + ",yield_calls,delay_p50_us,delay_p99_us,delay_p999_us"
                    + string.Concat(
                        CutoffsUs.Select(us => FormattableString.Invariant($",within_{us}us"))
                    )
            );
            // Keep each pair adjacent. Reverse both orders on alternate trials.
            for (var trial = 0; trial <= 4; trial++)
            {
                var first = trial % 2 == 0 ? 1 : 8;
                foreach (var producers in new[] { first, 9 - first })
                {
                    var baselineFirst = producers == first;
                    await MeasureAsync(
                            baselineFirst ? "baseline" : "yield",
                            false,
                            trial,
                            producers
                        )
                        .ConfigureAwait(false);
                    await MeasureAsync(
                            baselineFirst ? "yield" : "baseline",
                            false,
                            trial,
                            producers
                        )
                        .ConfigureAwait(false);
                }
            }
            return;
        }
        Console.WriteLine(
            header
                + (
                    ownership
                        ? Ownership.Header
                        : ",gate_us,wake_us,yield_us,admission_samples,admission_p99_us,dequeue_p99_us,wakes,wake_p99_us,yields,yield_p99_us"
                )
        );
        for (var trial = 0; trial <= 6; trial++)
        {
            await MeasureAsync(args[0], ownership, trial, trial % 2 == 0 ? 1 : 8)
                .ConfigureAwait(false);
            await MeasureAsync(args[0], ownership, trial, trial % 2 == 0 ? 8 : 1)
                .ConfigureAwait(false);
        }
    }

    private static async Task MeasureAsync(string mode, bool ownership, int trial, int producers)
    {
        var reader = new Reader();
        var probe = new Probe(Count + 1);
        Probe.Current = probe;
        var study = ownership ? new Ownership(Count, producers) : null;
        var outcomes = new long[Count];
        var yieldAfterFull = mode == "yield";
        var yieldCalls = new int[producers];
        // Touch all recording buffers before the timed interval in both builds.
        Array.Fill(reader.Turns, new Turn(-2, 0));
        Array.Fill(probe.Timings, new Probe.Timing(-1, 0, 0));
        Array.Fill(outcomes, -2L);
        var system = new ActorSystem(1, Capacity, Bound);
        await using var lifetime = system.ConfigureAwait(false);
        var sender = system.Spawn<int, int>(() => reader).Ref;
        if (await sender.AskAsync(-1, Bound).ConfigureAwait(false) != -1)
            throw new InvalidOperationException("Unexpected warm-up reply.");

        long start = 0;
        using var barrier = new Barrier(
            producers,
            _ => start = Stopwatch.GetTimestamp() + Stopwatch.Frequency / 50
        );
        List<long> Produce(int index)
        {
            var calls = 0;
            study?.Prepare(index);
            var samples = Probe.PrepareProducer(Count / producers);
            if (!barrier.SignalAndWait(Bound))
                throw new TimeoutException("Producers did not reach the start barrier.");
            for (var id = index; id < Count; id += producers)
            {
                var due = start + id * Duration / Count;
                var expires = start + (id + 1) * Duration / Count;
                long now;
                do
                {
                    now = Stopwatch.GetTimestamp();
                } while (now < due);
                // As in the overload replay, leave expired arrivals unattempted.
                if (now >= expires)
                    continue;
                switch (sender.TryTell(id))
                {
                    case ActorAdmission.Accepted:
                        outcomes[id] = Stopwatch.GetTimestamp();
                        break;
                    case ActorAdmission.Full:
                        outcomes[id] = -1;
                        if (yieldAfterFull)
                        {
                            _ = Thread.Yield();
                            calls++;
                        }
                        break;
                    default:
                        throw new InvalidOperationException("Admission closed during replay.");
                }
            }
            yieldCalls[index] = calls;
            return samples;
        }

        var tasks = new Task<List<long>>[producers];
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
        var admissions = await Task.WhenAll(tasks).ConfigureAwait(false);
        await system.StopAsync().ConfigureAwait(false);
        var elapsed = Stopwatch.GetElapsedTime(start);
        var accepted = outcomes.Count(value => value > 0);
        var full = outcomes.Count(value => value == -1);
        var offered = accepted + full;
        var completed = reader.Completed - 1;
        var profile = mode == "profile";
        var calls = yieldCalls.Sum();
        if (
            accepted == 0
            || calls != (yieldAfterFull ? full : 0)
            || completed != accepted
            || reader.Turns[0].Id != -1
            || (study?.Recorded ?? probe.Recorded) != (profile ? reader.Completed : 0)
            || system.Snapshot != new ActorSnapshot(0, 0, 0, full, 0, 0, 0, 0)
        )
            throw new InvalidOperationException(
                $"Drain or probe counts disagree. {system.Snapshot}"
            );

        var busy = 0;
        var gaps = 0;
        long longest = 0,
            total = 0,
            gate = 0,
            wake = 0,
            yieldTicks = 0;
        for (var i = 1; i <= completed; i++)
        {
            var turn = reader.Turns[i];
            var acknowledged = outcomes[turn.Id];
            if (acknowledged <= 0)
                throw new InvalidOperationException("Duplicate or unadmitted message.");
            outcomes[turn.Id] = 0;
            var previous = reader.Turns[i - 1].Entered;
            if (i == 1 || acknowledged > previous)
                continue;
            study?.MarkBusy(i, previous, turn.Entered);
            busy++;
            var gap = turn.Entered - previous;
            longest = Math.Max(longest, gap);
            if (gap < Stopwatch.Frequency / 100_000)
                continue;
            gaps++;
            total += gap;
            if (!profile || ownership)
                continue;
            var timing = probe.Timings[i];
            if (
                timing.Gate < 0
                || timing.Wake < 0
                || timing.Yield < 0
                || timing.Gate + timing.Wake + timing.Yield > gap
            )
                throw new InvalidOperationException("Invalid timing attribution.");
            gate += timing.Gate;
            wake += timing.Wake;
            yieldTicks += timing.Yield;
        }

        var details = study?.Summarize(accepted, full, profile);
        if (trial == 0)
            return;
        var row = FormattableString.Invariant(
            $"{mode},{trial},{producers},{Count},{Count - offered},{offered},{accepted},{full},{completed},{elapsed.TotalMilliseconds:F4},{offered * 2},{completed / elapsed.TotalSeconds:F0},{100d * full / offered:F4},{busy},{Us(longest):F3},{gaps},{Us(total):F3}"
        );
        if (mode is "baseline" or "yield")
        {
            // After exact drain validation, reuse the outcome buffer and skip the priming ask.
            row += FormattableString.Invariant($",{calls}");
            row += EntryDelays(
                start,
                reader.Turns.AsSpan(1, completed),
                outcomes.AsSpan(0, completed)
            );
        }
        else if (ownership)
            row += details;
        else if (profile)
        {
            var timings = probe.Timings.Skip(1).Take(completed).ToArray();
            var sampled = admissions.SelectMany(a => a).ToArray();
            var wakes = timings.Where(t => t.Wake > 0).Select(t => t.Wake).ToArray();
            var yields = timings.Where(t => t.Yield > 0).Select(t => t.Yield).ToArray();
            row += FormattableString.Invariant(
                $",{Us(gate):F3},{Us(wake):F3},{Us(yieldTicks):F3},{sampled.Length},{P99(sampled):F3},{P99(timings.Select(t => t.Gate)):F3},{wakes.Length},{P99(wakes):F3},{yields.Length},{P99(yields):F3}"
            );
        }
        else
            row += ",,,,,,,,,,";
        Console.WriteLine(row);
    }

    private static string EntryDelays(long start, ReadOnlySpan<Turn> turns, Span<long> delays)
    {
        for (var i = 0; i < turns.Length; i++)
        {
            // Match the producer's schedule by ID, even when producers arrive out of order.
            var due = start + turns[i].Id * Duration / Count;
            delays[i] = turns[i].Entered - due;
            if (delays[i] < 0)
                throw new InvalidOperationException(
                    "Handler entered before the scheduled arrival."
                );
        }
        delays.Sort();
        var result = FormattableString.Invariant(
            $",{NearestRank(delays, 500):F3},{NearestRank(delays, 990):F3},{NearestRank(delays, 999):F3}"
        );
        // Use the unrounded ticks. Equality counts as on time, including duplicate delays.
        var within = 0;
        foreach (var us in CutoffsUs)
        {
            var limit = us * Stopwatch.Frequency / 1_000_000;
            while (within < delays.Length && delays[within] <= limit)
                within++;
            result += FormattableString.Invariant($",{within}");
        }
        return result;
    }

    private static double NearestRank(ReadOnlySpan<long> sorted, int perThousand) =>
        Us(sorted[(sorted.Length * perThousand - 1) / 1000]);

    private static double Us(long ticks) => ticks * 1_000_000d / Stopwatch.Frequency;

    private static double? P99(IEnumerable<long> values)
    {
        var sorted = values.Order().ToArray();
        return sorted.Length == 0 ? null : Us(sorted[(int)Math.Ceiling(sorted.Length * .99) - 1]);
    }
}
