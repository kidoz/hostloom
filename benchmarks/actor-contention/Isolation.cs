using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using HostLoom.Actors;

namespace HostLoom.Benchmarks;

internal static partial class Program
{
    private const int LowCount = 5_000;
    private const int BurstCount = 500_000;
    private const int BurstProducers = 8;
    private static readonly long PhaseTicks = Stopwatch.Frequency / 4;

    private sealed class IsolationActor(int count, bool slow) : IActor<int, int>
    {
        internal long[] Entered { get; } = new long[count];
        internal long WaitStart { get; private set; }
        internal long WaitEnd { get; private set; }

        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
        {
            if (message == -1)
                return ValueTask.FromResult(message);
            if (Entered[message] != 0)
                throw new InvalidOperationException("Duplicate delivery.");
            Entered[message] = Stopwatch.GetTimestamp();
            if (slow && WaitStart == 0)
                return DelayFirstAsync(message, stopping);
            return ValueTask.FromResult(message);
        }

        private async ValueTask<int> DelayFirstAsync(int message, CancellationToken stopping)
        {
            WaitStart = Stopwatch.GetTimestamp();
            await Task.Delay(TimeSpan.FromMilliseconds(50), stopping).ConfigureAwait(false);
            WaitEnd = Stopwatch.GetTimestamp();
            return message;
        }
    }

    [SuppressMessage("Globalization", "CA1303", Justification = "Invariant benchmark CSV header.")]
    private static async Task RunIsolationAsync()
    {
        Console.WriteLine(
            "trial,scenario,actor,phase,scheduled,missed,full,accepted,completed,p50_us,p99_us,within_50us,within_100us,within_1000us,wait_start_us,wait_us,low_entries_in_wait"
        );
        // Warm each shape once. Balance all six orders within every measured process.
        string[][] orders =
        [
            ["alone", "burst", "slow"],
            ["alone", "slow", "burst"],
            ["burst", "alone", "slow"],
            ["slow", "burst", "alone"],
            ["alone", "burst", "slow"],
            ["slow", "alone", "burst"],
            ["burst", "slow", "alone"],
        ];
        for (var trial = 0; trial < orders.Length; trial++)
            foreach (var scenario in orders[trial])
                await ReplayIsolationAsync(trial, scenario).ConfigureAwait(false);
    }

    private static async Task ReplayIsolationAsync(int trial, string scenario)
    {
        var system = new ActorSystem(2, Capacity, Bound);
        await using var lifetime = system.ConfigureAwait(false);
        var low = new IsolationActor(3 * LowCount, false);
        var busy = new IsolationActor(BurstCount, scenario == "slow");
        var lowRef = system.Spawn<int, int>(() => low).Ref;
        var busyRef = scenario == "alone" ? null : system.Spawn<int, int>(() => busy).Ref;
        if (
            await lowRef.AskAsync(-1, Bound).ConfigureAwait(false) != -1
            || (
                busyRef is not null && await busyRef.AskAsync(-1, Bound).ConfigureAwait(false) != -1
            )
        )
            throw new InvalidOperationException("Unexpected priming reply.");

        // One writer per ID. Zero is missed, 1 accepted and -1 refused.
        var lowOffers = new sbyte[low.Entered.Length];
        var busyOffers = new sbyte[busy.Entered.Length];
        Array.Clear(lowOffers);
        Array.Clear(busyOffers);
        Array.Clear(low.Entered);
        Array.Clear(busy.Entered);
        var threads = busyRef is null ? 1 : 1 + BurstProducers;
        long start = 0;
        using var barrier = new Barrier(
            threads,
            _ => start = Stopwatch.GetTimestamp() + Stopwatch.Frequency / 50
        );
        void Produce(int index)
        {
            if (!barrier.SignalAndWait(Bound))
                throw new TimeoutException("Producer start timed out.");
            var burst = index != 0;
            var sender = burst ? busyRef! : lowRef;
            var offers = burst ? busyOffers : lowOffers;
            var perPhase = burst ? BurstCount : LowCount;
            var origin = burst ? start + PhaseTicks : start;
            if (burst)
            {
                // Park burst threads during the first phase. Skip expired IDs on late wake-up.
                var remaining = Stopwatch.GetElapsedTime(Stopwatch.GetTimestamp(), origin);
                if (remaining > TimeSpan.FromMilliseconds(1))
                    Thread.Sleep(remaining - TimeSpan.FromMilliseconds(1));
            }
            for (
                var id = burst ? index - 1 : 0;
                id < offers.Length;
                id += burst ? BurstProducers : 1
            )
            {
                var due = origin + id * PhaseTicks / perPhase;
                var expires = origin + (id + 1) * PhaseTicks / perPhase;
                long now;
                do
                {
                    now = Stopwatch.GetTimestamp();
                } while (now < due);
                if (now >= expires)
                    continue;
                offers[id] = sender.TryTell(id) switch
                {
                    ActorAdmission.Accepted => 1,
                    ActorAdmission.Full => -1,
                    _ => throw new InvalidOperationException("Unexpected admission closure."),
                };
            }
        }

        var tasks = new Task[threads];
        for (var i = 0; i < threads; i++)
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
        var full = lowOffers.Count(x => x == -1) + busyOffers.Count(x => x == -1);
        if (system.Snapshot != new ActorSnapshot(0, 0, 0, full, 0, 0, 0, 0))
            throw new InvalidOperationException($"Unexpected stopped system: {system.Snapshot}");
        if (
            scenario == "slow"
            && (busy.WaitStart < start + PhaseTicks || busy.WaitEnd <= busy.WaitStart)
        )
            throw new InvalidOperationException("Missing asynchronous turn.");

        void Report(
            string actor,
            string phase,
            int offset,
            int count,
            long origin,
            sbyte[] offers,
            long[] entries
        )
        {
            var accepted = offers.AsSpan(offset, count).Count((sbyte)1);
            var refused = 0;
            var delays = new long[count];
            var completed = 0;
            for (var i = 0; i < count; i++)
            {
                var id = offset + i;
                if ((offers[id] == 1) != (entries[id] != 0))
                    throw new InvalidOperationException("Admission and delivery disagree.");
                if (offers[id] == -1)
                    refused++;
                if (offers[id] != 1)
                    continue;
                var delay = entries[id] - (origin + id * PhaseTicks / count);
                if (delay < 0)
                    throw new InvalidOperationException("Delivery before scheduled arrival.");
                delays[completed++] = delay;
            }
            if (trial == 0)
                return;
            Array.Sort(delays, 0, completed);
            int Within(int us)
            {
                var limit = us * Stopwatch.Frequency / 1_000_000;
                var i = 0;
                while (i < completed && delays[i] <= limit)
                    i++;
                return i;
            }
            double? Percentile(int rank) =>
                completed == 0 ? null : NearestRank(delays.AsSpan(0, completed), rank);
            var row = FormattableString.Invariant(
                $"{trial},{scenario},{actor},{phase},{count},{count - accepted - refused},{refused},{accepted},{completed},{Percentile(500):F3},{Percentile(990):F3},{Within(50)},{Within(100)},{Within(1000)}"
            );
            if (actor == "busy" && scenario == "slow")
            {
                var progress = low.Entered.Count(t => t >= busy.WaitStart && t < busy.WaitEnd);
                row += FormattableString.Invariant(
                    $",{Us(busy.WaitStart - origin):F3},{Us(busy.WaitEnd - busy.WaitStart):F3},{progress}"
                );
            }
            else
                row += ",,,";
            Console.WriteLine(row);
        }
        Report("low", "before", 0, LowCount, start, lowOffers, low.Entered);
        Report("low", "during", LowCount, LowCount, start, lowOffers, low.Entered);
        Report("low", "after", 2 * LowCount, LowCount, start, lowOffers, low.Entered);
        if (busyRef is not null)
            Report("busy", "during", 0, BurstCount, start + PhaseTicks, busyOffers, busy.Entered);
    }
}
