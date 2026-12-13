using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using HostLoom.Actors;

namespace HostLoom.Benchmarks;

/// <summary>Closed-loop callers with at most one outstanding ask each.</summary>
internal static class ActorAsk
{
    private const int Offers = 262_144;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    private readonly record struct Reply(int Message, int Owner);

    private sealed class Counter(int owner) : IActor<int, Reply>
    {
        internal int Received { get; private set; }

        public ValueTask<Reply> ReceiveAsync(int message, CancellationToken stopping)
        {
            Received++;
            return ValueTask.FromResult(new Reply(message, owner));
        }
    }

    private sealed class Caller(int attempts)
    {
        internal long[] Samples { get; } = new long[attempts];
        internal int Replies { get; private set; }
        internal int Full { get; private set; }
        internal int Stopped { get; private set; }
        internal int Timeouts { get; private set; }
        internal int Faults { get; private set; }

        internal async Task RunAsync(int index, IActorRef<int, Reply>[] senders, Task start)
        {
            await start.ConfigureAwait(false);
            for (var i = 0; i < Samples.Length; i++)
            {
                var owner = (i + index) % senders.Length;
                var message = index * Samples.Length + i + 1;
                var sender = senders[owner];
                var sent = Stopwatch.GetTimestamp();
                try
                {
                    var reply = await sender.AskAsync(message, Bound).ConfigureAwait(false);
                    Samples[Replies++] = Stopwatch.GetTimestamp() - sent;
                    if (reply != new Reply(message, owner))
                        throw new InvalidOperationException("The reply did not match the request.");
                }
                catch (ActorAdmissionException error) when (error.Reason == ActorAdmission.Full)
                {
                    Full++;
                }
                catch (ActorAdmissionException error) when (error.Reason == ActorAdmission.Stopped)
                {
                    Stopped++;
                }
                catch (TimeoutException)
                {
                    Timeouts++;
                }
                catch (ActorFaultException)
                {
                    Faults++;
                }
            }
        }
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
            "trial,actors,callers,capacity,offered,replies,full,stopped,timeouts,faults,elapsed_ms,replies_per_s,p50_us,p95_us,p99_us,allocated_bytes,bytes_per_offer,bytes_per_reply"
        );

        (int Actors, int Callers, int Capacity)[] cases =
        [
            (1, 1, 64),
            (8, 1, 64),
            (1, 8, 64),
            (8, 8, 64),
            (1, 32, 64),
            (8, 32, 64),
            (1, 32, 1),
            (8, 32, 1),
        ];
        // Warm every case, then rotate the order across measured rounds.
        for (var trial = 0; trial <= 8; trial++)
        for (var i = 0; i < cases.Length; i++)
        {
            var (actors, callers, capacity) = cases[(i + trial) % cases.Length];
            await MeasureAsync(trial, actors, callers, capacity).ConfigureAwait(false);
        }
    }

    private static async Task MeasureAsync(int trial, int actors, int callers, int capacity)
    {
        var system = new ActorSystem(actors, capacity, Bound);
        await using var lifetime = system.ConfigureAwait(false);
        var counters = new Counter[actors];
        var senders = new IActorRef<int, Reply>[actors];
        for (var i = 0; i < actors; i++)
        {
            var counter = new Counter(i);
            counters[i] = counter;
            senders[i] = system.Spawn<int, Reply>(() => counter).Ref;
            if (await senders[i].AskAsync(0, Bound).ConfigureAwait(false) != new Reply(0, i))
                throw new InvalidOperationException("Unexpected warm-up reply.");
        }

        // Allocate storage and park every caller before opening the measured interval.
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var workers = new Caller[callers];
        var tasks = new Task[callers];
        for (var i = 0; i < callers; i++)
        {
            workers[i] = new Caller(Offers / callers);
            tasks[i] = workers[i].RunAsync(i, senders, start.Task);
        }

        var finished = Task.WhenAll(tasks);
        var before = GC.GetTotalAllocatedBytes(precise: true);
        var started = Stopwatch.GetTimestamp();
        start.SetResult();
        await finished.ConfigureAwait(false);
        var elapsed = Stopwatch.GetElapsedTime(started);
        var allocated = GC.GetTotalAllocatedBytes(precise: true) - before;

        await system.StopAsync().ConfigureAwait(false);
        var full = workers.Sum(w => w.Full);
        var stopped = workers.Sum(w => w.Stopped);
        var timeouts = workers.Sum(w => w.Timeouts);
        var faults = workers.Sum(w => w.Faults);
        var samples = workers.SelectMany(w => w.Samples.Take(w.Replies)).Order().ToArray();
        var replies = samples.Length;
        if (
            replies == 0
            || replies + full != Offers
            || stopped + timeouts + faults != 0
            || (capacity >= callers && full != 0)
            || counters.Sum(counter => counter.Received) != replies + actors
            || system.Snapshot != new ActorSnapshot(0, 0, 0, full, 0, 0, 0, 0)
        )
            throw new InvalidOperationException(
                $"Invalid trial {trial} ({actors} actors, {callers} callers, capacity {capacity}). Replies={replies}, full={full}, stopped={stopped}, timeouts={timeouts}, faults={faults}. {system.Snapshot}"
            );
        if (trial == 0)
            return;

        double Micros(double fraction) =>
            samples[(int)Math.Ceiling(replies * fraction) - 1] * 1_000_000d / Stopwatch.Frequency;
        Console.WriteLine(
            FormattableString.Invariant(
                $"{trial},{actors},{callers},{capacity},{Offers},{replies},{full},{stopped},{timeouts},{faults},{elapsed.TotalMilliseconds:F3},{replies / elapsed.TotalSeconds:F0},{Micros(.50):F3},{Micros(.95):F3},{Micros(.99):F3},{allocated},{(double)allocated / Offers:F2},{(double)allocated / replies:F2}"
            )
        );
    }
}
