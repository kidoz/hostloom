using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using HostLoom.Actors;

namespace HostLoom.Benchmarks;

/// <summary>Unpaced producers. Only work observed by a drained actor counts as completed.</summary>
internal static class ActorTell
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Duration = TimeSpan.FromMilliseconds(500);
    private static readonly int[] Capacities = [1, 64, 1024];
    private static readonly int[] Counts = [1, 8];

    private sealed class Counter : IActor<int, int>
    {
        internal long Completed { get; private set; }
        internal long Sum { get; private set; }

        public ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
        {
            if (message != 0)
            {
                Completed++;
                Sum += message;
            }
            return ValueTask.FromResult(message);
        }
    }

    private sealed class Producer(int index, int producers, IActorRef<int, int>[] senders)
    {
        internal (long Count, long Sum)[] Accepted { get; } = new (long, long)[senders.Length];
        internal int Offered { get; private set; }
        internal int Full { get; private set; }
        internal int Stopped { get; private set; }

        internal void Send(long started)
        {
            // Check the deadline in batches to keep clock reads off the per-send path.
            while (Stopwatch.GetElapsedTime(started) < Duration)
            {
                for (var i = 0; i < 64; i++)
                {
                    var owner = (Offered + index) % senders.Length;
                    var message = Offered * producers + index + 1;
                    Offered++;
                    switch (senders[owner].TryTell(message))
                    {
                        case ActorAdmission.Accepted:
                            Accepted[owner].Count++;
                            Accepted[owner].Sum += message;
                            break;
                        case ActorAdmission.Full:
                            Full++;
                            break;
                        case ActorAdmission.Stopped:
                            Stopped++;
                            break;
                    }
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
            "trial,actors,producers,capacity,offered,accepted,full,stopped,completed,producer_ms,drain_ms,elapsed_ms,offers_per_s,completed_per_s,full_pct,allocated_bytes,bytes_per_offer,bytes_per_completion"
        );
        var cases = (
            from capacity in Capacities
            from producers in Counts
            from actors in Counts
            select (actors, producers, capacity)
        ).ToArray();
        // Round zero warms the same send, refusal, receive and shutdown paths.
        for (var trial = 0; trial <= 6; trial++)
        for (var i = 0; i < cases.Length; i++)
        {
            var (actors, producers, capacity) = cases[(i + 5 * trial) % cases.Length];
            await MeasureAsync(trial, actors, producers, capacity).ConfigureAwait(false);
        }
    }

    private static async Task MeasureAsync(int trial, int actors, int producers, int capacity)
    {
        var system = new ActorSystem(actors, capacity, Bound);
        await using var lifetime = system.ConfigureAwait(false);
        var counters = new Counter[actors];
        var senders = new IActorRef<int, int>[actors];
        for (var i = 0; i < actors; i++)
        {
            var counter = new Counter();
            counters[i] = counter;
            senders[i] = system.Spawn<int, int>(() => counter).Ref;
            if (await senders[i].AskAsync(0, Bound).ConfigureAwait(false) != 0)
                throw new InvalidOperationException("Unexpected warm-up reply.");
        }

        long started = 0,
            before = 0;
        using var start = new Barrier(
            producers + 1,
            _ =>
            {
                before = GC.GetTotalAllocatedBytes(precise: true);
                started = Stopwatch.GetTimestamp();
            }
        );
        void WaitForStart()
        {
            if (!start.SignalAndWait(Bound))
                throw new TimeoutException("Producers did not reach the start barrier.");
        }

        // Dedicated producers leave the thread pool available for actor readers.
        var workers = new Producer[producers];
        var tasks = new Task[producers];
        for (var i = 0; i < producers; i++)
        {
            var worker = new Producer(i, producers, senders);
            workers[i] = worker;
            tasks[i] = Task.Factory.StartNew(
                () =>
                {
                    WaitForStart();
                    worker.Send(started);
                },
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default
            );
        }

        var finished = Task.WhenAll(tasks);
        WaitForStart();
        await finished.ConfigureAwait(false);
        var sent = Stopwatch.GetTimestamp();
        await system.StopAsync().ConfigureAwait(false);
        var ended = Stopwatch.GetTimestamp();
        var allocated = GC.GetTotalAllocatedBytes(precise: true) - before;

        long accepted = 0;
        for (var i = 0; i < actors; i++)
        {
            var count = workers.Sum(w => w.Accepted[i].Count);
            var sum = workers.Sum(w => w.Accepted[i].Sum);
            if (counters[i].Completed != count || counters[i].Sum != sum)
                throw new InvalidOperationException(
                    $"Actor {i} did not process its admitted messages."
                );
            accepted += count;
        }
        var offered = workers.Sum(w => w.Offered);
        var full = workers.Sum(w => w.Full);
        var stopped = workers.Sum(w => w.Stopped);
        var completed = counters.Sum(c => c.Completed);
        if (
            workers.Any(w => w.Offered == 0)
            || accepted == 0
            || accepted + full != offered
            || stopped != 0
            || system.Snapshot != new ActorSnapshot(0, 0, 0, full, 0, 0, 0, 0)
        )
            throw new InvalidOperationException(
                $"Invalid trial {trial}. Offered={offered}, accepted={accepted}, full={full}, stopped={stopped}. {system.Snapshot}"
            );
        if (trial == 0)
            return;

        var sending = Stopwatch.GetElapsedTime(started, sent);
        var drain = Stopwatch.GetElapsedTime(sent, ended);
        var elapsed = Stopwatch.GetElapsedTime(started, ended);
        Console.WriteLine(
            FormattableString.Invariant(
                $"{trial},{actors},{producers},{capacity},{offered},{accepted},{full},{stopped},{completed},{sending.TotalMilliseconds:F4},{drain.TotalMilliseconds:F4},{elapsed.TotalMilliseconds:F4},{offered / sending.TotalSeconds:F0},{completed / elapsed.TotalSeconds:F0},{100d * full / offered:F3},{allocated},{(double)allocated / offered:F4},{(double)allocated / completed:F4}"
            )
        );
    }
}
