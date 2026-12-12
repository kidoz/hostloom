using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Runtime.InteropServices;
using HostLoom.Actors;

namespace HostLoom.Benchmarks;

/// <summary>Hold the reader so each offer has a known admission outcome.</summary>
internal static class ActorTraceStorage
{
    private const int Capacity = 16_384;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private enum Parents
    {
        Disabled,
        Shared,
        Distinct,
    }

    private sealed class Reader : IActor<int, int>
    {
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int Completed { get; private set; }

        public async ValueTask<int> ReceiveAsync(int message, CancellationToken stopping)
        {
            if (message < 0)
            {
                Entered.SetResult();
                await Release.Task.WaitAsync(Bound, stopping).ConfigureAwait(false);
            }
            else if (message != Completed++)
                throw new InvalidOperationException("Unexpected delivery order.");
            return message;
        }
    }

    [SuppressMessage(
        "Globalization",
        "CA1303",
        Justification = "Benchmark output is an invariant CSV format."
    )]
    internal static async Task RunAsync()
    {
        Console.WriteLine(
            FormattableString.Invariant(
                $"# {RuntimeInformation.OSDescription}, {RuntimeInformation.ProcessArchitecture}, {RuntimeInformation.FrameworkDescription}, CPUs={Environment.ProcessorCount}, server_gc={System.Runtime.GCSettings.IsServerGC}"
            )
        );
        Console.WriteLine(
            "parents,trial,capacity,queued_B_per_offer,refused_B_per_offer,waiting_B_per_offer,full_retained_B_per_slot,waiting_retained_B_per_slot,completed,sampled"
        );
        // Keep the same producer population alive across every memory reading.
        var parents = new Activity[2 * Capacity];
        var previous = Activity.Current;
        try
        {
            for (var i = 0; i < parents.Length; i++)
            {
                Activity.Current = null;
                var parent = new Activity("catalog producer");
                parents[i] = parent;
                parent.SetIdFormat(ActivityIdFormat.W3C).Start();
                _ = parent.Context;
            }
            Activity.Current = null;
            var modes = Enum.GetValues<Parents>();
            for (var trial = 0; trial <= 6; trial++)
            for (var i = 0; i < modes.Length; i++)
                await MeasureAsync(parents, modes[(i + trial) % modes.Length], trial)
                    .ConfigureAwait(false);
        }
        finally
        {
            foreach (var parent in parents)
                parent?.Dispose();
            Activity.Current = previous;
        }
    }

    private static long LiveBytes()
    {
        GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
        GC.WaitForPendingFinalizers();
        GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
        var heap = GC.GetGCMemoryInfo(GCKind.FullBlocking);
        return heap.HeapSizeBytes - heap.FragmentedBytes;
    }

    private static async Task MeasureAsync(Activity[] parents, Parents mode, int trial)
    {
        var reader = new Reader();
        var system = new ActorSystem(1, Capacity, Bound);
        await using var lifetime = system.ConfigureAwait(false);
        var owner = system.Spawn<int, int>(() => reader);
        var sender = owner.Ref;
        var waiting = new Task<ActorAdmission>[Capacity];
        var samples = 0;
        var invalid = false;
        Activity Parent(int index) => parents[mode == Parents.Shared ? 0 : index];
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "HostLoom.Actors",
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
            {
                invalid |= samples >= parents.Length || options.Parent != Parent(samples).Context;
                samples++;
                return ActivitySamplingResult.None;
            },
        };
        if (sender.TryTell(-1) != ActorAdmission.Accepted)
            throw new InvalidOperationException("Reader could not start.");
        await reader.Entered.Task.WaitAsync(Bound).ConfigureAwait(false);
        long queued = 0,
            refused = 0,
            parked = 0,
            fullBytes,
            waitingBytes;
        try
        {
            if (mode != Parents.Disabled)
                ActivitySource.AddActivityListener(listener);
            // Only the synchronous offer runs between thread-local allocation reads.
            // Switching the ambient parent and draining the reader are outside them.
            var empty = LiveBytes();
            for (var i = 0; i < Capacity; i++)
            {
                Activity.Current = Parent(i);
                var before = GC.GetAllocatedBytesForCurrentThread();
                var result = sender.TryTell(i);
                queued += GC.GetAllocatedBytesForCurrentThread() - before;
                if (result != ActorAdmission.Accepted)
                    throw new InvalidOperationException("Premature refusal.");
            }
            Activity.Current = null;
            var full = LiveBytes();
            fullBytes = full - empty;
            for (var i = 0; i < Capacity; i++)
            {
                Activity.Current = Parent(i);
                var before = GC.GetAllocatedBytesForCurrentThread();
                var result = sender.TryTell(i);
                refused += GC.GetAllocatedBytesForCurrentThread() - before;
                if (result != ActorAdmission.Full)
                    throw new InvalidOperationException("Full mailbox accepted an offer.");
            }
            for (var i = 0; i < Capacity; i++)
            {
                Activity.Current = Parent(Capacity + i);
                var before = GC.GetAllocatedBytesForCurrentThread();
                var result = sender.TellAsync(Capacity + i);
                parked += GC.GetAllocatedBytesForCurrentThread() - before;
                if (result.IsCompleted)
                    throw new InvalidOperationException("Waiting tell did not wait.");
                waiting[i] = result.AsTask();
            }
            Activity.Current = null;
            waitingBytes = LiveBytes() - full;
        }
        finally
        {
            Activity.Current = null;
            reader.Release.TrySetResult();
        }
        var admissions = await Task.WhenAll(waiting).WaitAsync(Bound).ConfigureAwait(false);
        await owner.StopAsync().WaitAsync(Bound).ConfigureAwait(false);
        if (
            invalid
            || admissions.Any(result => result != ActorAdmission.Accepted)
            || reader.Completed != Capacity * 2
            || system.Snapshot.Full != Capacity
            || samples != (mode == Parents.Disabled ? 0 : reader.Completed)
        )
            throw new InvalidOperationException("Admission, completion or trace mismatch.");
        if (trial > 0)
            Console.WriteLine(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"{mode},{trial},{Capacity},{(double)queued / Capacity:F2},{(double)refused / Capacity:F2},{(double)parked / Capacity:F2},{(double)fullBytes / Capacity:F2},{(double)waitingBytes / Capacity:F2},{reader.Completed},{samples}"
                )
            );
    }
}
