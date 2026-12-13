using System.Diagnostics;
using System.Globalization;
using System.Runtime;
using HostLoom.Actors;

namespace HostLoom.Benchmarks;

/// <summary>One cold population per process. The matrix runner supplies the trial order.</summary>
internal static class ActorStartup
{
    private const int MaxActors = 10_000;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private sealed class Counter : IActor<int, int>
    {
        private int _items;

        public ValueTask<int> ReceiveAsync(int observed, CancellationToken stopping) =>
            ValueTask.FromResult(_items += observed);
    }

    internal static async Task RunAsync(string[] args)
    {
        if (
            args.Length != 3
            || !int.TryParse(args[1], CultureInfo.InvariantCulture, out var count)
            || count is < 0 or > MaxActors
            || !int.TryParse(args[2], CultureInfo.InvariantCulture, out var capacity)
            || capacity < 1
        )
            throw new ArgumentException(
                "Expected --actor-startup <actors 0..10000> <positive capacity>.",
                nameof(args)
            );

        var owners = new ActorHandle<int, int>[count];
        var start = Stopwatch.GetTimestamp();
        var system = new ActorSystem(MaxActors, capacity, Bound);
        var constructed = Stopwatch.GetTimestamp();
        await using var lifetime = system.ConfigureAwait(false);

        var spawning = Stopwatch.GetTimestamp();
        for (var i = 0; i < count; i++)
            owners[i] = system.Spawn<int, int>(static () => new Counter());
        var spawned = Stopwatch.GetTimestamp();

        // Spawn publishes a handle before its reader necessarily runs.
        double? firstReplyMs = null;
        if (count > 0)
        {
            var reply = await owners[^1].Ref.AskAsync(count, Bound).ConfigureAwait(false);
            firstReplyMs = Stopwatch.GetElapsedTime(spawned).TotalMilliseconds;
            if (reply != count)
                throw new InvalidOperationException("Incorrect first reply.");
        }

        // Exercise every other mailbox exactly once outside the timed interval.
        using var deadline = new CancellationTokenSource(Bound);
        for (var i = 0; i < count - 1; i++)
        {
            var reply = await owners[i]
                .Ref.AskAsync(i + 1, Bound, deadline.Token)
                .ConfigureAwait(false);
            if (reply != i + 1)
                throw new InvalidOperationException("Incorrect population probe reply.");
        }

        // The reply can beat EndTurn. Allow the last reader to park before measuring.
        await Task.Delay(TimeSpan.FromMilliseconds(100), deadline.Token).ConfigureAwait(false);
        var idle = new ActorSnapshot(count, 0, 0, 0, 0, 0, 0, 0);
        if (system.Snapshot != idle)
            throw new InvalidOperationException($"Population did not settle. {system.Snapshot}");

        var liveBytes = ActorBenchmarkMemory.LiveBytes();
        var workingSet = Environment.WorkingSet;
        await system.StopAsync(deadline.Token).ConfigureAwait(false);
        var drained = owners.Count(owner => owner.Completion.IsCompletedSuccessfully);
        if (drained != count || system.Snapshot != default)
            throw new InvalidOperationException($"Incomplete drain. {system.Snapshot}");

        var systemMs = Stopwatch.GetElapsedTime(start, constructed).TotalMilliseconds;
        var spawnMs = Stopwatch.GetElapsedTime(spawning, spawned).TotalMilliseconds;
        Console.WriteLine(
            FormattableString.Invariant(
                $"{Environment.ProcessId},{Environment.Version},{GCSettings.IsServerGC},{count},{capacity},{systemMs:F4},{spawnMs:F4},{firstReplyMs:F4},{liveBytes},{workingSet},{drained}"
            )
        );
    }
}
