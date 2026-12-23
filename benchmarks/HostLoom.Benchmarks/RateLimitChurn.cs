using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using HostLoom.RateLimiting;

namespace HostLoom.Benchmarks;

// Individual acquisition latencies, including partition prefixing and lease construction.
internal static class RateLimitChurn
{
    private const int Size = 50_000;
    private const int Attempts = 100_000;

    private sealed class Clock : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = DateTimeOffset.UnixEpoch;

        public override DateTimeOffset GetUtcNow() => Now;
    }

    [SuppressMessage("Globalization", "CA1303", Justification = "Invariant benchmark CSV header.")]
    public static async Task RunAsync()
    {
        await Console
            .Error.WriteLineAsync(
                $"{RuntimeInformation.FrameworkDescription}, {RuntimeInformation.RuntimeIdentifier}, server GC: {System.Runtime.GCSettings.IsServerGC}"
            )
            .ConfigureAwait(false);
        var keys = Enumerable.Range(0, Size + Attempts).Select(i => $"order-{i:D6}").ToArray();
        Console.WriteLine("trial,workload,capped,admitted,refused,resident,bytes/op,p95_ns,p99_ns");
        for (var trial = 0; trial <= 5; trial++)
        {
            foreach (var rolling in new[] { false, true })
            {
                await MeasureAsync(keys, trial, rolling, capped: trial % 2 == 0)
                    .ConfigureAwait(false);
                await MeasureAsync(keys, trial, rolling, capped: trial % 2 != 0)
                    .ConfigureAwait(false);
            }
        }
    }

    private static async Task MeasureAsync(string[] keys, int trial, bool rolling, bool capped)
    {
        var clock = new Clock();
        var store = capped
            ? new InMemoryRateLimitStore(Size, clock)
            : new InMemoryRateLimitStore(clock);
        var options = new RateLimitingOptions { Namespace = "catalog" };
        // One spent permit expires after two periods. At 2 ms/key, exactly one
        // old key expires before each new one once the first Size are resident.
        options.TokenBucket.ReplenishmentPeriod = TimeSpan.FromMilliseconds(Size);
        using var limiter = new DistributedRateLimiter(options, "orders", store, clock);
        var step = rolling ? TimeSpan.FromMilliseconds(2) : TimeSpan.Zero;
        for (var i = 0; i < Size; i++)
        {
            using var seed = await limiter.AcquirePartitionAsync(keys[i]).ConfigureAwait(false);
            if (!seed.IsAcquired)
                throw new InvalidOperationException("Prefill failed.");
            clock.Now += step;
        }

        var samples = new long[Attempts];
        var admitted = 0;
        var thread = Environment.CurrentManagedThreadId;
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < Attempts; i++)
        {
            var start = Stopwatch.GetTimestamp();
            using var lease = await limiter
                .AcquirePartitionAsync(keys[Size + i])
                .ConfigureAwait(false);
            samples[i] = Stopwatch.GetTimestamp() - start;
            if (lease.IsAcquired)
                admitted++;
            else if (
                !lease.TryGetMetadata(RateLimitMetadata.FailureKind, out var kind)
                || kind != RateLimitFailureKind.Capacity
            )
                throw new InvalidOperationException("Unexpected refusal.");
            clock.Now += step;
        }
        var bytes = GC.GetAllocatedBytesForCurrentThread() - before;
        // Count at the last acquisition time, before the next expiry.
        clock.Now -= step;
        var count = store.Count;
        if (
            thread != Environment.CurrentManagedThreadId
            || admitted != (capped && !rolling ? 0 : Attempts)
            || count != (capped || rolling ? Size : Size + Attempts)
        )
            throw new InvalidOperationException("Unexpected thread, admissions or resident count.");
        if (trial == 0)
            return;

        Array.Sort(samples);
        double Percentile(int p) => samples[Attempts * p / 100 - 1] * 1e9 / Stopwatch.Frequency;
        Console.WriteLine(
            FormattableString.Invariant(
                $"{trial},{(rolling ? "rolling" : "frozen")},{capped},{admitted},{Attempts - admitted},{count},{(double)bytes / Attempts:F1},{Percentile(95):F0},{Percentile(99):F0}"
            )
        );
    }
}
