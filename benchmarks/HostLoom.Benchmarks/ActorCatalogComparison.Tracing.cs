using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;

namespace HostLoom.Benchmarks;

internal static partial class ActorCatalogComparison
{
    private enum TraceMode
    {
        Disabled,
        Declined,
        Recorded,
    }

    // A counting sink keeps the measurement local. Never retain activities or
    // throw from callbacks: the actor runtime isolates listener exceptions.
    private sealed class TurnListener : IDisposable
    {
        private readonly ActivityListener _listener;
        private readonly bool _record;
        private int _samples;
        private int _recorded;
        private int _invalid;

        internal TurnListener(TraceMode mode)
        {
            _record = mode == TraceMode.Recorded;
            _listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == "HostLoom.Actors",
                Sample = Sample,
                ActivityStopped = Observe,
            };
            ActivitySource.AddActivityListener(_listener);
        }

        internal int Samples => _samples;
        internal int Recorded => _recorded;

        private ActivitySamplingResult Sample(ref ActivityCreationOptions<ActivityContext> options)
        {
            Interlocked.Increment(ref _samples);
            if (options.Parent.SpanId == default || options.Name != "hostloom actor turn")
                Interlocked.Increment(ref _invalid);
            return _record
                ? ActivitySamplingResult.AllDataAndRecorded
                : ActivitySamplingResult.None;
        }

        private void Observe(Activity activity)
        {
            if (
                !activity.Recorded
                || activity.Kind != ActivityKind.Consumer
                || activity.Status == ActivityStatusCode.Error
            )
                Interlocked.Increment(ref _invalid);
            Interlocked.Increment(ref _recorded);
        }

        internal void Verify(int completed)
        {
            if (_invalid != 0 || Samples != completed || Recorded != (_record ? completed : 0))
                throw new InvalidOperationException(
                    $"Trace counts differ from completed work. Completed={completed}, samples={Samples}, recorded={Recorded}, invalid={_invalid}."
                );
        }

        public void Dispose() => _listener.Dispose();
    }

    [SuppressMessage(
        "Globalization",
        "CA1303",
        Justification = "Benchmark output is an invariant CSV format."
    )]
    internal static async Task RunTracingAsync()
    {
        WriteEnvironment();
        Console.WriteLine(
            "# Four W3C producers, bursts of 64 every 2 ms, capacity 64 per owner, 80 waves. One warmup and 12 trials per mode."
        );
        Console.WriteLine(Columns + ",refused,allocated_bytes,bytes_per_offered,samples,recorded");
        // Use all six permutations twice so each mode occupies each position equally.
        TraceMode[][] orders =
        [
            [TraceMode.Disabled, TraceMode.Declined, TraceMode.Recorded],
            [TraceMode.Declined, TraceMode.Recorded, TraceMode.Disabled],
            [TraceMode.Recorded, TraceMode.Disabled, TraceMode.Declined],
            [TraceMode.Disabled, TraceMode.Recorded, TraceMode.Declined],
            [TraceMode.Recorded, TraceMode.Declined, TraceMode.Disabled],
            [TraceMode.Declined, TraceMode.Disabled, TraceMode.Recorded],
        ];
        foreach (var owners in new[] { 1, 16 })
        foreach (var suspend in new[] { false, true })
        {
            foreach (var mode in orders[0])
                await RunTrialAsync(true, owners, suspend, 0, mode).ConfigureAwait(false);
            for (var trial = 1; trial <= 12; trial++)
                foreach (var mode in orders[(trial - 1) % orders.Length])
                    await RunTrialAsync(true, owners, suspend, trial, mode).ConfigureAwait(false);
        }
    }
}
