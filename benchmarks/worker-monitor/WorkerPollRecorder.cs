using System.Text.Json;
using System.Text.Json.Serialization;

namespace WorkerMonitorBenchmarks;

// One recorder per cold, serial monitor. Export only after its polling loop has stopped.
internal sealed class WorkerPollRecorder<TSnapshot>
    where TSnapshot : struct
{
    private sealed record Send(long StartUs, long FinishUs, string Outcome);

    private sealed record Observation(string Worker, string Snapshot, bool Changed, long AtUs)
    {
        public Send? Send { get; set; }
    }

    private sealed class Poll(long startUs)
    {
        public long StartUs => startUs;
        public long CleanupUs { get; set; }
        public List<Observation> Observations { get; } = [];
        public long ScanEndUs { get; set; }
        public List<string> Removed { get; } = [];
        public long EndUs { get; set; }
    }

    private sealed class Identity(string alias)
    {
        internal string Alias => alias;
        internal Dictionary<TSnapshot, string> Snapshots { get; } = [];
    }

    private static readonly JsonSerializerOptions Json = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        WriteIndented = true,
    };

    private readonly TimeProvider _clock;
    private readonly long _origin;
    private readonly int _maxPolls;
    private readonly int _maxObservations;
    private readonly List<Poll> _complete = [];
    private readonly Dictionary<string, Identity> _workers = new(StringComparer.Ordinal);
    private readonly HashSet<string> _seen = new(StringComparer.Ordinal);
    private int _observations;
    private long _intervalUs;
    private bool _enabled;
    private Poll? _current;
    private long _sendStart;
    private long Now => _clock.GetElapsedTime(_origin).Ticks / 10;
    internal string? StopReason { get; private set; }
    internal int CompletedPolls => _complete.Count;

    internal WorkerPollRecorder(TimeProvider clock, int maxPolls, int maxObservations)
    {
        ArgumentNullException.ThrowIfNull(clock);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxPolls);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxObservations);
        _clock = clock;
        _origin = clock.GetTimestamp();
        _maxPolls = maxPolls;
        _maxObservations = maxObservations;
    }

    private void Stop(string reason)
    {
        StopReason ??= reason;
        _current = null;
        _workers.Clear();
        _seen.Clear();
    }

    internal Scope? Begin(int refreshSeconds, bool enabled)
    {
        if (StopReason is not null)
            return null;
        if (_complete.Count == _maxPolls)
        {
            Stop("poll-limit");
            return null;
        }
        var interval = (refreshSeconds > 0 ? refreshSeconds : 5) * 1_000_000L;
        if (_complete.Count != 0 && (_intervalUs != interval || _enabled != enabled))
        {
            Stop("configuration-changed");
            return null;
        }
        _intervalUs = interval;
        _enabled = enabled;
        _current = new(Now);
        return new Scope(this);
    }

    internal sealed class Scope(WorkerPollRecorder<TSnapshot> owner) : IDisposable
    {
        internal void CleanupFinished()
        {
            if (owner._current is { } poll)
                poll.CleanupUs = owner.Now - poll.StartUs;
        }

        internal void Observe(string id, TSnapshot snapshot, bool changed)
        {
            if (owner._current is not { } poll)
                return;
            if (owner._observations == owner._maxObservations)
            {
                owner.Stop("observation-limit");
                return;
            }
            if (id.Length > 256 || !owner._seen.Add(id))
            {
                owner.Stop("invalid-worker");
                return;
            }
            var at = owner.Now - poll.StartUs;
            if (!owner._workers.TryGetValue(id, out var identity))
            {
                identity = new($"w{owner._workers.Count + 1}");
                owner._workers.Add(id, identity);
            }
            if (!identity.Snapshots.TryGetValue(snapshot, out var alias))
            {
                alias = $"s{identity.Snapshots.Count + 1}";
                identity.Snapshots.Add(snapshot, alias);
            }
            poll.Observations.Add(new(identity.Alias, alias, changed, at));
            owner._observations++;
        }

        internal void Sending()
        {
            if (owner._current is { } poll)
                owner._sendStart = owner.Now - poll.StartUs;
        }

        internal void Sent(bool success)
        {
            if (owner._current is { } poll)
                poll.Observations[^1].Send = new(
                    owner._sendStart,
                    owner.Now - poll.StartUs,
                    success ? "sent" : "failed"
                );
        }

        internal void ScanFinished()
        {
            if (owner._current is { } poll)
                poll.ScanEndUs = owner.Now - poll.StartUs;
        }

        internal void Removed(string id)
        {
            if (owner._current is { } poll)
                poll.Removed.Add(owner._workers[id].Alias);
        }

        internal void Commit()
        {
            if (owner._current is not { } poll)
                return;
            poll.EndUs = owner.Now - poll.StartUs;
            owner._complete.Add(poll);
            owner._current = null;
            owner._seen.Clear();
        }

        public void Dispose()
        {
            if (owner._current is not null)
                owner.Stop("interrupted");
        }
    }

    // Only completed rows cross the serialization boundary. Never export the identity maps.
    internal string Export(string revision, string selection)
    {
        if (revision.Length is < 7 or > 40 || revision.Any(c => !char.IsAsciiHexDigitLower(c)))
            throw new ArgumentException("Expected a lowercase revision.", nameof(revision));
        if (selection is not ("fixture" or "most_observations" or "most_changes" or "longest_poll"))
            throw new ArgumentException("Unknown poll selection.", nameof(selection));
        if (_current is not null || _complete.Count == 0)
            throw new InvalidOperationException(
                "Export requires a stopped monitor and at least one complete poll."
            );
        Stop("exported");
        var monitor = new
        {
            tenant = "t1",
            interval_us = _intervalUs,
            enabled = _enabled,
            initial = new { },
            polls = _complete,
        };
        return JsonSerializer.Serialize(
            new
            {
                version = 1,
                kind = selection == "fixture" ? "synthetic" : "capture",
                revision,
                selection,
                monitors = new[] { monitor },
            },
            Json
        );
    }
}
