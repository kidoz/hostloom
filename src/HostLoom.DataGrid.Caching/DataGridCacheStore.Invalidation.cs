using System.Collections.ObjectModel;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using HostLoom.Caching;

namespace HostLoom.DataGrid.Caching;

public sealed partial class DataGridCacheStore
{
    private static readonly TimeSpan PollInterval = TimeSpan.FromSeconds(1);
    private static readonly CommittedCacheInvalidation Unavailable = new([], null);
    private static readonly UTF8Encoding KeyEncoding = new(false, true);
    private int _subscribed;

    /// <inheritdoc />
    public IAsyncDisposable SubscribeCommitted(Action<CommittedCacheInvalidation> apply) =>
        StartSubscription(apply);

    /// <summary>Follows committed changes as conservative whole-tier flush notifications.</summary>
    public IDisposable Subscribe(Action<CacheInvalidation> handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        return StartSubscription(update =>
        {
            if (!update.AppliedTime.HasValue || update.Reset || update.StoreKeys.Count > 0)
                handler(CacheInvalidation.Flush);
        });
    }

    /// <summary>Grid invalidation comes from committed map operations.</summary>
    public ValueTask PublishAsync(
        CacheInvalidation invalidation,
        CancellationToken cancellationToken = default
    ) => throw new NotSupportedException("DataGrid invalidation follows committed map operations.");

    private Subscription StartSubscription(Action<CommittedCacheInvalidation> apply)
    {
        ArgumentNullException.ThrowIfNull(apply);
        if (Interlocked.CompareExchange(ref _subscribed, 1, 0) != 0)
            throw new InvalidOperationException(
                "A DataGrid cache store supports one active subscription."
            );
        return new(this, apply);
    }

    private async Task FollowAsync(
        Action<CommittedCacheInvalidation> apply,
        CancellationToken token
    )
    {
        DataGridChangeCursor? cursor = null;
        while (true)
        {
            token.ThrowIfCancellationRequested();
            var outcome = await _client
                .ExecuteAsync(DataGridClientRequest.PollChanges(_mapId, cursor), token)
                .ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            var page = outcome.Reply.ChangePage;
            cursor = page?.Cursor;
            apply(
                page is null || page.HasMore
                    ? Unavailable
                    : new(
                        ReadChangedKeys(page),
                        new DateTimeOffset(page.AppliedTime.UtcTicks, TimeSpan.Zero),
                        page.Gap
                    )
            );
            // Page draining also yields so polling shares the SDK's connection budget with cache calls.
            await Task.Delay(PollInterval, _time, token).ConfigureAwait(false);
        }
    }

    private static ReadOnlyCollection<string> ReadChangedKeys(DataGridChangePage page)
    {
        if (page.Changes.Count == 0)
            return ReadOnlyCollection<string>.Empty;
        var keys = new List<string>(page.Changes.Count);
        Span<byte> buffer = stackalloc byte[DataGridKey.MaxByteCount];
        foreach (var change in page.Changes)
        {
            change.Key.CopyTo(buffer);
            try
            {
                keys.Add(KeyEncoding.GetString(buffer[..change.Key.ByteCount]));
            }
            catch (DecoderFallbackException)
            {
                // A binary map key outside strict UTF-8 cannot address a cache entry.
            }
        }
        return keys.AsReadOnly();
    }

    private sealed class Subscription : IDisposable, IAsyncDisposable
    {
        private readonly Lock _gate = new();

        [SuppressMessage(
            "Usage",
            "CA2213:Disposable fields should be disposed",
            Justification = "The joined worker disposes the source after its last use."
        )]
        private CancellationTokenSource? _stop = new();
        private readonly Task _completion;

        internal Subscription(DataGridCacheStore store, Action<CommittedCacheInvalidation> apply)
        {
            var token = _stop!.Token;
            _completion = Task.Run(
                async () =>
                {
                    try
                    {
                        await store.FollowAsync(apply, token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (token.IsCancellationRequested) { }
                    finally
                    {
                        try
                        {
                            if (!token.IsCancellationRequested)
                                apply(Unavailable);
                        }
                        finally
                        {
                            lock (_gate)
                            {
                                _stop!.Dispose();
                                _stop = null;
                            }
                            Volatile.Write(ref store._subscribed, 0);
                        }
                    }
                },
                CancellationToken.None
            );
        }

        public void Dispose()
        {
            lock (_gate)
                _stop?.Cancel();
        }

        public async ValueTask DisposeAsync()
        {
            Dispose();
            await _completion.ConfigureAwait(false);
        }
    }
}
