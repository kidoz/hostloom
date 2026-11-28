using System.Diagnostics;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using HostLoom.DataGrid.Consensus;

namespace HostLoom.DataGrid.Runtime;

internal sealed partial class DataGridPeerRuntime
{
    private RaftMessage? Apply(IReadOnlyList<RaftEffect> effects, RaftMessage? request = null)
    {
        RaftMessage? reply = null;
        var queue = new Queue<RaftEffect>(effects);
        while (queue.TryDequeue(out var effect))
        {
            switch (effect)
            {
                case RaftWrite write:
                    IReadOnlyList<RaftEffect> completed;
                    try
                    {
                        Persist(write.Image);
                        completed = _node.Persisted(write.Token, true);
                    }
                    catch (Exception exception)
                        when (exception
                                is IOException
                                    or OperationCanceledException
                                    or InvalidDataException
                        )
                    {
                        Interlocked.CompareExchange(ref _failure, exception, null);
                        completed = _node.Persisted(write.Token, false);
                    }
                    foreach (var item in completed)
                        queue.Enqueue(item);
                    break;
                case RaftSend send:
                    if (
                        send.Message.Kind
                        is RaftMessageKind.VoteResponse
                            or RaftMessageKind.AppendResponse
                            or RaftMessageKind.SnapshotResponse
                    )
                    {
                        if (
                            request is not null
                            && request.From == send.Message.To
                            && request.Token == send.Message.Token
                        )
                            reply = send.Message;
                    }
                    else
                        Send(send.Message);
                    break;
                case RaftTimer timer:
                    Schedule(timer);
                    break;
                case RaftCancelTimer cancel:
                    CancelTimer(cancel.Token);
                    break;
                case RaftCompletion completion:
                    if (completion.Kind == RaftCompletionKind.Read)
                    {
                        _lastReadBarrierIndex = completion.Index;
                        _lastReadBarrierTerm = _node.CurrentTerm;
                    }
                    if (_pending.Remove(completion.RequestId, out var result))
                    {
                        result.Reservation.Dispose();
                        result.Result.TrySetResult(completion);
                    }
                    break;
                case RaftFault:
                    break;
            }
        }
        return reply;
    }

    private void Persist(RaftDurableImage image)
    {
        var started = Stopwatch.GetTimestamp();
        var outcome = "faulted";
        try
        {
            _store.Persist(image, _stop.Token);
            outcome = "persisted";
        }
        catch (OperationCanceledException)
        {
            outcome = "canceled";
            throw;
        }
        finally
        {
            DataGridRuntimeDiagnostics.Persisted(
                outcome,
                Stopwatch.GetElapsedTime(started).TotalSeconds
            );
        }
    }

    private void Schedule(RaftTimer timer)
    {
        if (_timers.Count >= 256)
            throw new IOException("Runtime timer capacity.");
        var cancel = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
        var token = cancel.Token;
        var delay =
            timer.DelayMilliseconds == 0
                ? RandomNumberGenerator.GetInt32(500, 1001)
                : timer.DelayMilliseconds;
        var task = Task.Run(async () =>
        {
            try
            {
                await Task.Delay(TimeSpan.FromMilliseconds(delay), _time, token)
                    .ConfigureAwait(false);
                if (
                    !TryPost(
                        new(
                            () =>
                            {
                                CancelTimer(timer.Token);
                                Apply(_node.Timeout(timer.Token, Now()));
                            },
                            _ => { },
                            128,
                            true
                        )
                    )
                )
                    StopForCapacity();
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested) { }
        });
        _timers.Add(timer.Token, (cancel, task));
    }

    private void CancelTimer(RaftToken token)
    {
        if (_timers.Remove(token, out var timer))
        {
            timer.Cancel.Cancel();
            timer.Cancel.Dispose();
        }
        foreach (var send in _sends.Values)
        {
            lock (send.Sync)
            {
                if (send.Token == token)
                    send.Current?.Cancel();
                if (send.QueuedToken == token)
                    send.DiscardedToken = token;
            }
        }
    }

    private void Send(RaftMessage message)
    {
        if (!_sends.TryGetValue(message.To, out var slot))
        {
            slot = new SendSlot();
            _sends.Add(message.To, slot);
            slot.Task = SendWorker(slot);
        }
        lock (slot.Sync)
        {
            slot.Current?.Cancel();
            slot.QueuedToken = message.Token;
            while (slot.Queue.Reader.TryRead(out _)) { }
            if (!slot.Queue.Writer.TryWrite(message))
                throw new IOException("Peer sender stopped.");
        }
    }

    private async Task SendWorker(SendSlot slot)
    {
        try
        {
            await foreach (
                var message in slot.Queue.Reader.ReadAllAsync(_stop.Token).ConfigureAwait(false)
            )
            {
                using var cancel = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
                lock (slot.Sync)
                {
                    if (slot.DiscardedToken == message.Token)
                        continue;
                    slot.Current = cancel;
                    slot.Token = message.Token;
                }
                try
                {
                    await Exchange(message, cancel.Token).ConfigureAwait(false);
                }
                finally
                {
                    lock (slot.Sync)
                        slot.Current = null;
                }
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
        catch (Exception exception)
        {
            Interlocked.CompareExchange(ref _failure, exception, null);
            await StopAsync().ConfigureAwait(false);
        }
        finally
        {
            lock (slot.Sync)
            {
                while (slot.Queue.Reader.TryRead(out _)) { }
                slot.Current = null;
            }
        }
    }

    private async Task Exchange(RaftMessage message, CancellationToken token)
    {
        try
        {
            var response = await _transport.SendAsync(message, token).ConfigureAwait(false);
            if (
                !token.IsCancellationRequested
                && !TryPost(
                    new(
                        () => Apply(_node.Receive(response, Now())),
                        _ => { },
                        checked((int)response.ByteCount),
                        true
                    )
                )
            )
                StopForCapacity();
        }
        catch (Exception exception)
            when (exception
                    is IOException
                        or AuthenticationException
                        or SocketException
                        or OperationCanceledException
                        or InvalidDataException
            ) { }
    }
}
