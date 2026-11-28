using System.Net.WebSockets;
using Microsoft.Extensions.Logging;

namespace HostLoom.AspNetCore.WebSockets;

internal sealed partial class WebSocketSession
{
    private bool TryQueue(HubFrame frame) => TryQueue(frame, _protocol.Encode(frame));

    private bool TryQueue(HubFrame frame, byte[] encoded)
    {
        if (frame.Kind is HubFrameKind.Fault && frame.Code is { } code)
        {
            WebSocketDiagnostics.FaultGenerated(code);
        }

        if (!TryReserve(frame, encoded, out var reserved))
        {
            return false;
        }

        if (_outbound.TryWriteReserved(reserved))
        {
            return true;
        }

        if (frame.Kind is HubFrameKind.Event && frame.Topic is { } topic)
        {
            WebSocketDiagnostics.EventDropped(topic, "queue_unavailable");
        }

        return false;
    }

    private bool TryReserve(HubFrame frame, byte[] payload, out OutboundFrame reserved)
    {
        if (payload.Length > _configuration.Options.MaximumMessageSize)
        {
            // Size is a property of the frame, not of this client's pace, so an oversized frame
            // is refused without the slow-client abort below.
            if (frame.Kind is HubFrameKind.Event && frame.Topic is { } topic)
            {
                WebSocketDiagnostics.EventDropped(topic, "message_too_large");
            }

            reserved = default;
            return false;
        }

        var eventTopic = frame.Kind is HubFrameKind.Event ? frame.Topic : null;
        if (_outbound.TryReserve(payload, _protocol.MessageType, eventTopic, out reserved))
        {
            return true;
        }

        if (eventTopic is not null)
        {
            WebSocketDiagnostics.EventDropped(eventTopic, "queue_capacity");
        }

        AbortSlowClient(frame.Kind, eventTopic);

        return false;
    }

    private void AbortSlowClient(HubFrameKind frameKind, string? topic)
    {
        if (Interlocked.Exchange(ref _slowClientAbortLogged, 1) != 0)
        {
            return;
        }

        WebSocketLog.SlowClientAborted(
            _logger,
            Id,
            frameKind,
            topic,
            _configuration.Options.MaximumQueuedFramesPerConnection,
            _configuration.Options.MaximumQueuedBytesPerConnection
        );
        Abort();
    }

    private async Task WriteLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            await foreach (
                var frame in _outbound.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false)
            )
            {
                try
                {
                    await _socket
                        .SendAsync(frame.Payload, frame.MessageType, true, cancellationToken)
                        .ConfigureAwait(false);
                    if (frame.EventTopic is { } topic)
                    {
                        WebSocketDiagnostics.EventSent(topic);
                    }
                }
                finally
                {
                    _outbound.Release(frame);
                }
            }

            if (
                Volatile.Read(ref _aborted) == 0
                && _socket.State is WebSocketState.Open or WebSocketState.CloseReceived
            )
            {
                var close = CurrentClose;
                await _socket
                    .CloseOutputAsync(close.Status, close.Reason, cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (Exception exception)
            when ((exception is OperationCanceledException or ObjectDisposedException) && IsAborted)
        {
            // A send pending when the socket was aborted fails instead of completing; the abort
            // is the outcome, not a fault in the writer.
        }
        catch (WebSocketException)
        {
            Abort();
        }
        catch (Exception exception)
        {
            _logger.LogError(exception, "WebSocket writer failed for session {SessionId}.", Id);
            Abort();
        }
    }
}
