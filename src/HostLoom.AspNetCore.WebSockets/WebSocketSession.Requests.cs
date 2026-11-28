using Microsoft.Extensions.Logging;

namespace HostLoom.AspNetCore.WebSockets;

internal sealed partial class WebSocketSession
{
    private void StartRequest(HubFrame frame)
    {
        if (frame.StreamId == Guid.Empty)
        {
            _ = TryQueue(
                WebSocketRequestRouter.Fault(
                    Guid.Empty,
                    HubFaultCodes.InvalidFrame,
                    "A stream identifier other than the session identifier is required."
                )
            );
            return;
        }

        if (_requests.Count >= _configuration.Options.MaximumConcurrentRequestsPerConnection)
        {
            _ = TryQueue(
                WebSocketRequestRouter.Fault(
                    frame.StreamId,
                    HubFaultCodes.CapacityExceeded,
                    "Too many requests are active."
                )
            );
            return;
        }

        var cancellation = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
        if (
            _subscriptions.ContainsKey(frame.StreamId)
            || !_requests.TryAdd(frame.StreamId, cancellation)
        )
        {
            cancellation.Dispose();
            _ = TryQueue(
                WebSocketRequestRouter.Fault(
                    frame.StreamId,
                    HubFaultCodes.DuplicateStream,
                    "The request stream is already active."
                )
            );
            return;
        }

#pragma warning disable CA2025 // The request disposes its own source in ProcessRequestAsync, and RunAsync joins every tracked task before disposing what is left.
        var task = ProcessRequestAsync(frame, cancellation);
#pragma warning restore CA2025
        _requestTasks[frame.StreamId] = task;
        if (task.IsCompleted)
        {
            // A request that finished before this assignment already ran its cleanup, so it would
            // otherwise leave the entry behind for the life of the connection.
            _requestTasks.TryRemove(frame.StreamId, out _);
        }
    }

    private async Task ProcessRequestAsync(HubFrame frame, CancellationTokenSource cancellation)
    {
        try
        {
            var response = await _router
                .RouteAsync(frame, _user, cancellation.Token, _protocol.SubProtocol)
                .ConfigureAwait(false);
            if (_stop.IsCancellationRequested)
            {
                return;
            }

            var encoded = _protocol.Encode(response);
            var maximumMessageSize = _configuration.Options.MaximumMessageSize;
            if (encoded.Length > maximumMessageSize)
            {
                // The handler, not this client, produced the size, so the stream ends with a
                // fault the client can classify and the connection stays open. Only a registered
                // operation name is logged; caller-supplied text never becomes a log property.
                WebSocketLog.ResponseTooLarge(
                    _logger,
                    Id,
                    frame.Operation is { } operation
                    && _configuration.TryGetRequest(operation, out _)
                        ? operation
                        : null,
                    encoded.Length,
                    maximumMessageSize
                );
                response = WebSocketRequestRouter.Fault(
                    frame.StreamId,
                    HubFaultCodes.MessageTooLarge,
                    "The response exceeded the maximum message size."
                );
                encoded = _protocol.Encode(response);
            }

            if (!TryQueue(response, encoded))
            {
                AbortUnlessClosing();
            }
        }
        catch (OperationCanceledException) when (cancellation.IsCancellationRequested) { }
        catch (Exception exception)
        {
            _logger.LogError(
                WebSocketEvents.OperationFailed,
                exception,
                "WebSocket request response failed for session {SessionId}.",
                Id
            );
            try
            {
                if (
                    !_stop.IsCancellationRequested
                    && !TryQueue(
                        WebSocketRequestRouter.Fault(
                            frame.StreamId,
                            HubFaultCodes.RequestFailed,
                            "The response could not be encoded."
                        )
                    )
                )
                    AbortUnlessClosing();
            }
            catch (Exception)
            {
                AbortUnlessClosing();
            }
        }
        finally
        {
            // Releasing here, rather than at session end, is what keeps a long-lived connection's
            // memory proportional to requests in flight. TryRemove decides the owner so the
            // shutdown path cannot dispose the same source a second time.
            if (_requests.TryRemove(frame.StreamId, out var cancellationSource))
            {
                cancellationSource.Dispose();
            }

            _requestTasks.TryRemove(frame.StreamId, out _);
        }
    }
}
