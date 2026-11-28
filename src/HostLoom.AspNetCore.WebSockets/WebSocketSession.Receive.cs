using System.Buffers;
using System.Net.WebSockets;

namespace HostLoom.AspNetCore.WebSockets;

internal sealed partial class WebSocketSession
{
    private async ValueTask<InboundMessage> ReceiveAsync(CancellationToken cancellationToken)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(_configuration.Options.ReceiveBufferSize);
        try
        {
            var writer = new ArrayBufferWriter<byte>();
            WebSocketMessageType? messageType = null;
            while (true)
            {
                var result = await _socket
                    .ReceiveAsync(buffer, cancellationToken)
                    .ConfigureAwait(false);
                if (result.MessageType is WebSocketMessageType.Close)
                {
                    return new InboundMessage(
                        InboundKind.Close,
                        ReadOnlyMemory<byte>.Empty,
                        result.MessageType,
                        result.CloseStatus
                    );
                }

                // Violations are returned rather than thrown so the loop can start a close and
                // keep reading until the peer answers it.
                messageType ??= result.MessageType;
                if (messageType != result.MessageType)
                {
                    return new InboundMessage(
                        InboundKind.InvalidFragment,
                        ReadOnlyMemory<byte>.Empty,
                        result.MessageType,
                        null
                    );
                }

                if (writer.WrittenCount + result.Count > _configuration.Options.MaximumMessageSize)
                {
                    return new InboundMessage(
                        InboundKind.TooLarge,
                        ReadOnlyMemory<byte>.Empty,
                        result.MessageType,
                        null
                    );
                }

                writer.Write(buffer.AsSpan(0, result.Count));
                if (result.EndOfMessage)
                {
                    return new InboundMessage(
                        InboundKind.Message,
                        writer.WrittenMemory,
                        result.MessageType,
                        null
                    );
                }
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}
