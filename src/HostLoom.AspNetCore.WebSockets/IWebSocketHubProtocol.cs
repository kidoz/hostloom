using System.Net.WebSockets;

namespace HostLoom.AspNetCore.WebSockets;

/// <summary>Encodes the common hub frame for one negotiated WebSocket subprotocol.</summary>
public interface IWebSocketHubProtocol
{
    string SubProtocol { get; }

    WebSocketMessageType MessageType { get; }

    HubFrame Decode(ReadOnlySpan<byte> payload);

    /// <summary>Decodes a complete message held in stable memory. The span decoder supports existing codecs.</summary>
    HubFrame DecodeMemory(ReadOnlyMemory<byte> payload) => Decode(payload.Span);

    byte[] Encode(HubFrame frame);
}
