using CsCheck;
using HostLoom.AspNetCore.WebSockets;
using HostLoom.Caching;
using HostLoom.Redis.Internal;
using Xunit;

namespace HostLoom.Tests;

public sealed class DecoderProperties
{
    [Theory]
    [InlineData("json")]
    [InlineData("messagepack")]
    [InlineData("protobuf")]
    public void WebSocket_frames_round_trip_on_both_input_paths(string format)
    {
        IWebSocketHubProtocol codec = format switch
        {
            "json" => new JsonWebSocketHubProtocol(),
            "messagepack" => new MessagePackWebSocketHubProtocol(),
            _ => new ProtobufWebSocketHubProtocol(),
        };
        Gen.Byte.Array[1, 256]
            .Sample(
                bytes =>
                {
                    var encoded = StableRoundTrips.WebSocket(codec, bytes);
                    // Protobuf prefixes ending on a field boundary can also be valid messages.
                    var prefix = encoded.AsMemory(0, bytes[0] % encoded.Length);
                    try
                    {
                        _ = codec.DecodeMemory(prefix);
                    }
                    catch (InvalidDataException) { }
                },
                threads: 1
            );
    }

    [Fact]
    public void Wire_envelopes_round_trip_and_refuse_a_limit_below_encoded_size() =>
        Gen
            .Byte.Array[0, 256]
            .Sample(
                bytes =>
                {
                    var frame = StableRoundTrips.Wire(bytes);
                    Assert.Throws<MalformedEnvelopeException>(() =>
                        WireEnvelopeCodec.Decode(frame, frame.Length - 1)
                    );
                    Assert.Throws<MalformedEnvelopeException>(() =>
                        WireEnvelopeCodec.Decode(frame.AsSpan(0, frame.Length - 1), frame.Length)
                    );
                },
                threads: 1
            );

    [Fact]
    public void Tagged_cache_payloads_round_trip_through_plain_and_compressed_formats()
    {
        var serializer = SystemTextJsonCacheValueSerializer.CreateReflectionBased();
        Gen.Byte.Array[0, 256]
            .Sample(bytes => StableRoundTrips.Cache(serializer, bytes), threads: 1);
    }

    [Fact]
    public void Tracking_and_keyspace_notifications_preserve_the_configured_key_domain() =>
        Gen
            .Byte.Array[1, 256]
            .Sample(
                bytes =>
                {
                    var layout = new RedisKeyLayout("catalog", (bytes[0] & 1) == 0, "v2");
                    var key = Convert.ToHexString(bytes);
                    var full = layout.DataPrefix + key + layout.VersionSuffix;
                    StableRoundTrips.Invalidation(layout, key, full);
                    Assert.False(
                        RedisInvalidationDecoder.TryParseTrackingKey(layout, "other:" + full, out _)
                    );
                },
                threads: 1
            );
}
