using HostLoom.AspNetCore.WebSockets;
using HostLoom.Caching;
using HostLoom.Caching.Internal;
using HostLoom.Redis.Internal;
using Xunit;

namespace HostLoom.Tests;

internal static class StableRoundTrips
{
    private static readonly Guid Id = new("11111111-2222-4333-8444-555555555555");

    internal static byte[] WebSocket(IWebSocketHubProtocol codec, byte[] bytes)
    {
        var frame = new HubFrame
        {
            Kind = HubFrameKind.Event,
            StreamId = Id,
            EventId = Id,
            Topic = "catalog",
            Key = "books",
            Sequence = bytes.Length,
            Payload = bytes,
        };
        var encoded = codec.Encode(frame);
        foreach (
            var result in new[] { codec.Decode(encoded.AsSpan()), codec.DecodeMemory(encoded) }
        )
        {
            Assert.Equal(frame.Kind, result.Kind);
            Assert.Equal(frame.StreamId, result.StreamId);
            Assert.Equal(frame.EventId, result.EventId);
            Assert.Equal(frame.Topic, result.Topic);
            Assert.Equal(frame.Sequence, result.Sequence);
            Assert.Equal(bytes, result.Payload!.Value.ToArray());
        }
        return encoded;
    }

    internal static byte[] Wire(byte[] bytes)
    {
        var envelope = new MessageEnvelope
        {
            MessageId = Id,
            Kind = MessageKind.Event,
            MessageType = "catalog",
            ResponseType = "",
            SentAt = DateTimeOffset.UnixEpoch,
            Body = bytes,
        };
        var frame = WireEnvelopeCodec.Encode(envelope);
        var decoded = WireEnvelopeCodec.Decode(frame, frame.Length);
        Assert.Equal(Id, decoded.MessageId);
        Assert.Equal(bytes, decoded.Body);
        return frame;
    }

    internal static void Cache(ICacheValueSerializer serializer, byte[] bytes)
    {
        var value = Convert.ToHexString(bytes);
        foreach (var threshold in new[] { 0, int.MaxValue })
        {
            using var writer = new PooledBufferWriter();
            CachePayloadCodec.Encode(
                serializer,
                value,
                ["catalog"],
                threshold,
                writer,
                out var size
            );
            // The inclusive limit covers both the tagged envelope and the decompressed body.
            var limit = Math.Max(size, writer.WrittenCount);
            Assert.Equal(
                PayloadDecodeStatus.Corrupt,
                CachePayloadCodec.TryDecode<string>(
                    serializer,
                    writer.WrittenSpan,
                    limit - 1,
                    out _,
                    out _,
                    out _,
                    out _
                )
            );
            var result = CachePayloadCodec.TryDecode<string>(
                serializer,
                writer.WrittenSpan,
                limit,
                out var read,
                out var tags,
                out var isNull,
                out var failure
            );
            Assert.Equal(PayloadDecodeStatus.Ok, result);
            Assert.Equal(value, read);
            Assert.NotNull(tags);
            Assert.Equal(["catalog"], tags);
            Assert.False(isNull);
            Assert.Null(failure);
        }
    }

    internal static void Invalidation(RedisKeyLayout layout, string key, string full)
    {
        Assert.True(RedisInvalidationDecoder.TryParseTrackingKey(layout, full, out var tracking));
        Assert.True(
            RedisInvalidationDecoder.TryParseKeyspaceEvent(
                layout,
                "__keyspace@0__:" + full,
                "del",
                out var broadcast
            )
        );
        Assert.Equal(key, tracking);
        Assert.Equal(key, broadcast);
    }
}
