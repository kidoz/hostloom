using MessagePack;

namespace HostLoom.AspNetCore.WebSockets;

/// <summary>
/// Writes a <see cref="Guid"/> as 16 big-endian bytes. MessagePack's built-in formatter spells an
/// identifier as 36 ASCII characters, which more than doubles the size of every event frame and
/// disagrees with the byte order the Protocol Buffers contract publishes for the same field.
/// </summary>
internal sealed partial class BinaryGuidMessagePackFormatter<TWriteBuffer, TReadBuffer>
    : IMessagePackFormatter<TWriteBuffer, TReadBuffer, Guid>
{
    public void Initialize(MessagePackFormatterResolver resolver) { }

    public void Serialize(ref TWriteBuffer buffer, ref SerializeState state, Guid value)
    {
        Span<byte> bytes = stackalloc byte[16];
        _ = value.TryWriteBytes(bytes, bigEndian: true, out _);
        buffer.WriteBinary(bytes);
    }

    public void Deserialize(ref TReadBuffer buffer, ref DeserializeState state, ref Guid value)
    {
        if (buffer.ReadBinary() is not { Length: 16 } bytes)
        {
            throw new MessagePackSerializationException("A frame identifier must be 16 bytes.");
        }

        value = new Guid(bytes, bigEndian: true);
    }
}

/// <summary>Applies <see cref="BinaryGuidMessagePackFormatter{TWriteBuffer, TReadBuffer}"/> to the optional frame identifiers.</summary>
internal sealed partial class NullableBinaryGuidMessagePackFormatter<TWriteBuffer, TReadBuffer>
    : IMessagePackFormatter<TWriteBuffer, TReadBuffer, Guid?>
{
    public void Initialize(MessagePackFormatterResolver resolver) { }

    public void Serialize(ref TWriteBuffer buffer, ref SerializeState state, Guid? value)
    {
        if (value is not { } identifier)
        {
            buffer.WriteNil();
            return;
        }

        Span<byte> bytes = stackalloc byte[16];
        _ = identifier.TryWriteBytes(bytes, bigEndian: true, out _);
        buffer.WriteBinary(bytes);
    }

    public void Deserialize(ref TReadBuffer buffer, ref DeserializeState state, ref Guid? value)
    {
        if (buffer.TryReadNil())
        {
            value = null;
            return;
        }

        if (buffer.ReadBinary() is not { Length: 16 } bytes)
        {
            throw new MessagePackSerializationException("A frame identifier must be 16 bytes.");
        }

        value = new Guid(bytes, bigEndian: true);
    }
}

/// <summary>Supplies the binary frame identifier formatters ahead of the built-in chain.</summary>
internal sealed partial class BinaryGuidFormatterFactory : MessagePackFormatterFactory
{
    public override object? CreateFormatter<TWriteBuffer, TReadBuffer>(Type type)
    {
        if (type == typeof(Guid))
        {
            return new BinaryGuidMessagePackFormatter<TWriteBuffer, TReadBuffer>();
        }

        if (type == typeof(Guid?))
        {
            return new NullableBinaryGuidMessagePackFormatter<TWriteBuffer, TReadBuffer>();
        }

        return null;
    }
}
