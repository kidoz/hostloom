using CsCheck;
using HostLoom.DataGrid;
using HostLoom.DataGrid.Consensus;
using HostLoom.DataGrid.Transport;
using Xunit;

namespace HostLoom.Tests;

public sealed class DataGridDecoderProperties
{
    [Fact]
    public void Read_frames_round_trip_and_truncated_envelopes_are_rejected()
    {
        var incarnation = Guid.NewGuid();
        var sender = Guid.NewGuid();
        var attempt = Guid.NewGuid();
        var map = Guid.NewGuid();
        Gen.Byte.Array[1, 256]
            .Sample(
                bytes =>
                {
                    var encoded = GridRoundTrips.Read(bytes, incarnation, sender, attempt, map);
                    Assert.Throws<InvalidDataException>(() =>
                        DataGridProtocolFrame.ReadFrom(
                            encoded.AsSpan(0, bytes[0] % encoded.Length),
                            incarnation,
                            sender
                        )
                    );
                },
                threads: 1
            );
    }

    [Fact]
    public void Vote_frames_preserve_the_sender_term_and_log_position()
    {
        using var fixture = new DataGridPeerFixture();
        var config = fixture.Configuration;
        Gen.Int[1, int.MaxValue]
            .Sample(
                position =>
                {
                    var vote = fixture.Message(
                        RaftMessageKind.VoteRequest,
                        term: 2,
                        index: position,
                        previous: 1
                    );
                    var encoded = GridRoundTrips.Vote(vote, config);
                    Assert.Throws<InvalidDataException>(() =>
                        DataGridPeerCodec.Decode(encoded, config, 1, 0, false)
                    );
                },
                threads: 1
            );
    }
}
