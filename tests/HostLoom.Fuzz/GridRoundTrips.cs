using HostLoom.DataGrid;
using HostLoom.DataGrid.Consensus;
using HostLoom.DataGrid.Transport;
using Xunit;

namespace HostLoom.Tests;

internal static class GridRoundTrips
{
    internal static byte[] Read(byte[] bytes, Guid incarnation, Guid sender, Guid attempt, Guid map)
    {
        var request = DataGridClientRequest.Read(map, [new DataGridKey(bytes)]);
        var frame = DataGridClientCodec.EncodeRequest(request, incarnation, sender, attempt);
        var encoded = frame.Encode();
        var decoded = DataGridClientCodec.DecodeRequest(
            DataGridProtocolFrame.ReadFrom(encoded, incarnation, sender)
        );
        Assert.Equal(map, decoded.MapId);
        Assert.Equal(bytes, Assert.Single(decoded.Keys).ToArray());
        return encoded;
    }

    internal static DataGridProtocolFrame Vote(
        RaftMessage vote,
        DataGridBootstrapConfiguration config
    )
    {
        var encoded = DataGridPeerCodec.Encode(vote, config);
        var decoded = DataGridPeerCodec.Decode(encoded, config, 0, 1, false);
        Assert.Equal(vote.Term, decoded.Term);
        Assert.Equal(vote.Index, decoded.Index);
        Assert.Equal(vote.Token, decoded.Token);
        return encoded;
    }
}
