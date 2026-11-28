using HostLoom.AspNetCore.WebSockets;
using HostLoom.Caching;
using HostLoom.DataGrid;
using HostLoom.DataGrid.Consensus;
using HostLoom.Redis.Internal;
using SharpFuzz;

namespace HostLoom.Tests;

internal static class Program
{
    private const int MaxValueBytes = 256;
    private static readonly Guid Incarnation = new("11111111-2222-4333-8444-555555555555");
    private static readonly Guid Map = new("22222222-2222-4333-8444-555555555555");
    private static readonly Guid Sender = new("33333333-2222-4333-8444-555555555555");
    private static readonly Guid Attempt = new("44444444-2222-4333-8444-555555555555");
    private static readonly IWebSocketHubProtocol[] Protocols =
    [
        new JsonWebSocketHubProtocol(),
        new MessagePackWebSocketHubProtocol(),
        new ProtobufWebSocketHubProtocol(),
    ];
    private static readonly SystemTextJsonCacheValueSerializer Serializer =
        SystemTextJsonCacheValueSerializer.CreateReflectionBased();
    private static readonly DataGridBootstrapConfiguration Grid = new(
        Incarnation,
        [
            new(Sender, "node-a.example", 7400),
            new(new Guid("55555555-2222-4333-8444-555555555555"), "node-b.example", 7400),
        ],
        [
            new(
                Map,
                "catalog",
                DataGridMapOwnership.Derived,
                "catalog-service",
                "catalog-loader",
                1000,
                1048576,
                new(1, 1, 2, 1, 1)
            ),
        ]
    );

    public static void Main(string[] args)
    {
        if (args is ["--smoke"])
        {
            Run([]);
            for (byte route = 0; route < 8; route++)
            {
                Run([route]);
                Run([route, .. "catalog"u8]);
                Run([route, .. new byte[MaxValueBytes]]);
            }
            return;
        }

        // In ordinary file mode SharpFuzz loads the file before calling the managed target.
        if (args is [var path] && new FileInfo(path).Length > MaxValueBytes + 1)
            throw new ArgumentException("A seed file contains at most 257 bytes.", nameof(args));
        Fuzzer.LibFuzzer.Run(Run);
    }

    // All decoders receive bytes or keys produced by their corresponding valid encoder/domain.
    private static void Run(ReadOnlySpan<byte> input)
    {
        if (input.Length > MaxValueBytes + 1)
            return;
        var route = input.IsEmpty ? 0 : input[0] % 8;
        var value = input.Length > 1 ? input[1..].ToArray() : [];
        if (route < Protocols.Length)
        {
            StableRoundTrips.WebSocket(Protocols[route], value);
            return;
        }
        switch (route)
        {
            case 3:
                StableRoundTrips.Wire(value);
                break;
            case 4:
                StableRoundTrips.Cache(Serializer, value);
                break;
            case 5:
                var layout = new RedisKeyLayout("catalog", value.Length % 2 == 0, "v2");
                var key = "item" + Convert.ToHexString(value);
                StableRoundTrips.Invalidation(
                    layout,
                    key,
                    layout.DataPrefix + key + layout.VersionSuffix
                );
                break;
            case 6:
                GridRoundTrips.Read(
                    value.Length == 0 ? [0] : value,
                    Incarnation,
                    Sender,
                    Attempt,
                    Map
                );
                break;
            case 7:
                var term = value.Length > 0 ? value[0] + 1 : 1;
                var vote = new RaftMessage(
                    RaftMessageKind.VoteRequest,
                    0,
                    1,
                    term,
                    new RaftToken(1, 1),
                    Incarnation,
                    Grid.ComputeDigest(),
                    index: value.Length,
                    previousTerm: value.Length == 0 ? 0 : 1
                );
                GridRoundTrips.Vote(vote, Grid);
                break;
        }
    }
}
