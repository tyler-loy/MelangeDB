using System.Collections.Concurrent;
using MelangeDB.Client;
using MelangeDB.Protocol;
using MelangeDB.Server;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// Conflation through the gateway (road-to-0.6 phase 37). Merging happens in the shard node's
/// queue for the player's upstream session, which a slow client backs up into through the mux
/// session's credit; the gateway relays the merged frame without decoding it, as it relays every
/// frame. The viewer's delta lane is held on the node (<see cref="DeltaLaneHold"/> is keyed by
/// identity, and the upstream session carries the player's asserted identity) to make the merge
/// deterministic.
/// </summary>
[Collection("cluster")]
public class ConflationGatewayTests
{
    private const uint Instance = 377;

    private readonly ClusterFixture _cluster;

    public ConflationGatewayTests(SharedClusterFixture shared) => _cluster = shared.Cluster;

    [Fact]
    public async Task A_merged_frame_reaches_a_gateway_client_whole_and_the_cache_converges()
    {
        await _cluster.EnsureShardOwnedAsync(Instance);
        var viewer = TestTokens.IdentityOf("conflation-gateway-viewer");
        var writer = TestTokens.IdentityOf("conflation-gateway-writer");
        var frames = new ConcurrentQueue<TransactionUpdateFrame>();
        await using var client = new MelangeClient(new MelangeClientOptions
        {
            Uri = _cluster.GatewayUri,
            Token = TestTokens.For("conflation-gateway-viewer"),
            FrameInspector = (frame, _) =>
            {
                if (frame is TransactionUpdateFrame update)
                    frames.Enqueue(update);
            },
        });
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        await client.CallReducerAsync("SetLocation", [Instance], TestContext.Current.CancellationToken);

        var shard = _cluster.ShardOf(Instance);
        shard.ReducerHost.Call("PutDrifter", writer, Instance, 1L, 10);
        shard.ReducerHost.Call("PutDrifter", writer, Instance, 2L, 20);
        var drifters = await client.SubscribeAsync(
            "SELECT * FROM Drifter WHERE InstanceId = :i",
            new Dictionary<string, object?> { ["i"] = Instance },
            TestContext.Current.CancellationToken);
        Assert.Equal(2, drifters.Count);
        frames.Clear();

        ulong last;
        using (DeltaLaneHold.Hold(viewer))
        {
            for (var x = 11; x <= 30; x++)
                shard.ReducerHost.Call("PutDrifter", writer, Instance, 1L, x);
            shard.ReducerHost.Call("PutDrifter", writer, Instance, 3L, 30);
            shard.ReducerHost.Call("DeleteDrifter", writer, 2L);
            last = shard.ReducerHost.Call("PutDrifter", writer, Instance, 3L, 31);
        }

        await ClusterFixture.WaitUntilAsync(() => frames.Any(f => f.Lsn == last), "the merged frame through the gateway");

        // Twenty-three commits, one frame, rows in first-appearance order: row 1 at its last state,
        // row 3 as one insert, row 2 deleted.
        var frame = Assert.Single(frames);
        var ops = Assert.Single(frame.Updates).Ops;
        Assert.Equal([RowOpKind.Update, RowOpKind.Insert, RowOpKind.Delete], ops.Select(static op => op.Kind));
        await ClusterFixture.WaitUntilAsync(() => drifters.Count == 2, "the cache to apply it");
        var rows = drifters.Rows.ToDictionary(static r => (long)r.Columns["Id"]!, static r => (int)r.Columns["X"]!);
        Assert.Equal(30, rows[1]);
        Assert.Equal(31, rows[3]);
        Assert.Equal(0, drifters.Inconsistencies);
    }
}
