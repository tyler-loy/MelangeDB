using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json.Nodes;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// The node link outside the upgrade window (road-to-0.6 phase 34). A node or hub from before 0.5.0
/// reads and writes only JSON frames and never offers binary ones (<c>LinkFormat</c> absent, so 0).
/// A 0.6 hub refuses such a node, and a 0.6 node refuses such a hub, each with a message naming the
/// releases. Both peers here are played over raw TCP, writing and reading exactly the JSON frames a
/// pre-0.5 build did, so nothing this build's <see cref="NodeLink"/> would do for them hides a gap.
/// </summary>
public sealed class LinkFormatRefusalTests
{
    [Fact]
    public async Task A_node_offering_json_frames_only_is_refused_by_the_hub_in_a_frame_it_can_read()
    {
        await using var cluster = await ClusterFixture.StartAsync(shardNodes: 0);
        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, cluster.Hub.NodeListenPort, TestContext.Current.CancellationToken);
        var stream = client.GetStream();

        var (challengeJson, challenge) = await ReadFrameAsync(stream);
        Assert.True(challengeJson, "the challenge must be a JSON frame: a node of any version has to read it");
        Assert.Equal("challenge", challenge["Type"]!.GetValue<string>());
        var hubNonce = challenge["Body"]!["ServerNonce"]!.GetValue<string>();

        // What a 0.4 node sends: its proof, and no LinkFormat at all.
        await WriteFrameAsync(stream, new JsonObject
        {
            ["Id"] = 1,
            ["Re"] = 0,
            ["Type"] = "auth",
            ["Body"] = new JsonObject
            {
                ["NodeName"] = "node-old",
                ["PublicAddress"] = "http://127.0.0.1:1",
                ["NodeNonce"] = LinkProof.NewNonce(),
                ["Proof"] = LinkProof.Compute(ClusterFixture.Secret, hubNonce, "node-old"),
            },
        });

        var (replyJson, reply) = await ReadFrameAsync(stream);
        Assert.True(replyJson, "the refusal must be a JSON frame: the refused node reads nothing else");
        Assert.Equal(("error", 1L), (reply["Type"]!.GetValue<string>(), reply["Re"]!.GetValue<long>()));
        Assert.Equal(
            "Node 'node-old' offered node-link format 0 (JSON frames only: MelangeDB before 0.5.0), and this hub needs " +
            "binary frames (format 2: MelangeDB 0.5.0 and later). Upgrade the node to MelangeDB 0.5.0 or later; " +
            "a cluster may run two adjacent minor versions at once (docs/RELEASING.md, \"The upgrade window\").",
            reply["Body"]!["Message"]!.GetValue<string>());

        // Refused before registration: it never joins membership, so it can never be assigned a shard.
        Assert.DoesNotContain(cluster.Hub.Membership.Nodes(), static node => node.NodeName == "node-old");
    }

    [Fact]
    public async Task A_hub_accepting_json_frames_only_is_refused_by_the_node_which_stops_connecting()
    {
        var fakeHub = new TcpListener(IPAddress.Loopback, 0);
        fakeHub.Start();
        try
        {
            var port = ((IPEndPoint)fakeHub.LocalEndpoint).Port;
            await using var cluster = await ClusterFixture.StartAsync(
                shardNodes: 0,
                shardNodeSettings: new Dictionary<string, string?> { ["MelangeDb:Cluster:HubAddress"] = $"127.0.0.1:{port}" });
            var node = await cluster.AddNodeAsync("node-new");

            using var link = await fakeHub.AcceptTcpClientAsync(TestContext.Current.CancellationToken);
            var stream = link.GetStream();
            var hubNonce = LinkProof.NewNonce();
            await WriteFrameAsync(stream, new JsonObject
            {
                ["Id"] = 0,
                ["Re"] = 0,
                ["Type"] = "challenge",
                ["Body"] = new JsonObject { ["ServerNonce"] = hubNonce },
            });

            var (authJson, auth) = await ReadFrameAsync(stream);
            Assert.True(authJson, "the node's auth must be a JSON frame: a hub of any version has to read it");
            Assert.Equal("auth", auth["Type"]!.GetValue<string>());
            Assert.Equal(2, auth["Body"]!["LinkFormat"]!.GetValue<int>());

            // What a 0.4 hub answers: a valid proof, and no LinkFormat.
            await WriteFrameAsync(stream, new JsonObject
            {
                ["Id"] = 0,
                ["Re"] = auth["Id"]!.GetValue<long>(),
                ["Type"] = "auth-ok",
                ["Body"] = new JsonObject
                {
                    ["Proof"] = LinkProof.Compute(ClusterFixture.Secret, auth["Body"]!["NodeNonce"]!.GetValue<string>(), "hub"),
                    ["Assignments"] = new JsonArray(),
                    ["FailureTimeoutMs"] = 10_000,
                },
            });

            await ClusterFixture.WaitUntilAsync(() => node.Runtime.RefusedHub is not null, "the node refused the hub");
            Assert.Equal(
                $"The hub at 127.0.0.1:{port} accepts node-link format 0 (JSON frames only: MelangeDB before 0.5.0), and this node " +
                "needs binary frames (format 2: MelangeDB 0.5.0 and later). Upgrade the hub to MelangeDB 0.5.0 or later; a cluster " +
                "may run two adjacent minor versions at once (docs/RELEASING.md, \"The upgrade window\"). This node stops connecting " +
                "until it is restarted.",
                node.Runtime.RefusedHub);

            // It closed the link without a heartbeat, and does not come back: the reconnect loop
            // would have dialled again within half a second.
            var buffer = new byte[4];
            Assert.Equal(0, await stream.ReadAsync(buffer, TestContext.Current.CancellationToken));
            using var noRetry = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            noRetry.CancelAfter(TimeSpan.FromSeconds(2));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await fakeHub.AcceptTcpClientAsync(noRetry.Token));
            Assert.False(node.Runtime.HubLinkSendsBinary);
        }
        finally
        {
            fakeHub.Stop();
        }
    }

    internal static async Task WriteFrameAsync(NetworkStream stream, JsonObject frame)
    {
        var json = Encoding.UTF8.GetBytes(frame.ToJsonString());
        var header = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(header, json.Length);
        await stream.WriteAsync(header, TestContext.Current.CancellationToken);
        await stream.WriteAsync(json, TestContext.Current.CancellationToken);
    }

    /// <summary>One frame: whether it was a JSON frame (first byte <c>{</c>), and its envelope.</summary>
    internal static async Task<(bool Json, JsonNode Envelope)> ReadFrameAsync(NetworkStream stream)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TestTime.Dilated(TimeSpan.FromSeconds(10)));
        var header = new byte[4];
        await stream.ReadExactlyAsync(header, timeout.Token);
        var payload = new byte[BinaryPrimitives.ReadInt32LittleEndian(header)];
        await stream.ReadExactlyAsync(payload, timeout.Token);
        if (payload[0] == (byte)'{')
            return (true, JsonNode.Parse(payload)!);
        var jsonLength = BinaryPrimitives.ReadInt32LittleEndian(payload.AsSpan(1));
        return (false, JsonNode.Parse(payload.AsSpan(5, jsonLength))!);
    }
}
