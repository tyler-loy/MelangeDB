using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// Every node of a cluster keeps its shards in the same place, on Azure Files too (road-to-0.6 phase
/// 40): the kind is compared by name, and the place by the identity the storage keeps in
/// <c>{Prefix}/cluster.id</c>. The blob tests (<see cref="ShardStorageAgreementTests"/>) cover the rest
/// of the agreement, which does not depend on the driver.
/// </summary>
[Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesAgreementTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("melange-files-agreement-").FullName;

    public void Dispose()
    {
        foreach (var place in _places)
            FilesForClusters.Cleanup(place);
        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
        }
    }

    [Fact]
    public async Task A_filesystem_hub_refuses_azure_files_nodes()
    {
        var place = NewPlace();
        await using var cluster = await StartAsync(hub: [], node: _ => place, registerHub: null, shardNodes: 1, registeredNodes: 0);

        await ClusterFixture.WaitUntilAsync(() => cluster.Node("node-a").Runtime.RefusedShardStorage is not null, "the node was refused");
        var refusal = cluster.Node("node-a").Runtime.RefusedShardStorage!;
        Assert.Contains("Node 'node-a' keeps its shards with Cluster:ShardStorage = AzureFiles", refusal);
        Assert.Contains("and this hub with FileSystem", refusal);
        Assert.Empty(cluster.Hub.Membership.Nodes());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_node_pointing_at_another_share_or_prefix_is_refused(bool hubHasTheStorage)
    {
        // Another place: another share in memory, another directory of a real one.
        var place = NewPlace();
        var elsewhere = NewPlace();
        await using var cluster = await StartAsync(
            hub: Files(place),
            node: name => name == "node-a" && hubHasTheStorage ? elsewhere : place,
            registerHub: hubHasTheStorage ? place : null,
            shardNodes: 1,
            registeredNodes: hubHasTheStorage ? 0 : 1);
        var wrong = "node-a";
        if (!hubHasTheStorage)
        {
            wrong = "node-b";
            _late = elsewhere;
            await cluster.AddNodeAsync(wrong);
        }

        await ClusterFixture.WaitUntilAsync(() => cluster.Node(wrong).Runtime.RefusedShardStorage is not null, "the node was refused");
        var refusal = cluster.Node(wrong).Runtime.RefusedShardStorage!;
        Assert.Contains("keeps its shards in another AzureFiles storage than " + (hubHasTheStorage ? "this hub reads" : "the nodes"), refusal);
        Assert.Contains("Cluster:AzureFiles:ServiceUri or ConnectionString (the account), Share and Prefix must name the same place", refusal);
        Assert.DoesNotContain(cluster.Hub.Membership.Nodes(), n => n.NodeName == wrong);
    }

    /// <summary>The place of a node a test adds after the cluster has started.</summary>
    private string? _late;

    private readonly List<string> _places = [];

    private string NewPlace()
    {
        var place = "p" + Guid.NewGuid().ToString("N")[..16];
        _places.Add(place);
        return place;
    }

    private static Dictionary<string, string?> Files(string place) => new()
    {
        ["MelangeDb:Cluster:ShardStorage"] = "AzureFiles",
        ["MelangeDb:Cluster:AzureFiles:Share"] = FilesForClusters.ShareName,
        ["MelangeDb:Cluster:AzureFiles:Prefix"] = FilesForClusters.PrefixFor(place),
        ["MelangeDb:Cluster:AzureFiles:SegmentBytes"] = FilesForClusters.SegmentBytes,
    };

    private Task<ClusterFixture> StartAsync(
        Dictionary<string, string?> hub, Func<string, string> node, string? registerHub, int shardNodes, int? registeredNodes = null)
    {
        _late = null;
        string PlaceOf(string name) => name == "node-b" && _late is { } late ? late : node(name);
        return ClusterFixture.StartAsync(
            shardNodes: shardNodes,
            heartbeatMs: 150,
            failureTimeoutMs: 2_000,
            registeredNodes: registeredNodes,
            extraSettings: hub,
            perNodeSettings: name => new Dictionary<string, string?>(Files(PlaceOf(name)))
            {
                ["MelangeDb:Cluster:ShardDataPath"] = Path.Combine(_root, name),
            },
            configureHubMelange: registerHub is { } hubPlace ? melange => FilesForClusters.Register(melange, FilesForClusters.ShareFor(hubPlace)) : null,
            configureShardNode: (name, melange) => FilesForClusters.Register(melange, FilesForClusters.ShareFor(PlaceOf(name))));
    }
}
