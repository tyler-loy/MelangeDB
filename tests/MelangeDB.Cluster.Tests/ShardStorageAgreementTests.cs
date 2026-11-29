using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text.Json.Nodes;
using Azure.Core;
using Azure.Core.Pipeline;
using MelangeDB.Core;
using MelangeDB.Storage.AzureBlob;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// Every node of a cluster keeps its shards in the same place (road-to-0.6 phase 39). A hub refuses a
/// node that says otherwise, before registering it, and says so on both sides; a node refuses a hub
/// that does not check. A node or hub from before the setting says nothing, which means a filesystem,
/// so a 0.5 cluster upgrades as before. A backup is refused while any node is being refused: the hub
/// may be the side that is wrong, and its archive would then hold none of the cluster's shards.
/// </summary>
[Collection(AzureClusterCollection.Name)]
public sealed class ShardStorageAgreementTests : IDisposable
{
    private const string BackupOwnerRole = "melange-backup-owner";
    private const int HubRefused = 1782;
    private const int NodeRefused = 1783;
    private const int IdentityUnread = 1784;
    private readonly string _root = Directory.CreateTempSubdirectory("melange-agreement-").FullName;
    private readonly Events _events = new();

    public void Dispose()
    {
        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
        }
    }

    [Fact]
    public async Task A_filesystem_hub_refuses_azure_blob_nodes_loudly_and_refuses_a_backup_meanwhile()
    {
        // The hazard: such a hub would back up its own empty shard directory and report success.
        var connection = await AzuriteForClusters.ConnectionStringAsync();
        await using var cluster = await StartAsync(
            hub: new() { ["MelangeDb:Backup:Enabled"] = "true" },
            node: _ => Azure(connection, "c" + Guid.NewGuid().ToString("N")[..20]),
            registerNodesOnAzure: true,
            shardNodes: 2,
            registeredNodes: 0);

        await ClusterFixture.WaitUntilAsync(
            () => _events.Of("hub", HubRefused).Count == 2 && _events.Of("node-a", NodeRefused).Count == 1
                && _events.Of("node-b", NodeRefused).Count == 1,
            "both sides said it");
        var refusal = cluster.Node("node-a").Runtime.RefusedShardStorage!;
        Assert.Contains("Node 'node-a' keeps its shards with Cluster:ShardStorage = AzureBlob", refusal);
        Assert.Contains("and this hub with FileSystem", refusal);
        Assert.Contains(refusal, _events.Of("node-a", NodeRefused).Single());
        Assert.Empty(cluster.Hub.Membership.Nodes());

        using var http = new HttpClient();
        http.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue(
            "Bearer", TestTokens.For("operator", role: BackupOwnerRole));
        var response = await http.GetAsync(
            new Uri($"http://127.0.0.1:{cluster.GatewayUri.Port}/melange/backup"), TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        var body = await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken);
        Assert.Contains("does not agree where its shards are", body);
        Assert.Contains("Cluster:ShardStorage = AzureBlob", body);

        // Said once, however often the node goes on asking.
        await Task.Delay(TimeSpan.FromSeconds(6), TestContext.Current.CancellationToken);
        Assert.Equal(2, _events.Of("hub", HubRefused).Count);
        Assert.Single(_events.Of("node-a", NodeRefused));
    }

    [Fact]
    public async Task An_azure_blob_hub_refuses_a_filesystem_node()
    {
        var connection = await AzuriteForClusters.ConnectionStringAsync();
        var container = "c" + Guid.NewGuid().ToString("N")[..20];
        await using var cluster = await StartAsync(
            hub: Azure(connection, container),
            node: name => name == "node-a" ? Azure(connection, container) : FileSystem(),
            registerNodesOnAzure: true,
            shardNodes: 2,
            registeredNodes: 1);

        await ClusterFixture.WaitUntilAsync(() => cluster.Node("node-b").Runtime.RefusedShardStorage is not null, "the node was refused");
        Assert.Contains("= FileSystem, and this hub with AzureBlob", cluster.Node("node-b").Runtime.RefusedShardStorage);
        Assert.Equal(["node-a"], cluster.Hub.Membership.Nodes().Select(static n => n.NodeName));
        Assert.Null(cluster.Node("node-a").Runtime.RefusedShardStorage);
    }

    [Theory]
    [InlineData("Container", true)]
    [InlineData("Prefix", true)]
    [InlineData("Container", false)]
    [InlineData("Prefix", false)]
    public async Task A_node_pointing_at_another_container_or_prefix_is_refused(string differs, bool hubHasTheStorage)
    {
        var connection = await AzuriteForClusters.ConnectionStringAsync();
        var container = "c" + Guid.NewGuid().ToString("N")[..20];
        Dictionary<string, string?> Elsewhere()
        {
            var settings = Azure(connection, container);
            settings["MelangeDb:Cluster:AzureBlob:" + differs] = differs == "Container" ? "c" + Guid.NewGuid().ToString("N")[..20] : "other";
            return settings;
        }

        // With the storage registered on the hub, the hub's own reading decides, so the wrong node is
        // refused even when it asks first. Without it, the first node accepted is the measure.
        await using var cluster = await StartAsync(
            hub: Azure(connection, container),
            node: name => name == "node-a" && hubHasTheStorage ? Elsewhere() : Azure(connection, container),
            registerNodesOnAzure: true,
            shardNodes: 1,
            registeredNodes: hubHasTheStorage ? 0 : 1,
            registerHubOnAzure: hubHasTheStorage);
        var wrong = "node-a";
        if (!hubHasTheStorage)
        {
            wrong = "node-b";
            _wrong = Elsewhere();
            await cluster.AddNodeAsync(wrong);
        }

        await ClusterFixture.WaitUntilAsync(() => cluster.Node(wrong).Runtime.RefusedShardStorage is not null, "the node was refused");
        var refusal = cluster.Node(wrong).Runtime.RefusedShardStorage!;
        Assert.Contains("keeps its shards in another AzureBlob storage than " + (hubHasTheStorage ? "this hub reads" : "the nodes"), refusal);
        Assert.Contains("Container and Prefix must name the same place", refusal);
        Assert.DoesNotContain(cluster.Hub.Membership.Nodes(), n => n.NodeName == wrong);
        Assert.DoesNotContain("AccountKey", refusal);
    }

    [Fact]
    public async Task A_node_that_cannot_read_its_storages_identity_registers_only_once_it_can()
    {
        var connection = await AzuriteForClusters.ConnectionStringAsync();
        var container = "c" + Guid.NewGuid().ToString("N")[..20];
        var cut = new Cut { Severed = true };
        await using var cluster = await StartAsync(
            hub: Azure(connection, container),
            node: _ => Azure(connection, container),
            registerNodesOnAzure: true,
            shardNodes: 1,
            registeredNodes: 0,
            nodePolicy: cut);

        await ClusterFixture.WaitUntilAsync(() => _events.Of("node-a", IdentityUnread).Count > 0, "the node said why it waits", timeoutSeconds: 60);
        Assert.Empty(cluster.Hub.Membership.Nodes());

        cut.Severed = false;
        await ClusterFixture.WaitUntilAsync(
            () => cluster.Hub.Membership.Nodes().Any(static n => n.Alive), "the node registered", timeoutSeconds: 60);
        Assert.Single(_events.Of("node-a", IdentityUnread));
    }

    [Theory]
    [InlineData("FileSystem", true)]
    [InlineData("AzureBlob", false)]
    public async Task A_node_from_before_the_setting_counts_as_a_filesystem_node(string hubStorage, bool accepted)
    {
        // What a 0.5 node sends: binary frames, and no ShardStorage.
        var connection = hubStorage == "AzureBlob" ? await AzuriteForClusters.ConnectionStringAsync() : null;
        await using var cluster = await StartAsync(
            hub: connection is null ? [] : Azure(connection, "c" + Guid.NewGuid().ToString("N")[..20]),
            node: _ => [],
            shardNodes: 0);
        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, cluster.Hub.NodeListenPort, TestContext.Current.CancellationToken);
        var stream = client.GetStream();
        var (_, challenge) = await LinkFormatRefusalTests.ReadFrameAsync(stream);

        await LinkFormatRefusalTests.WriteFrameAsync(stream, new JsonObject
        {
            ["Id"] = 1,
            ["Re"] = 0,
            ["Type"] = "auth",
            ["Body"] = new JsonObject
            {
                ["NodeName"] = "node-old",
                ["PublicAddress"] = "http://127.0.0.1:1",
                ["NodeNonce"] = LinkProof.NewNonce(),
                ["Proof"] = LinkProof.Compute(ClusterFixture.Secret, challenge["Body"]!["ServerNonce"]!.GetValue<string>(), "node-old"),
                ["LinkFormat"] = 2,
            },
        });
        var (_, reply) = await LinkFormatRefusalTests.ReadFrameAsync(stream);

        if (accepted)
        {
            Assert.Equal("auth-ok", reply["Type"]!.GetValue<string>());
            Assert.Null(reply["Body"]!["Refusal"]);
            Assert.Contains(cluster.Hub.Membership.Nodes(), static n => n.NodeName == "node-old");
        }
        else
        {
            // An old node reads no refusal field: it is given an error, which it logs.
            Assert.Equal("error", reply["Type"]!.GetValue<string>());
            Assert.Contains("(it sends none: it is from before the setting), and this hub with AzureBlob", reply["Body"]!["Message"]!.GetValue<string>());
            Assert.DoesNotContain(cluster.Hub.Membership.Nodes(), static n => n.NodeName == "node-old");
            Assert.Single(_events.Of("hub", HubRefused));
        }
    }

    [Theory]
    [InlineData("FileSystem", true)]
    [InlineData("AzureBlob", false)]
    public async Task A_hub_from_before_the_setting_counts_as_a_filesystem_hub(string nodeStorage, bool accepted)
    {
        var connection = nodeStorage == "AzureBlob" ? await AzuriteForClusters.ConnectionStringAsync() : null;
        var fakeHub = new TcpListener(IPAddress.Loopback, 0);
        fakeHub.Start();
        try
        {
            var port = ((IPEndPoint)fakeHub.LocalEndpoint).Port;
            var settings = connection is null ? [] : Azure(connection, "c" + Guid.NewGuid().ToString("N")[..20]);
            settings["MelangeDb:Cluster:HubAddress"] = $"127.0.0.1:{port}";
            await using var cluster = await StartAsync(hub: [], node: _ => settings, registerNodesOnAzure: connection is not null, shardNodes: 0);
            var node = await cluster.AddNodeAsync("node-new");
            using var link = await fakeHub.AcceptTcpClientAsync(TestContext.Current.CancellationToken);
            var stream = link.GetStream();
            await LinkFormatRefusalTests.WriteFrameAsync(stream, new JsonObject
            {
                ["Id"] = 0,
                ["Re"] = 0,
                ["Type"] = "challenge",
                ["Body"] = new JsonObject { ["ServerNonce"] = LinkProof.NewNonce() },
            });
            var (_, auth) = await LinkFormatRefusalTests.ReadFrameAsync(stream);
            Assert.Equal(nodeStorage, auth["Body"]!["ShardStorage"]!.GetValue<string>());
            Assert.Equal(connection is not null, auth["Body"]!["ShardStorageId"] is not null);
            Assert.DoesNotContain("AccountKey", auth.ToJsonString()); // Nothing of the connection string travels.

            // What a 0.5 hub answers: binary frames, and no ShardStorage.
            await LinkFormatRefusalTests.WriteFrameAsync(stream, new JsonObject
            {
                ["Id"] = 0,
                ["Re"] = auth["Id"]!.GetValue<long>(),
                ["Type"] = "auth-ok",
                ["Body"] = new JsonObject
                {
                    ["Proof"] = LinkProof.Compute(ClusterFixture.Secret, auth["Body"]!["NodeNonce"]!.GetValue<string>(), "hub"),
                    ["Assignments"] = new JsonArray(),
                    ["FailureTimeoutMs"] = 10_000,
                    ["LinkFormat"] = 2,
                },
            });

            if (accepted)
            {
                // The node goes on to ask for the Replicated stream: it took the hub.
                await ClusterFixture.WaitUntilAsync(() => node.Runtime.HubLinkSendsBinary, "the node accepted the hub");
                Assert.Null(node.Runtime.RefusedHub);
            }
            else
            {
                await ClusterFixture.WaitUntilAsync(() => node.Runtime.RefusedHub is not null, "the node refused the hub");
                Assert.Contains("with FileSystem (it says none: it is from before the setting)", node.Runtime.RefusedHub);
                Assert.False(node.Runtime.HubLinkSendsBinary);
            }
        }
        finally
        {
            fakeHub.Stop();
        }
    }

    /// <summary>Settings for a node a test adds after the cluster has started.</summary>
    private Dictionary<string, string?>? _wrong;

    private static Dictionary<string, string?> Azure(string connection, string container) => new()
    {
        ["MelangeDb:Cluster:ShardStorage"] = "AzureBlob",
        ["MelangeDb:Cluster:AzureBlob:ConnectionString"] = connection,
        ["MelangeDb:Cluster:AzureBlob:Container"] = container,
    };

    private static Dictionary<string, string?> FileSystem() => new() { ["MelangeDb:Cluster:ShardStorage"] = "FileSystem" };

    private Task<ClusterFixture> StartAsync(
        Dictionary<string, string?> hub,
        Func<string, Dictionary<string, string?>> node,
        int shardNodes,
        int? registeredNodes = null,
        bool registerNodesOnAzure = false,
        bool registerHubOnAzure = true,
        HttpPipelinePolicy? nodePolicy = null)
    {
        _wrong = null;
        return ClusterFixture.StartAsync(
            shardNodes: shardNodes,
            heartbeatMs: 150,
            failureTimeoutMs: 2_000,
            registeredNodes: registeredNodes,
            extraSettings: hub, // The hub's; each node's settings below replace them.
            perNodeSettings: name =>
            {
                var settings = new Dictionary<string, string?> { ["MelangeDb:Cluster:ShardStorage"] = "FileSystem" };
                foreach (var (key, value) in name == "node-b" && _wrong is { } wrong ? wrong : node(name))
                    settings[key] = value;
                if (settings["MelangeDb:Cluster:ShardStorage"] == "AzureBlob")
                    settings["MelangeDb:Cluster:ShardDataPath"] = Path.Combine(_root, name);
                return settings;
            },
            configureHub: services => services.AddSingleton<ILoggerProvider>(_events.For("hub")),
            configureHubMelange: registerHubOnAzure ? static melange => melange.UseAzureBlobShardStorage() : null,
            configureShardNode: (name, melange) =>
            {
                melange.Services.AddSingleton<ILoggerProvider>(_events.For(name));
                if (registerNodesOnAzure)
                {
                    melange.UseAzureBlobShardStorage(client =>
                    {
                        if (nodePolicy is not null)
                            client.AddPolicy(nodePolicy, HttpPipelinePosition.PerRetry);
                    });
                }
            });
    }

    /// <summary>Cuts a node off from the storage while <see cref="Severed"/>.</summary>
    private sealed class Cut : HttpPipelinePolicy
    {
        private volatile bool _severed;

        public bool Severed
        {
            get => _severed;
            set => _severed = value;
        }

        public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
        {
            if (_severed)
                throw new IOException("Severed from the storage (injected).");
            ProcessNext(message, pipeline);
        }

        public override ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline) =>
            throw new NotSupportedException();
    }

    /// <summary>Each host's logged messages, by event id.</summary>
    private sealed class Events
    {
        private readonly ConcurrentQueue<(string Host, int Id, string Message)> _logged = new();

        public List<string> Of(string host, int eventId) => [.. _logged.Where(e => e.Host == host && e.Id == eventId).Select(static e => e.Message)];

        public ILoggerProvider For(string host) => new Provider(this, host);

        private sealed class Provider(Events events, string host) : ILoggerProvider, ILogger
        {
            public ILogger CreateLogger(string categoryName) => this;

            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                events._logged.Enqueue((host, eventId.Id, formatter(state, exception)));

            public void Dispose()
            {
            }
        }
    }
}
