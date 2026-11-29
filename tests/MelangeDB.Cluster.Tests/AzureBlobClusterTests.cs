using Azure.Core;
using Azure.Core.Pipeline;
using MelangeDB.Client;
using MelangeDB.Core;
using MelangeDB.Storage.AzureBlob;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Testcontainers.Azurite;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// A cluster on Azure Blob shard storage (road-to-0.6 phase 39, beta), against Azurite: every shard
/// node has a working directory of its own and nothing is shared. Covers the cluster's selection of
/// the storage, failover without a shared filesystem, and what a client that saw commits a new owner
/// does not have ends up holding.
/// </summary>
public sealed class AzureBlobClusterTests : IAsyncLifetime
{
    private AzuriteContainer? _azurite;
    private string? _unavailable;
    private readonly BetaWarnings _warnings = new();
    private readonly string _root = Directory.CreateTempSubdirectory("melange-azcluster-").FullName;

    public async ValueTask InitializeAsync()
    {
        try
        {
            _azurite = new AzuriteBuilder("mcr.microsoft.com/azure-storage/azurite:3.38.0").Build();
            await _azurite.StartAsync();
        }
        catch (Exception exception)
        {
            _unavailable = exception.Message;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_azurite is not null)
            await _azurite.DisposeAsync();
        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
        }
    }

    [Fact]
    public async Task A_dead_nodes_shard_moves_to_another_node_with_no_shared_directory_and_every_row()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var cluster = await StartAsync([]);
        Assert.Equal(["node-a", "node-b"], _warnings.Nodes.Order()); // Beta: one warning a node.
        var owner = await cluster.EnsureShardOwnedAsync(21);
        await using var client = cluster.CreateClient(TestTokens.For("azure-failover"));
        await client.ConnectAsync(ct);
        await client.CallReducerAsync("SetLocation", [21u], ct);
        for (var i = 0; i < 5; i++)
            await client.CallReducerAsync("SpawnMob", [21u, i], ct);
        var mobs = await client.SubscribeAsync("SELECT * FROM Mob WHERE InstanceId = 21", null, ct);
        await ClusterFixture.WaitUntilAsync(() => mobs.Count == 5, "the client's mobs");
        var epoch = cluster.ShardOf(21).Engine.Log.EpochId;

        await cluster.StopNodeAsync(owner.Name);
        await ClusterFixture.WaitUntilAsync(
            () => cluster.Nodes.Any(n => n.App is not null && n.Runtime.TryGetShard(new ShardKey(21)) is not null),
            "another node takes the shard");

        var taken = cluster.ShardOf(21);
        Assert.Equal(5, taken.Engine.CommittedView.Count<Mob>());
        Assert.Equal(epoch, taken.Engine.Log.EpochId);
        Assert.StartsWith(Path.Combine(_root, cluster.Nodes.Single(n => n.App is not null).Name), taken.Directory);
        await client.CallReducerAsync("SpawnMob", [21u, 99], ct);
        await ClusterFixture.WaitUntilAsync(() => mobs.Count == 6, "the client follows the shard");
    }

    [Fact]
    public async Task Rows_lost_under_interval_leave_a_clients_cache_when_the_shard_fails_over()
    {
        // Interval acknowledges and sends deltas before the storage has the commits. A node that
        // dies first loses them, the new owner keeps the epoch and reuses their LSNs, and the
        // client must not keep them: it comes through the gateway, which never resumes against a
        // shard's log and re-subscribes it when the attachment is lost.
        var ct = TestContext.Current.CancellationToken;
        var severed = new SeverableTransport();
        await using var cluster = await StartAsync(
            new()
            {
                ["MelangeDb:CommitLog:FsyncPolicy"] = "Interval",
                ["MelangeDb:CommitLog:FsyncIntervalMs"] = "60000",
            },
            severed);
        var owner = await cluster.EnsureShardOwnedAsync(22);
        await using var client = cluster.CreateClient(TestTokens.For("azure-lost"));
        await client.ConnectAsync(ct);
        await client.CallReducerAsync("SetLocation", [22u], ct);
        await client.CallReducerAsync("SpawnMob", [22u, 1], ct);
        var engine = cluster.ShardOf(22).Engine;
        engine.ShipThrough(engine.Log.HeadLsn);
        var mobs = await client.SubscribeAsync("SELECT * FROM Mob WHERE InstanceId = 22", null, ct);

        await client.CallReducerAsync("SpawnMob", [22u, 2], ct);
        await client.CallReducerAsync("SpawnMob", [22u, 3], ct);
        await ClusterFixture.WaitUntilAsync(() => mobs.Count == 3, "the client sees commits not yet stored");

        severed.Sever(owner.Name); // Nothing more from this node reaches the storage.
        await cluster.StopNodeAsync(owner.Name);
        await ClusterFixture.WaitUntilAsync(
            () => cluster.Nodes.Any(n => n.App is not null && n.Runtime.TryGetShard(new ShardKey(22)) is not null),
            "another node takes the shard");

        Assert.Equal(1, cluster.ShardOf(22).Engine.CommittedView.Count<Mob>());
        await ClusterFixture.WaitUntilAsync(() => mobs.Count == 1, "the client drops what was lost");
        Assert.Equal(1, Assert.Single(mobs.Rows).Columns["Hp"]);
    }

    [Fact]
    public async Task A_handoffs_markers_are_stored_before_the_saga_moves_on_even_under_interval()
    {
        // Under Interval nothing else would append for a minute. A freeze the destination acted on,
        // lost with the origin, would leave the player owned twice.
        var ct = TestContext.Current.CancellationToken;
        await using var cluster = await StartAsync(new()
        {
            ["MelangeDb:CommitLog:FsyncPolicy"] = "Interval",
            ["MelangeDb:CommitLog:FsyncIntervalMs"] = "60000",
        });
        var player = TestTokens.IdentityOf("azure-traveller");
        var origin = (await cluster.EnsureShardOwnedAsync(30)).Runtime.TryGetShard(new ShardKey(30))!;
        var destination = (await cluster.EnsureShardOwnedAsync(31)).Runtime.TryGetShard(new ShardKey(31))!;
        origin.ReducerHost.Call("GrantGold", player, 30u, 100);

        var storedAtRelease = (Origin: 0UL, Head: 1UL, Destination: 0UL, DestinationHead: 1UL);
        cluster.Hub.HandoffStepHook = step =>
        {
            if (step == "release")
            {
                // The freeze is the origin's last record and the import the destination's.
                storedAtRelease = (origin.Engine.EgressLsn, origin.Engine.Log.HeadLsn,
                    destination.Engine.EgressLsn, destination.Engine.Log.HeadLsn);
            }

            return Task.CompletedTask;
        };
        await cluster.Coordinator.TransferPlayerAsync(player, new ShardKey(30), new ShardKey(31), ct);

        Assert.Equal(storedAtRelease.Head, storedAtRelease.Origin);
        Assert.Equal(storedAtRelease.DestinationHead, storedAtRelease.Destination);
        Assert.Equal(origin.Engine.Log.HeadLsn, origin.Engine.EgressLsn); // The release too.
        Assert.Equal(100, destination.Engine.CommittedView.Find<PlayerState>(player)!.Value.Gold);
    }

    [Fact]
    public async Task Reaping_is_refused_rather_than_deleting_only_the_working_copy()
    {
        await using var cluster = await StartAsync([]);
        await cluster.EnsureShardOwnedAsync(23); // Empty, so a filesystem cluster would reap it.

        Assert.False(await cluster.Hub.ReapShardAsync(new ShardKey(23), TestContext.Current.CancellationToken));

        Assert.NotNull(cluster.Hub.Membership.GetAssignment(new ShardKey(23)));
        Assert.Equal(0, cluster.ShardOf(23).Engine.CommittedView.Count<Mob>());
    }

    [Fact]
    public async Task Selecting_azure_blob_storage_without_registering_it_fails_at_startup()
    {
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => ClusterFixture.StartAsync(
            shardNodes: 1,
            extraSettings: new Dictionary<string, string?> { ["MelangeDb:Cluster:ShardStorage"] = "AzureBlob" }));

        Assert.Contains("UseAzureBlobShardStorage()", refused.Message);
    }

    private async Task<ClusterFixture> StartAsync(Dictionary<string, string?> shardSettings, SeverableTransport? severed = null)
    {
        Assert.SkipWhen(_unavailable is not null, $"Docker/Azurite unavailable: {_unavailable}");
        shardSettings["MelangeDb:Cluster:AzureBlob:ConnectionString"] = _azurite!.GetConnectionString();
        shardSettings["MelangeDb:Cluster:AzureBlob:Container"] = "c" + Guid.NewGuid().ToString("N")[..16];
        shardSettings["MelangeDb:Cluster:AzureBlob:MinAppendIntervalMs"] = "0";
        return await ClusterFixture.StartAsync(
            shardNodes: 2,
            heartbeatMs: 150,
            failureTimeoutMs: 2_000,
            extraSettings: new Dictionary<string, string?> { ["MelangeDb:Cluster:ShardStorage"] = "AzureBlob" },
            shardNodeSettings: shardSettings,
            perNodeSettings: name => new Dictionary<string, string?>
            {
                ["MelangeDb:Cluster:ShardDataPath"] = Path.Combine(_root, name),
            },
            configureShardNode: (name, melange) =>
            {
                melange.Services.AddSingleton<ILoggerProvider>(_warnings.For(name));
                melange.UseAzureBlobShardStorage(client =>
                {
                    if (severed is not null)
                        client.AddPolicy(severed.For(name), HttpPipelinePosition.PerRetry);
                });
            });
    }

    /// <summary>The nodes that logged EventId 1776, once per time they logged it.</summary>
    private sealed class BetaWarnings
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<string> _nodes = new();

        public IEnumerable<string> Nodes => _nodes;

        public ILoggerProvider For(string node) => new Provider(this, node);

        private sealed class Provider(BetaWarnings warnings, string node) : ILoggerProvider, ILogger
        {
            public ILogger CreateLogger(string categoryName) => this;

            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (eventId.Id == 1776 && logLevel == LogLevel.Warning)
                    warnings._nodes.Enqueue(node);
            }

            public void Dispose()
            {
            }
        }
    }

    /// <summary>Cuts one node off from the storage, as a node that dies before its next append is.</summary>
    private sealed class SeverableTransport
    {
        private volatile string? _severed;

        public void Sever(string node) => _severed = node;

        public HttpPipelinePolicy For(string node) => new Policy(this, node);

        private sealed class Policy(SeverableTransport transport, string node) : HttpPipelinePolicy
        {
            public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
            {
                if (transport._severed == node)
                    throw new IOException("Severed from the storage (injected).");
                ProcessNext(message, pipeline);
            }

            public override ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline) =>
                throw new NotSupportedException();
        }
    }
}
