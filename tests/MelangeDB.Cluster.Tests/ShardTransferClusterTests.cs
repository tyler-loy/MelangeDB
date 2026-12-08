using MelangeDB.Core;
using MelangeDB.Storage.AzureBlob;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// The Azure Blob driver's push and pull (road-to-0.6 phase 39 step 4) between real clusters, against
/// Azurite: a filesystem cluster moves to Azure Blob shard storage and back, and a restored backup
/// reaches Azure. The driver's refusals are TransferTests' (MelangeDB.Storage.AzureBlob.Tests). There
/// is no <c>melange shards push|pull</c> in the 0.6.0 tool: the driver package is not published.
/// </summary>
[Collection(AzureClusterCollection.Name)]
public sealed class ShardTransferClusterTests : IAsyncLifetime
{
    private const string BackupOwnerRole = "melange-backup-owner";
    private readonly string _root = Directory.CreateTempSubdirectory("melange-transfer-").FullName;
    private string _connectionString = "";

    /// <summary>Skips every test here when Azurite cannot run.</summary>
    public async ValueTask InitializeAsync() => _connectionString = await AzuriteForClusters.ConnectionStringAsync();

    public ValueTask DisposeAsync()
    {
        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
        }

        return ValueTask.CompletedTask;
    }

    [Fact]
    public async Task A_filesystem_cluster_moves_to_azure_by_push_and_back_by_pull_with_every_row_epoch_and_originator()
    {
        var world = Path.Combine(_root, "world");
        var container = NewContainer();
        var mobs = new Dictionary<ulong, int> { [11] = 2, [12] = 3, [13] = 4 };
        var originators = new Dictionary<ulong, ushort>();
        var epochs = new Dictionary<ulong, Guid>();

        // A filesystem cluster, stopped.
        await using (var fs = await ClusterFixture.StartAsync(shardNodes: 2, dataRoot: world))
        {
            fs.KeepData = true;
            foreach (var (shard, count) in mobs)
            {
                await fs.EnsureShardOwnedAsync(shard);
                for (var i = 0; i < count; i++)
                    fs.ShardOf(shard).ReducerHost.Call("SpawnMob", ClusterFixture.Caller, (uint)shard, i);
                originators[shard] = Recorded(fs, shard);
                epochs[shard] = fs.ShardOf(shard).Engine.Log.EpochId;
            }

            Assert.NotNull(fs.ShardOf(12).Engine.TakeSnapshot());
        }

        var pushed = Storage(container, "world").Push(Path.Combine(world, "shards"));
        Assert.Equal([11UL, 12UL, 13UL], pushed.Shards.Select(s => s.Shard).Order());
        Assert.Empty(pushed.Skipped);

        // The same hub, its nodes now on Azure storage: each shard is served with what it had.
        await using (var azure = await StartAzureAsync(world, container))
        {
            azure.KeepData = true;
            foreach (var (shard, count) in mobs)
            {
                await azure.EnsureShardOwnedAsync(shard);
                var served = azure.ShardOf(shard);
                Assert.Equal(count, served.Engine.CommittedView.Count<Mob>());
                Assert.Equal(epochs[shard], served.Engine.Log.EpochId);
                Assert.Equal(originators[shard], Recorded(azure, shard));
                Assert.StartsWith(Path.Combine(world, "work"), served.Directory);
            }

            azure.ShardOf(11).ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 11u, 99);
            mobs[11]++;
        }

        // And back, to a filesystem cluster under the same hub's history.
        var back = Path.Combine(_root, "back");
        var pulled = Storage(container, "world").Pull(Path.Combine(back, "shards"));
        Assert.Equal([11UL, 12UL, 13UL], pulled.Shards.Select(s => s.Shard).Order());
        CopyDirectory(Path.Combine(world, "hub"), Path.Combine(back, "hub"));
        await using var again = await ClusterFixture.StartAsync(shardNodes: 2, dataRoot: back);
        foreach (var (shard, count) in mobs)
        {
            await again.EnsureShardOwnedAsync(shard);
            Assert.Equal(count, again.ShardOf(shard).Engine.CommittedView.Count<Mob>());
            Assert.Equal(epochs[shard], again.ShardOf(shard).Engine.Log.EpochId);
            Assert.Equal(originators[shard], Recorded(again, shard));
        }
    }

    [Fact]
    public async Task A_restored_cluster_backup_reaches_azure_by_restoring_into_a_directory_and_pushing_it()
    {
        var ct = TestContext.Current.CancellationToken;
        var archive = Path.Combine(_root, "cluster.mbak");
        ushort first, second;
        await using (var fs = await ClusterFixture.StartAsync(
            shardNodes: 2, extraSettings: new Dictionary<string, string?> { ["MelangeDb:Backup:Enabled"] = "true" }))
        {
            await fs.EnsureShardOwnedAsync(21);
            await fs.EnsureShardOwnedAsync(22);
            first = Recorded(fs, 21);
            second = Recorded(fs, 22);
            fs.HubReducers.Call("BumpGlobal", ClusterFixture.Caller, 7L);
            for (var i = 0; i < 3; i++)
                fs.ShardOf(21).ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 21u, i);
            fs.ShardOf(22).ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 22u, 1);

            using var http = new HttpClient();
            http.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue(
                "Bearer", TestTokens.For("operator", role: BackupOwnerRole));
            var response = await http.GetAsync(new Uri($"http://127.0.0.1:{fs.GatewayUri.Port}/melange/backup"), ct);
            Assert.True(response.IsSuccessStatusCode, await response.Content.ReadAsStringAsync(ct));
            await File.WriteAllBytesAsync(archive, await response.Content.ReadAsByteArrayAsync(ct), ct);
        }

        // The documented path: restore into a directory, push its shards, boot the hub from its hub/.
        var restored = Path.Combine(_root, "restored");
        var summary = MelangeBackup.Restore(archive, restored);
        var container = NewContainer();
        var pushed = Storage(container).Push(Path.Combine(restored, "shards"));
        Assert.Equal([21UL, 22UL], pushed.Shards.Select(s => s.Shard).Order());

        var reborn = Path.Combine(_root, "reborn");
        Directory.CreateDirectory(Path.Combine(reborn, "hub"));
        Directory.Move(Path.Combine(restored, "hub"), Path.Combine(reborn, "hub", "log"));
        await using var azure = await StartAzureAsync(reborn, container, prefix: "");
        Assert.Equal(1, azure.HubEngine.CommittedView.Count<GlobalCounter>());
        await azure.EnsureShardOwnedAsync(21);
        await azure.EnsureShardOwnedAsync(22);
        Assert.Equal(3, azure.ShardOf(21).Engine.CommittedView.Count<Mob>());
        Assert.Equal(1, azure.ShardOf(22).Engine.CommittedView.Count<Mob>());
        Assert.Equal(first, Recorded(azure, 21));
        Assert.Equal(second, Recorded(azure, 22));
        Assert.Equal(summary.Engines.Single(e => e.Key == "shard-21").NewEpoch, azure.ShardOf(21).Engine.Log.EpochId);
        azure.ShardOf(21).ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 21u, 9);
    }

    /// <summary>
    /// The storage a push or a pull reaches: Azurite's connection string, or a real account's endpoint
    /// signed in with DefaultAzureCredential. Requests are retried for 30 s, as a tool nothing waits on can.
    /// </summary>
    private AzureBlobShardStorage Storage(string container, string prefix = "") => new(new ClusterOptions
    {
        ShardStorage = ShardStorageKind.AzureBlob,
        FailureTimeoutMs = 30_000,
        AzureBlob =
        {
            ConnectionString = AzuriteForClusters.Endpoint is null ? _connectionString : "",
            ServiceUri = AzuriteForClusters.Endpoint ?? "",
            Container = container,
            Prefix = prefix,
        },
    });

    private Task<ClusterFixture> StartAzureAsync(string dataRoot, string container, string prefix = "world") =>
        ClusterFixture.StartAsync(
            shardNodes: 2,
            heartbeatMs: 150,
            failureTimeoutMs: 2_000,
            dataRoot: dataRoot,
            configureHubMelange: static melange => melange.UseAzureBlobShardStorage(),
            extraSettings: new Dictionary<string, string?>
            {
                ["MelangeDb:Cluster:ShardStorage"] = "AzureBlob",
                [AzuriteForClusters.AccountKey] = _connectionString,
                ["MelangeDb:Cluster:AzureBlob:Container"] = container,
                ["MelangeDb:Cluster:AzureBlob:Prefix"] = prefix,
                ["MelangeDb:Cluster:AzureBlob:MinAppendIntervalMs"] = "0",
            },
            perNodeSettings: name => new Dictionary<string, string?>
            {
                ["MelangeDb:Cluster:ShardDataPath"] = Path.Combine(dataRoot, "work", name),
            },
            configureShardNode: static (_, melange) => melange.UseAzureBlobShardStorage());

    private static ushort Recorded(ClusterFixture cluster, ulong shard) =>
        OriginatorRecord.Read(Path.Combine(cluster.ShardOf(shard).Directory, "log"))!.Value;

    private static string NewContainer() => "c" + Guid.NewGuid().ToString("N")[..16];

    private static void CopyDirectory(string from, string to)
    {
        Directory.CreateDirectory(to);
        foreach (var file in Directory.EnumerateFiles(from, "*", SearchOption.AllDirectories))
        {
            var target = Path.Combine(to, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target);
        }
    }
}
