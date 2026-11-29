using MelangeDB.Cli;
using MelangeDB.Core;
using MelangeDB.Storage.AzureBlob;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// <c>melange shards push|pull</c> (road-to-0.6 phase 39 step 4), run as the command against Azurite:
/// a filesystem cluster moves to Azure Blob shard storage and back, a restored backup reaches Azure,
/// and the command refuses what would lose or mix data, or put a secret on its command line.
/// </summary>
[Collection(AzureClusterCollection.Name)]
public sealed class ShardTransferClusterTests : IAsyncLifetime
{
    private const string BackupOwnerRole = "melange-backup-owner";
    private readonly string _root = Directory.CreateTempSubdirectory("melange-transfer-").FullName;
    private readonly string _variable = "MELANGE_TEST_SHARD_BLOBS_" + Guid.NewGuid().ToString("N")[..8].ToUpperInvariant();
    private string _connectionString = "";

    /// <summary>Skips every test here when Azurite cannot run.</summary>
    public async ValueTask InitializeAsync()
    {
        _connectionString = await AzuriteForClusters.ConnectionStringAsync();
        Environment.SetEnvironmentVariable(_variable, _connectionString);
    }

    public ValueTask DisposeAsync()
    {
        Environment.SetEnvironmentVariable(_variable, null);
        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>What <c>--azure-blob</c> is given: the connection string's variable, or a real account's endpoint.</summary>
    private string Account => AzuriteForClusters.Endpoint ?? $"env:{_variable}";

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

        var (pushed, pushOutput) = Run("push", Path.Combine(world, "shards"), "--azure-blob", Account, "--container", container, "--prefix", "world");
        Assert.True(pushed == 0, pushOutput);
        Assert.Contains("Pushed 3 shard(s)", pushOutput);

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
        var (pulled, pullOutput) = Run("pull", "--azure-blob", Account, "--container", container, "--prefix", "world", "-o", Path.Combine(back, "shards"));
        Assert.True(pulled == 0, pullOutput);
        Assert.Contains("Pulled 3 shard(s)", pullOutput);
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
        var (pushed, output) = Run("push", Path.Combine(restored, "shards"), "--azure-blob", Account, "--container", container);
        Assert.True(pushed == 0, output);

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

    [Fact]
    public void The_command_refuses_a_missing_directory_a_container_that_holds_a_shard_and_a_secret_on_its_command_line()
    {
        var container = NewContainer();
        var (missing, missingOutput) = Run("push", Path.Combine(_root, "missing"), "--azure-blob", Account, "--container", container);
        Assert.Equal(1, missing);
        Assert.Contains("does not exist", missingOutput);

        // A shard of the container's own, and one to push: the container is not overwritten.
        var storage = new AzureBlobShardStorage(new ClusterOptions
        {
            ShardStorage = ShardStorageKind.AzureBlob,
            AzureBlob =
            {
                ConnectionString = AzuriteForClusters.Endpoint is null ? _connectionString : "",
                ServiceUri = AzuriteForClusters.Endpoint ?? "",
                Container = container,
            },
        });
        storage.Open(new ShardStoreRequest
        {
            Shard = 7,
            Term = 1,
            Options = new MelangeDbOptions { Cluster = { ShardDataPath = Path.Combine(_root, "direct") } },
        }).Dispose();
        var source = Path.Combine(_root, "source");
        Directory.CreateDirectory(Path.Combine(source, "shard-1", "log"));
        File.WriteAllBytes(Path.Combine(source, "shard-1", "log", "melange.log"), []);
        var (held, heldOutput) = Run("push", source, "--azure-blob", Account, "--container", container);
        Assert.Equal(1, held);
        Assert.Contains("already holds shard(s) 7", heldOutput);
        Assert.Equal([7UL], storage.ListShards());

        // A connection string or a SAS token never goes on the command line; an unset variable is named.
        var (inline, inlineOutput) = Run("push", source, "--azure-blob", "DefaultEndpointsProtocol=https;AccountName=a;AccountKey=b", "--container", container);
        Assert.Equal(2, inline);
        Assert.Contains("never goes on the command line", inlineOutput);
        var (sas, sasOutput) = Run("pull", "--azure-blob", "https://a.blob.core.windows.net/?sv=1&sig=2", "-o", Path.Combine(_root, "pulled"));
        Assert.Equal(2, sas);
        Assert.Contains("SAS token", sasOutput);
        var (unset, unsetOutput) = Run("pull", "--azure-blob", "env:MELANGE_TEST_NOT_SET_" + Guid.NewGuid().ToString("N"), "-o", Path.Combine(_root, "pulled"));
        Assert.Equal(2, unset);
        Assert.Contains("is not set", unsetOutput);
        Assert.False(Directory.Exists(Path.Combine(_root, "pulled")));

        Assert.Equal(2, Run("push", "--azure-blob", Account).Code);
        Assert.Equal(2, Run("pull", source, "--azure-blob", Account).Code);
    }

    private static (int Code, string Output) Run(params string[] args)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var code = ShardsCommand.Run(args, output, error);
        return (code, output + error.ToString());
    }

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
