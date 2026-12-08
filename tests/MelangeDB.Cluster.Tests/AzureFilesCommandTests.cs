using MelangeDB.Cli;
using MelangeDB.Core;
using MelangeDB.Storage.Azure;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// <c>melange shards push|pull --azure-files</c> (road-to-0.6 phase 40), run as the command: its
/// parsing, output and exit codes. On the in-memory share the command is handed a storage over it
/// (the command's one seam), built from the settings its arguments named. On a real share
/// (<see cref="FilesForClusters"/>) the command builds the storage itself, from the endpoint or a
/// connection string's variable, as an operator runs it; every place a test used is removed after.
/// </summary>
[Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesCommandTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("melange-files-command-").FullName;
    private readonly string _variable = "MELANGE_TEST_SHARD_FILES_" + Guid.NewGuid().ToString("N")[..8].ToUpperInvariant();
    private readonly List<string> _places = [];
    private readonly List<ClusterOptions> _built = [];

    // In memory the variable holds a connection string the in-memory share never reads; the command
    // only has to carry it to the settings.
    private readonly string _connectionString = FilesForClusters.ConnectionString
        ?? "DefaultEndpointsProtocol=https;AccountName=melangefake;AccountKey=ZmFrZQ==;EndpointSuffix=core.windows.net";

    public AzureFilesCommandTests() => Environment.SetEnvironmentVariable(_variable, _connectionString);

    public void Dispose()
    {
        Environment.SetEnvironmentVariable(_variable, null);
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

    /// <summary>What <c>--azure-files</c> is given: a real account's endpoint, or the connection string's variable.</summary>
    private string Account => FilesForClusters.Endpoint ?? $"env:{_variable}";

    [Fact]
    public async Task A_filesystem_cluster_moves_to_the_share_by_push_and_back_by_pull_with_every_row_epoch_and_originator()
    {
        var place = NewPlace();
        var world = Path.Combine(_root, "world");
        var (mobs, originators, epochs) = await BuildWorldAsync(world);

        var (pushed, pushOutput) = RunOn(place, "push", Path.Combine(world, "shards"), "--azure-files", Account, "--share", FilesForClusters.ShareName, "--prefix", Prefix(place));
        Assert.True(pushed == 0, pushOutput);
        Assert.Contains("Pushed 3 shard(s)", pushOutput);
        Assert.Contains($"share '{FilesForClusters.ShareName}', prefix '{Prefix(place)}'", pushOutput);
        Assert.Contains("Cluster:ShardStorage = AzureFiles", pushOutput);
        AssertBuiltFromTheArguments(place);

        // The same hub, its nodes now on the share: each shard is served with what it had.
        await using (var files = await StartFilesAsync(world, place))
        {
            files.KeepData = true;
            foreach (var (shard, count) in mobs)
            {
                await files.EnsureShardOwnedAsync(shard);
                var served = files.ShardOf(shard);
                Assert.Equal(count, served.Engine.CommittedView.Count<Mob>());
                Assert.Equal(epochs[shard], served.Engine.Log.EpochId);
                Assert.Equal(originators[shard], Recorded(files, shard));
                Assert.StartsWith(Path.Combine(world, "work"), served.Directory);
            }

            files.ShardOf(11).ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 11u, 99);
            mobs[11]++;
        }

        // And back, to a filesystem cluster under the same hub's history.
        var back = Path.Combine(_root, "back");
        var (pulled, pullOutput) = RunOn(place, "pull", "--azure-files", Account, "--share", FilesForClusters.ShareName, "--prefix", Prefix(place), "-o", Path.Combine(back, "shards"));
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
    public async Task A_push_and_then_a_pull_give_back_the_same_published_files_and_the_same_log()
    {
        var place = NewPlace();
        var world = Path.Combine(_root, "world");
        await BuildWorldAsync(world);
        var source = Path.Combine(world, "shards");

        var (pushed, pushOutput) = RunOn(place, "push", source, "--azure-files", Account, "--share", FilesForClusters.ShareName, "--prefix", Prefix(place));
        Assert.True(pushed == 0, pushOutput);
        var pulledPath = Path.Combine(_root, "pulled");
        var (pulled, pullOutput) = RunOn(place, "pull", "--azure-files", Account, "--share", FilesForClusters.ShareName, "--prefix", Prefix(place), "-o", pulledPath);
        Assert.True(pulled == 0, pullOutput);
        Assert.Contains($"Pulled 3 shard(s) from share '{FilesForClusters.ShareName}', prefix '{Prefix(place)}' into {Path.GetFullPath(pulledPath)}.", pullOutput);
        foreach (var shard in new[] { 11, 12, 13 })
            Assert.Contains($"  shard-{shard}: term ", pullOutput);

        AssertSameShards(source, pulledPath);
    }

    [Fact]
    public async Task A_push_stopped_part_way_exits_with_its_cause_and_finishes_when_run_again()
    {
        var place = NewPlace();
        var world = Path.Combine(_root, "world");
        var (mobs, _, epochs) = await BuildWorldAsync(world);
        var source = Path.Combine(world, "shards");
        string[] push = ["push", source, "--azure-files", Account, "--share", FilesForClusters.ShareName, "--prefix", Prefix(place)];
        string[] pull = ["pull", "--azure-files", Account, "--share", FilesForClusters.ShareName, "--prefix", Prefix(place), "-o", Path.Combine(_root, "pulled", "shards")];

        // Shard 12's files arrive, and its manifest does not: the share refuses the rename that names it.
        var (stopped, stoppedOutput) = RunOver(place, push, (call, path, _) =>
        {
            if (call == "rename" && path.Contains("shard-12/manifest.tmp-", StringComparison.Ordinal))
                throw InterceptedShare.Refusal();
        });
        Assert.True(stopped == 1, stoppedOutput);
        Assert.Contains("melange shards push: Not authorized (injected).", stoppedOutput, StringComparison.Ordinal);
        Assert.DoesNotContain("Pushed", stoppedOutput);

        // The share says the push is unfinished: nothing pulls from it.
        var (refused, refusedOutput) = RunOn(place, pull);
        Assert.True(refused == 1, refusedOutput);
        Assert.Contains("has not finished", refusedOutput);
        Assert.False(Directory.Exists(Path.Combine(_root, "pulled", "shards")));

        // Run again, it keeps what arrived whole and writes the rest.
        var (finished, finishedOutput) = RunOn(place, push);
        Assert.True(finished == 0, finishedOutput);
        Assert.Contains("Pushed 3 shard(s)", finishedOutput);

        var (pulled, pullOutput) = RunOn(place, pull);
        Assert.True(pulled == 0, pullOutput);
        AssertSameShards(source, Path.Combine(_root, "pulled", "shards"));

        // And a cluster over the share serves every row.
        await using var files = await StartFilesAsync(world, place);
        foreach (var (shard, count) in mobs)
        {
            await files.EnsureShardOwnedAsync(shard);
            Assert.Equal(count, files.ShardOf(shard).Engine.CommittedView.Count<Mob>());
            Assert.Equal(epochs[shard], files.ShardOf(shard).Engine.Log.EpochId);
        }
    }

    [Fact]
    public async Task A_share_that_holds_a_shard_is_refused_and_left_as_it_was()
    {
        var place = NewPlace();
        var world = Path.Combine(_root, "world");
        await BuildWorldAsync(world);
        string[] push = ["push", Path.Combine(world, "shards"), "--azure-files", Account, "--share", FilesForClusters.ShareName, "--prefix", Prefix(place)];
        Assert.Equal(0, RunOn(place, push).Code);

        var (again, output) = RunOn(place, push);
        Assert.True(again == 1, output);
        Assert.Contains("already holds shard(s)", output);

        var (missing, missingOutput) = RunOn(place, "push", Path.Combine(_root, "missing"), "--azure-files", Account, "--share", FilesForClusters.ShareName, "--prefix", Prefix(place));
        Assert.Equal(1, missing);
        Assert.Contains("does not exist", missingOutput);
    }

    [Fact]
    public void A_secret_on_the_command_line_an_unset_variable_and_two_accounts_are_refused()
    {
        var pulled = Path.Combine(_root, "pulled");

        var (inline, inlineOutput) = Run("pull", "--azure-files", "DefaultEndpointsProtocol=https;AccountName=a;AccountKey=b", "-o", pulled);
        Assert.Equal(2, inline);
        Assert.Contains("never goes on the command line", inlineOutput);
        Assert.Contains("--azure-files", inlineOutput);

        var (sas, sasOutput) = Run("pull", "--azure-files", "https://a.file.core.windows.net/?sv=1&sig=2", "-o", pulled);
        Assert.Equal(2, sas);
        Assert.Contains("SAS token", sasOutput);

        var (unset, unsetOutput) = Run("pull", "--azure-files", "env:MELANGE_TEST_NOT_SET_" + Guid.NewGuid().ToString("N"), "-o", pulled);
        Assert.Equal(2, unset);
        Assert.Contains("is not set", unsetOutput);

        var (other, otherOutput) = Run("pull", "--azure-files", "something", "-o", pulled);
        Assert.Equal(2, other);
        Assert.Contains("file endpoint", otherOutput);

        // One account, of one kind; a share only with Azure Files.
        Assert.Equal(2, Run("pull", "--azure-files", "env:X", "--azure-blob", "env:Y", "-o", pulled).Code);
        Assert.Equal(2, Run("pull", "--azure-blob", "env:Y", "--share", "s", "-o", pulled).Code);
        Assert.Equal(2, Run("push", "--azure-files", "env:X").Code);
        Assert.False(Directory.Exists(pulled));
    }

    /// <summary>The command, as an operator runs it, with no share behind it: for arguments refused before any is reached.</summary>
    private static (int Code, string Output) Run(params string[] args)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var code = ShardsCommand.Run(args, output, error);
        return (code, output + error.ToString());
    }

    /// <summary>
    /// The command over the place's share: on a real share as an operator runs it, building the storage
    /// from its arguments; in memory with the storage it built from its arguments put over the place's
    /// in-memory share.
    /// </summary>
    private (int Code, string Output) RunOn(string place, params string[] args)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var code = FilesForClusters.Real
            ? ShardsCommand.Run(args, output, error)
            : ShardsCommand.Run(args, output, error, cluster =>
            {
                _built.Add(cluster);
                return new AzureFilesShardStorage(cluster, null, FilesForClusters.ShareFor(place));
            });
        return (code, output + error.ToString());
    }

    /// <summary>The command over the place's share, real or in memory, with every call to it passing <paramref name="before"/> first.</summary>
    private static (int Code, string Output) RunOver(string place, string[] args, Action<string, string, string?> before)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var code = ShardsCommand.Run(args, output, error, cluster =>
            new AzureFilesShardStorage(cluster, null, new InterceptedShare(FilesForClusters.ShareFor(place), before)));
        return (code, output + error.ToString());
    }

    /// <summary>In memory: the settings the command built name the share, the prefix and the variable's connection string.</summary>
    private void AssertBuiltFromTheArguments(string place)
    {
        if (FilesForClusters.Real)
            return;
        var built = Assert.Single(_built);
        Assert.Equal(ShardStorageKind.AzureFiles, built.ShardStorage);
        Assert.Equal(FilesForClusters.ShareName, built.AzureFiles.Share);
        Assert.Equal(Prefix(place), built.AzureFiles.Prefix);
        Assert.Equal(_connectionString, built.AzureFiles.ConnectionString);
        Assert.Equal("", built.AzureFiles.ServiceUri);
        Assert.Equal(30_000, built.FailureTimeoutMs);
    }

    /// <summary>A stopped filesystem cluster with three shards of mobs, one of them snapshotted.</summary>
    private static async Task<(Dictionary<ulong, int> Mobs, Dictionary<ulong, ushort> Originators, Dictionary<ulong, Guid> Epochs)> BuildWorldAsync(string world)
    {
        var mobs = new Dictionary<ulong, int> { [11] = 2, [12] = 3, [13] = 4 };
        var originators = new Dictionary<ulong, ushort>();
        var epochs = new Dictionary<ulong, Guid>();
        await using var fs = await ClusterFixture.StartAsync(shardNodes: 2, dataRoot: world);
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
        return (mobs, originators, epochs);
    }

    /// <summary>
    /// Every shard of <paramref name="expected"/> is in <paramref name="actual"/> as recovery reads it:
    /// the same term, LSNs and originator, the same published, saved and appended files byte for byte,
    /// the same snapshot, and the same log records.
    /// </summary>
    private static void AssertSameShards(string expected, string actual)
    {
        var shards = Directory.GetDirectories(expected, "shard-*").Select(Path.GetFileName).Order(StringComparer.Ordinal).ToList();
        Assert.Equal(3, shards.Count);
        Assert.Equal(shards, Directory.GetDirectories(actual, "shard-*").Select(Path.GetFileName).Order(StringComparer.Ordinal));
        foreach (var shard in shards)
        {
            using var source = ShardDirectoryReader.Open(Path.Combine(expected, shard!), 1 << 20);
            using var pulled = ShardDirectoryReader.Open(Path.Combine(actual, shard!), 1 << 20);
            Assert.Equal(source.Term, pulled.Term);
            Assert.Equal(source.BaseLsn, pulled.BaseLsn);
            Assert.Equal(source.HeadLsn, pulled.HeadLsn);
            Assert.Equal(source.Originator, pulled.Originator);
            Assert.NotEmpty(source.Published);
            Assert.Equal(source.Published, pulled.Published);
            Assert.Equal(source.Saved, pulled.Saved);
            Assert.Equal(source.Appended, pulled.Appended);
            foreach (var file in source.Published.Concat(source.Saved).Concat(source.Appended))
                Assert.Equal(File.ReadAllBytes(Path.Combine(source.Directory, file)), File.ReadAllBytes(Path.Combine(pulled.Directory, file)));
            Assert.Equal(shard == "shard-12", source.Snapshot is not null);
            Assert.Equal(source.Snapshot?.Lsn, pulled.Snapshot?.Lsn);
            if (source.Snapshot is { } snapshot)
                Assert.Equal(File.ReadAllBytes(snapshot.Path), File.ReadAllBytes(pulled.Snapshot!.Path));
            if (source.Snapshot is null)
                Assert.NotEmpty(source.Log);
            Assert.Equal(Records(source), Records(pulled));
        }
    }

    /// <summary>The log's records, every frame in log order.</summary>
    private static byte[] Records(ShardDirectoryReader reader)
    {
        using var all = new MemoryStream();
        foreach (var run in reader.Log)
        {
            using var file = File.OpenRead(run.Path);
            file.Position = run.From;
            var bytes = new byte[run.To - run.From];
            file.ReadExactly(bytes);
            all.Write(bytes);
        }

        return all.ToArray();
    }

    private string NewPlace()
    {
        var place = Path.Combine(_root, "share-" + Guid.NewGuid().ToString("N")[..8]);
        _places.Add(place);
        return place;
    }

    /// <summary>The directory a test's shards go under: <c>world</c>, inside the place's own on a real share.</summary>
    private static string Prefix(string place) =>
        string.Join('/', new[] { FilesForClusters.PrefixFor(place), "world" }.Where(static p => p.Length > 0));

    private static Task<ClusterFixture> StartFilesAsync(string dataRoot, string place)
    {
        var share = FilesForClusters.ShareFor(place);
        return ClusterFixture.StartAsync(
            shardNodes: 2,
            heartbeatMs: 150,
            failureTimeoutMs: 2_000,
            dataRoot: dataRoot,
            configureHubMelange: melange => FilesForClusters.Register(melange, share),
            extraSettings: new Dictionary<string, string?>
            {
                ["MelangeDb:Cluster:ShardStorage"] = "AzureFiles",
                ["MelangeDb:Cluster:AzureFiles:Share"] = FilesForClusters.ShareName,
                ["MelangeDb:Cluster:AzureFiles:Prefix"] = Prefix(place),
                ["MelangeDb:Cluster:AzureFiles:MinAppendIntervalMs"] = "0",
                ["MelangeDb:Cluster:AzureFiles:SegmentBytes"] = FilesForClusters.SegmentBytes,
            },
            perNodeSettings: name => new Dictionary<string, string?>
            {
                ["MelangeDb:Cluster:ShardDataPath"] = Path.Combine(dataRoot, "work", name),
            },
            configureShardNode: (_, melange) => FilesForClusters.Register(melange, share));
    }

    private static ushort Recorded(ClusterFixture cluster, ulong shard) =>
        OriginatorRecord.Read(Path.Combine(cluster.ShardOf(shard).Directory, "log"))!.Value;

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
