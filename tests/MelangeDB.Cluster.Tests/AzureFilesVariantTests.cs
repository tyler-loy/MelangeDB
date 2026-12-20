using System.Collections.Concurrent;

namespace MelangeDB.Cluster.Tests;

// The failover, replica, catch-up and handoff tests again, with every shard on Azure Files storage
// (road-to-0.6 phase 40), on an in-memory share unless a real one is configured. Each class here is
// its base's tests, unchanged, on the other driver.

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesFailoverTests : FailoverTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesReplicaPlacementTests : ReplicaPlacementTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesReplicaCatchUpTests : ReplicaCatchUpTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesReplicaResubscribeTests : ReplicaResubscribeTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesReplicationGapTests : ReplicationGapTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesTruncationRecoveryTests : TruncationRecoveryTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();

    /// <summary>
    /// With shard storage elsewhere truncation is held to the <em>stored</em> forwarder cursor and
    /// borrowed sidecar: the next owner starts from those. Both are stored here first, the sidecar by
    /// a decision that writes it.
    /// </summary>
    private protected override async Task SettleForTruncationAsync(ShardRuntime shard)
    {
        await base.SettleForTruncationAsync(shard);
        shard.Engine.TakeSnapshot();
        shard.Engine.FlushShardStore();
    }
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesHandoffRecoveryTests : HandoffRecoveryTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesHandoffSchedulingTests : HandoffSchedulingTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesSeamlessMigrationTests : SeamlessMigrationTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesSeamlessWalkTests : SeamlessWalkTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesFenceStepZeroTests : FenceStepZeroTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesDrainTests : DrainTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesGatewayFailoverTests : GatewayFailoverTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesShardEngineFailureTests : ShardEngineFailureTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesCrossShardInteractionTests : CrossShardInteractionTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesBorderReplicationTests : BorderReplicationTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesBorderResetPartTests : BorderResetPartTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureFilesDetectionTests : DetectionTests
{
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

public sealed class AzureFilesSharedClusterFixture : SharedClusterFixture
{
    /// <summary>Every write to a log segment the nodes make: its path and the name of the thread that made it.</summary>
    internal ConcurrentQueue<(string Path, string? Thread)> LogWrites { get; } = new();

    private protected override IClusterStorage? Storage { get; }

    public AzureFilesSharedClusterFixture() => Storage = new FilesClusterStorage(share => new InterceptedShare(share, (call, path, _) =>
    {
        if (call == "write" && path.Contains("/log/", StringComparison.Ordinal))
            LogWrites.Enqueue((path, Thread.CurrentThread.Name));
    }));
}

[Xunit.CollectionDefinition("azure-files-cluster-acceptance", DisableParallelization = true)]
public sealed class AzureFilesClusterAcceptanceCollection : Xunit.ICollectionFixture<AzureFilesSharedClusterFixture>;

[Xunit.Collection("azure-files-cluster-acceptance")]
public sealed class AzureFilesClusterAcceptanceTests(AzureFilesSharedClusterFixture shared) : ClusterAcceptanceTests(shared)
{
    private readonly ClusterFixture _files = shared.Cluster;

    /// <summary>A shard on Azure Files ships its log, so it takes road-to-0.7 phase 41's async commit path.</summary>
    [Xunit.Fact]
    public async Task Every_shard_on_Azure_Files_is_on_the_async_path()
    {
        await _files.EnsureShardOwnedAsync(1);
        var shard = _files.ShardOf(1);
        Xunit.Assert.True(shard.Engine.IsLogShipped);
        Xunit.Assert.True(shard.Engine.AsyncCommit);
        Xunit.Assert.False(_files.HubEngine.AsyncCommit); // The hub's log is local.
    }

    /// <summary>
    /// The log is written to the share by its ship loop alone: never by the committing caller, and never
    /// by the storage's own threads (StorageWorkers), which prepare segments, upload saved files and
    /// refresh replicas but do not ship. So no record is sent twice, and a caller's thread waits for nothing.
    /// </summary>
    [Xunit.Fact]
    public async Task A_commits_log_writes_reach_the_share_from_the_ship_loop_only()
    {
        var owner = await _files.EnsureShardOwnedAsync(14);
        var shard = owner.Runtime.TryGetShard(new ShardKey(14))!;
        await _files.QuiesceAsync();
        var root = "shard-14/log/";
        shared.LogWrites.Clear();

        for (var i = 0; i < 5; i++)
            Xunit.Assert.True(shard.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 14u, 10 + i) > 0);

        var writes = shared.LogWrites.Where(w => w.Path.Contains(root, StringComparison.Ordinal)).ToList();
        Xunit.Assert.NotEmpty(writes);
        Xunit.Assert.All(writes, w => Xunit.Assert.Equal("MelangeDB log shipper", w.Thread));
    }
}
