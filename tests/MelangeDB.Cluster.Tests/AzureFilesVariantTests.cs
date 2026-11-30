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
    private protected override IClusterStorage? Storage { get; } = new FilesClusterStorage();
}

[Xunit.CollectionDefinition("azure-files-cluster-acceptance", DisableParallelization = true)]
public sealed class AzureFilesClusterAcceptanceCollection : Xunit.ICollectionFixture<AzureFilesSharedClusterFixture>;

[Xunit.Collection("azure-files-cluster-acceptance")]
public sealed class AzureFilesClusterAcceptanceTests(AzureFilesSharedClusterFixture shared) : ClusterAcceptanceTests(shared);
