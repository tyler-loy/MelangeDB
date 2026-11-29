namespace MelangeDB.Cluster.Tests;

// The failover, replica, catch-up and handoff tests again, with every shard on Azure Blob storage
// (road-to-0.6 phase 39). Each class here is its base's tests, unchanged, on the other driver.

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobFailoverTests : FailoverTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobReplicaPlacementTests : ReplicaPlacementTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobReplicaCatchUpTests : ReplicaCatchUpTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobReplicaResubscribeTests : ReplicaResubscribeTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobReplicationGapTests : ReplicationGapTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobTruncationRecoveryTests : TruncationRecoveryTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();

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
public sealed class AzureBlobHandoffRecoveryTests : HandoffRecoveryTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobHandoffSchedulingTests : HandoffSchedulingTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobSeamlessMigrationTests : SeamlessMigrationTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobSeamlessWalkTests : SeamlessWalkTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobFenceStepZeroTests : FenceStepZeroTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobDrainTests : DrainTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobGatewayFailoverTests : GatewayFailoverTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobShardEngineFailureTests : ShardEngineFailureTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobCrossShardInteractionTests : CrossShardInteractionTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobBorderReplicationTests : BorderReplicationTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobBorderResetPartTests : BorderResetPartTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobDetectionTests : DetectionTests
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

public sealed class AzureBlobSharedClusterFixture : SharedClusterFixture
{
    private protected override IClusterStorage? Storage { get; } = new AzureClusterStorage();
}

[Xunit.CollectionDefinition("azure-cluster-acceptance", DisableParallelization = true)]
public sealed class AzureBlobClusterAcceptanceCollection : Xunit.ICollectionFixture<AzureBlobSharedClusterFixture>;

[Xunit.Collection("azure-cluster-acceptance")]
public sealed class AzureBlobClusterAcceptanceTests(AzureBlobSharedClusterFixture shared) : ClusterAcceptanceTests(shared);
