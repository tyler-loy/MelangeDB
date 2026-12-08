using MelangeDB.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.Win32.SafeHandles;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// Shards whose logs ship, without Azure (road-to-0.7 phase 41). Since the cost gate only a shipped
/// log takes the async commit path, and in a cluster only the AzureBlob driver ships, whose tests
/// need Docker for Azurite. This storage keeps the shards in the fixture's shared directory, as the
/// filesystem driver does, but hands every shard's log a shipper, so each shard is a shipped log:
/// its reducer calls, handoff steps and scheduled fires take the async path. It calls itself
/// <see cref="ShardStorageKind.AzureBlob"/> only so a node resolves it from the services; nothing
/// else about Azure is involved.
/// </summary>
internal sealed class ShippedClusterStorage : IClusterStorage
{
    public Task PrepareAsync() => Task.CompletedTask;

    public void Configure(string root, string nodeName, IDictionary<string, string?> settings) =>
        settings["MelangeDb:Cluster:ShardStorage"] = "AzureBlob";

    public void Register(MelangeDbBuilder melange) =>
        melange.Services.AddSingleton<IShardStorage>(provider => new ShippedShardStorage(
            new FileSystemShardStorage(provider.GetRequiredService<IOptionsMonitor<MelangeDbOptions>>().CurrentValue.Cluster.ShardDataPath)));

    /// <summary>The filesystem driver, with every store's log shipped to <see cref="AcceptingShipper"/>.</summary>
    private sealed class ShippedShardStorage(FileSystemShardStorage inner) : IShardStorage
    {
        public ShardStorageKind Kind => ShardStorageKind.AzureBlob;

        public IShardStore Open(ShardStoreRequest request) => new ShippedStore(inner.Open(request));

        public string? ReadIdentity() => inner.ReadIdentity();

        public IReadOnlyList<ulong> ListShards() => inner.ListShards();

        public IReadOnlyList<StoredShardFile> ReadPublishedFiles(string relativePath) => inner.ReadPublishedFiles(relativePath);

        public ulong? ReserveOriginator(ulong shard, ushort originator) => inner.ReserveOriginator(shard, originator);

        public IShardCopy? Read(ulong shard, string scratchDirectory) => inner.Read(shard, scratchDirectory);

        public IShardMirror? Follow(ulong shard, string shardDataPath) => inner.Follow(shard, shardDataPath);

        public bool Delete(ulong shard, long term) => inner.Delete(shard, term);
    }

    private sealed class ShippedStore(IShardStore inner) : IShardStore
    {
        public string Directory => inner.Directory;

        public IShardLogShipper? LogShipper { get; } = new AcceptingShipper();

        public void PublishFile(string relativePath) => inner.PublishFile(relativePath);

        public void SaveFile(string relativePath, ulong requiredLsn) => inner.SaveFile(relativePath, requiredLsn);

        public byte[]? ReadStoredFile(string relativePath) => inner.ReadStoredFile(relativePath);

        public void AppendToFile(string relativePath, ReadOnlyMemory<byte> appended) => inner.AppendToFile(relativePath, appended);

        public void PublishSnapshot(ulong lsn) => inner.PublishSnapshot(lsn);

        public void Flush() => inner.Flush();

        public void Dispose() => inner.Dispose();
    }

    /// <summary>
    /// Accepts every shipment after a short wait, as a remote storage answers after a round trip, so
    /// a caller on the async path really does await. The log's own file stays the data.
    /// </summary>
    private sealed class AcceptingShipper : IShardLogShipper
    {
        public void Pace()
        {
        }

        public void Ship(SafeFileHandle file, long from, long to, ulong lastLsn) => Thread.Sleep(2);

        public void Truncate(ulong baseLsn)
        {
        }
    }
}

public sealed class ShippedSharedClusterFixture : SharedClusterFixture
{
    private protected override IClusterStorage? Storage { get; } = new ShippedClusterStorage();
}

[CollectionDefinition("shipped-cluster-acceptance")]
public sealed class ShippedClusterAcceptanceCollection : ICollectionFixture<ShippedSharedClusterFixture>;

[Collection("shipped-cluster-acceptance")]
public sealed class ShippedClusterAcceptanceTests(ShippedSharedClusterFixture shared) : ClusterAcceptanceTests(shared)
{
    private readonly ClusterFixture _shipped = shared.Cluster;

    [Fact]
    public async Task Every_shard_here_is_on_the_async_path()
    {
        await _shipped.EnsureShardOwnedAsync(1);
        var shard = _shipped.ShardOf(1);
        Assert.True(shard.Engine.IsLogShipped);
        Assert.True(shard.Engine.AsyncCommit);
        Assert.False(_shipped.HubEngine.AsyncCommit); // The hub's log is local.
    }
}

public sealed class ShippedHandoffRecoveryTests : HandoffRecoveryTests
{
    private protected override IClusterStorage? Storage { get; } = new ShippedClusterStorage();
}

public sealed class ShippedHandoffSchedulingTests : HandoffSchedulingTests
{
    private protected override IClusterStorage? Storage { get; } = new ShippedClusterStorage();
}

public sealed class ShippedSeamlessMigrationTests : SeamlessMigrationTests
{
    private protected override IClusterStorage? Storage { get; } = new ShippedClusterStorage();
}

public sealed class ShippedCrossShardInteractionTests : CrossShardInteractionTests
{
    private protected override IClusterStorage? Storage { get; } = new ShippedClusterStorage();
}

public sealed class ShippedBorderReplicationTests : BorderReplicationTests
{
    private protected override IClusterStorage? Storage { get; } = new ShippedClusterStorage();
}
