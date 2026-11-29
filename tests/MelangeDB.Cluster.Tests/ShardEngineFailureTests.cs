using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// A shard whose engine closed itself to writes (its hot store failed to apply a committed record,
/// or its commit log was poisoned) would refuse every write while its node, heartbeating normally,
/// kept the lease. The node closes it and reopens it on the next heartbeat, rebuilding its state
/// from the shard's log, as a restart would, scoped to the one shard.
/// </summary>
public class ShardEngineFailureTests
{
    /// <summary>Where this class's clusters keep their shards; overridden to run it on another storage.</summary>
    private protected virtual IClusterStorage? Storage => null;

    /// <summary>
    /// The suite runs on the store MELANGE_TEST_PAGED_STORE asks for, not quietly in memory: a
    /// shard's store reports paged logs, with their live bytes, only when paged.
    /// </summary>
    [Fact]
    public async Task Shards_run_on_the_hot_store_the_suite_was_asked_for()
    {
        await using var fixture = await ClusterFixture.StartAsync(storage: Storage, shardNodes: 1);
        var node = await fixture.EnsureShardOwnedAsync(73);
        var logs = node.Runtime.TryGetShard(new ShardKey(73))!.Engine.HotStore.Statistics().Logs;
        if (ClusterFixture.PagedStoreRequested)
            Assert.Contains(logs, static log => log.LiveBytes >= 0);
        else
            Assert.Empty(logs);
    }

    [Fact]
    public async Task A_shard_whose_engine_closed_itself_is_reopened_from_its_log()
    {
        await using var fixture = await ClusterFixture.StartAsync(storage: Storage, shardNodes: 1);
        var key = new ShardKey(72);
        var node = await fixture.EnsureShardOwnedAsync(72);
        for (var i = 0; i < 5; i++)
        {
            await fixture.Coordinator.ExecuteOnShardAsync(
                key, nameof(ClusterReducers.SpawnMob), ClusterFixture.Caller, [72u, i], TestContext.Current.CancellationToken);
        }

        var failed = node.Runtime.TryGetShard(key)!;
        failed.Engine.FailProjectionForTest(new IOException("injected: the hot store's disk failed"));

        await ClusterFixture.WaitUntilAsync(
            () => node.Runtime.TryGetShard(key) is { } current && !ReferenceEquals(current, failed) && current.Engine.ProjectionFailure is null,
            "the node reopened the failed shard");

        var reopened = node.Runtime.TryGetShard(key)!;
        Assert.Equal(5, reopened.Engine.CommittedView.Count<Mob>());
        await fixture.Coordinator.ExecuteOnShardAsync(
            key, nameof(ClusterReducers.SpawnMob), ClusterFixture.Caller, [72u, 5], TestContext.Current.CancellationToken);
        Assert.Equal(6, node.Runtime.TryGetShard(key)!.Engine.CommittedView.Count<Mob>());
    }
}
