using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// A shard that stays open across a new hub link keeps following the hub's Replicated tables. The
/// hub runs one Replicated stream per subscribed link, and it ends with the link. A node remembered
/// what it had subscribed from across links, so on the new one it never asked again: after a hub
/// restart or a dropped link, its Replicated tables stopped changing until its shard set did. The
/// rolling-upgrade suite found it at its first hub restart (road-to-0.6 phase 35).
/// </summary>
public class ReplicaResubscribeTests
{
    /// <summary>Where this class's clusters keep their shards; overridden to run it on another storage.</summary>
    private protected virtual IClusterStorage? Storage => null;

    [Fact]
    public async Task A_shard_kept_open_across_a_new_hub_link_still_receives_Replicated_writes()
    {
        await using var cluster = await ClusterFixture.StartAsync(storage: Storage, shardNodes: 1);
        var owner = await cluster.EnsureShardOwnedAsync(60);
        cluster.HubReducers.Call("UpsertItemDef", ClusterFixture.Caller, 1L, "before");
        await ClusterFixture.WaitUntilAsync(
            () => cluster.ShardOf(60).Engine.CommittedView.Find<ItemDef>(1L) is not null,
            "the first Replicated row on the shard");

        var authentications = Authentications(owner);
        owner.Runtime.DropHubLink();
        await ClusterFixture.WaitUntilAsync(
            () => Authentications(owner) > authentications && cluster.Hub.HasLiveLink(owner.Name),
            "the node back on a new hub link");

        // The shard never closed: the same engine, so nothing about its shard set changed.
        cluster.HubReducers.Call("UpsertItemDef", ClusterFixture.Caller, 2L, "after");
        await ClusterFixture.WaitUntilAsync(
            () => cluster.ShardOf(60).Engine.CommittedView.Find<ItemDef>(2L) is { Name: "after" },
            "a Replicated row written after the new link reaching the shard");
    }

    private static long Authentications(ClusterNode node) => node.Metrics.SentByType.GetValueOrDefault("auth");
}
