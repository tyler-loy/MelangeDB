using MelangeDB.Cluster;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.Postgres.Tests;

/// <summary>
/// The membership contract against real Postgres — the production store behind the settled
/// "Postgres-backed membership, not Raft" decision. Same behavioral shape as the in-memory
/// store's tests, plus the property that justifies Postgres at all: fencing tokens and
/// originators survive a hub restart.
/// </summary>
[Collection(PostgresCollection.Name)]
public class PostgresMembershipTests
{
    private static readonly DateTimeOffset T0 = DateTimeOffset.UnixEpoch.AddDays(20_000);

    private readonly PostgresContainerFixture _postgres;

    public PostgresMembershipTests(PostgresContainerFixture postgres) => _postgres = postgres;

    private (PostgresMembershipStore Store, MelangeDbOptions Options) CreateStore(string? schema = null)
    {
        var options = new MelangeDbOptions
        {
            Postgres =
            {
                ConnectionString = _postgres.ConnectionString,
                Schema = schema ?? PostgresContainerFixture.NewSchema(),
            },
        };
        var source = new PostgresConnectionSource(new StaticOptionsMonitor(options));
        return (new PostgresMembershipStore(source, new StaticOptionsMonitor(options)), options);
    }

    /// <summary>
    /// Asserted before anything can delete a shard (issue #112), because deriving the next
    /// originator from the live rows passes every suite that never deletes one.
    /// </summary>
    [Fact]
    public void A_removed_shards_originator_is_retired_rather_than_handed_to_the_next_shard()
    {
        _postgres.SkipUnlessAvailable();
        var schema = PostgresContainerFixture.NewSchema();
        var (store, options) = CreateStore(schema);
        store.RegisterNode("a", "http://a", T0);

        var first = store.EnsureShard(new ShardKey(1), T0);
        var second = store.EnsureShard(new ShardKey(2), T0);

        // Stand in for a reap: drop the newest shard's row, which is exactly what makes
        // MAX(originator) fall back. Driven directly rather than through ReapShardAsync because the
        // subject here is the store's allocation, not the cluster operation that removes the row.
        Execute(options, $"DELETE FROM {schema}.melange_cluster_shards WHERE shard = 2");

        var third = store.EnsureShard(new ShardKey(3), T0);
        Assert.NotEqual(second.Originator, third.Originator);
        Assert.NotEqual(first.Originator, third.Originator);
        Assert.True(third.Originator > second.Originator);

        // And the mark survives a hub restart, which is the reason membership is in Postgres at
        // all: a fresh store over the same schema must not rewind it either.
        var (restarted, _) = CreateStore(schema);
        var fourth = restarted.EnsureShard(new ShardKey(4), T0);
        Assert.True(fourth.Originator > third.Originator);
    }

    private static void Execute(MelangeDbOptions options, string sql)
    {
        using var connection = new Npgsql.NpgsqlConnection(options.Postgres.ConnectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    [Fact]
    public void A_new_shard_is_assigned_to_the_least_loaded_live_node_with_a_fresh_originator()
    {
        _postgres.SkipUnlessAvailable();
        var (store, _) = CreateStore();
        store.RegisterNode("a", "http://a", T0);
        store.RegisterNode("b", "http://b", T0);

        var first = store.EnsureShard(new ShardKey(1), T0);
        var second = store.EnsureShard(new ShardKey(2), T0);

        Assert.NotEqual(first.NodeName, second.NodeName);
        Assert.NotEqual(first.Originator, second.Originator);
        Assert.NotEqual(0, first.Originator);
        Assert.Equal(first, store.EnsureShard(new ShardKey(1), T0));
    }

    [Fact]
    public void Marking_a_node_dead_reassigns_its_shards_and_bumps_their_fencing_tokens()
    {
        _postgres.SkipUnlessAvailable();
        var (store, _) = CreateStore();
        store.RegisterNode("a", "http://a", T0);
        store.RegisterNode("b", "http://b", T0);
        var before = store.EnsureShard(new ShardKey(1), T0);

        var moved = store.MarkDead(before.NodeName!, T0);

        var after = Assert.Single(moved);
        Assert.NotEqual(before.NodeName, after.NodeName);
        Assert.True(after.FencingToken > before.FencingToken);
        Assert.Equal(before.Originator, after.Originator);
        Assert.Equal(after, store.GetAssignment(new ShardKey(1)));
    }

    [Fact]
    public void An_orphaned_shard_assigns_on_the_next_registration()
    {
        _postgres.SkipUnlessAvailable();
        var (store, _) = CreateStore();
        store.RegisterNode("a", "http://a", T0);
        var before = store.EnsureShard(new ShardKey(1), T0);

        var orphaned = Assert.Single(store.MarkDead("a", T0));
        Assert.Null(orphaned.NodeName);

        store.RegisterNode("b", "http://b", T0);
        var reassigned = Assert.Single(store.AssignUnowned(T0));
        Assert.Equal("b", reassigned.NodeName);
        Assert.True(reassigned.FencingToken > before.FencingToken);
    }

    [Fact]
    public void Membership_state_survives_a_hub_restart_so_old_fencing_tokens_are_never_reminted()
    {
        _postgres.SkipUnlessAvailable();
        var schema = PostgresContainerFixture.NewSchema();
        var (store, _) = CreateStore(schema);
        store.RegisterNode("a", "http://a", T0);
        store.RegisterNode("b", "http://b", T0);
        var minted = store.EnsureShard(new ShardKey(9), T0);
        var bumped = Assert.Single(store.MarkDead(minted.NodeName!, T0));

        // A fresh store over the same schema — the restarted hub — sees the same terms.
        var (restarted, _) = CreateStore(schema);
        Assert.Equal(bumped, restarted.GetAssignment(new ShardKey(9)));
        Assert.Equal(2, restarted.Nodes().Count);

        // And a brand-new shard's originator continues past every previously minted one.
        var next = restarted.EnsureShard(new ShardKey(10), T0);
        Assert.True(next.Originator > minted.Originator);
    }

    [Fact]
    public void A_term_report_raises_the_owners_token_past_the_log_only_while_current()
    {
        _postgres.SkipUnlessAvailable();
        var (store, _) = CreateStore();
        store.RegisterNode("a", "http://a", T0);
        store.RegisterNode("b", "http://b", T0);
        var shard = new ShardKey(7);
        var before = store.EnsureShard(shard, T0);
        var owner = before.NodeName!;
        var other = owner == "a" ? "b" : "a";

        Assert.Null(store.RaiseTerm(shard, other, 1, 4)); // Not the owner.
        Assert.Null(store.RaiseTerm(shard, owner, 2, 4)); // Not the token it holds.
        Assert.Null(store.RaiseTerm(shard, owner, 1, 1)); // The log is not past it.

        var raised = store.RaiseTerm(shard, owner, heldToken: 1, logTerm: 4);
        Assert.Equal(before with { FencingToken = 5 }, raised);
        Assert.Equal(raised, store.GetAssignment(shard));
    }

    [Fact]
    public void Recorded_originators_are_adopted_and_raise_the_high_water_mark_across_a_restart()
    {
        _postgres.SkipUnlessAvailable();
        var (store, options) = CreateStore();
        store.RegisterNode("a", "http://a", T0);
        var one = store.EnsureShard(new ShardKey(1), T0);
        store.EnsureShard(new ShardKey(2), T0);

        // Shard 1's directory records 2, shard 2's records 1, and unvisited shard 9's records 7.
        var adoption = store.AdoptOriginators(
            [new RecordedOriginator(new ShardKey(1), 2), new RecordedOriginator(new ShardKey(2), 1), new RecordedOriginator(new ShardKey(9), 7)]);
        Assert.Equal(2, adoption.Changed.Count);
        Assert.Empty(adoption.Collisions);

        // A shard holding a recorded originator it does not record is handed a fresh one.
        store.EnsureShard(new ShardKey(3), T0);
        Assert.Equal(8, store.GetAssignment(new ShardKey(3))!.Originator);
        Assert.Equal(9, Assert.Single(store.AdoptOriginators([new RecordedOriginator(new ShardKey(10), 8)]).Changed).Originator);

        var restarted = new PostgresMembershipStore(
            new PostgresConnectionSource(new StaticOptionsMonitor(options)), new StaticOptionsMonitor(options));
        Assert.Equal(one with { Originator = 2 }, restarted.GetAssignment(new ShardKey(1)));
        Assert.Equal(1, restarted.GetAssignment(new ShardKey(2))!.Originator);
        Assert.Null(restarted.GetAssignment(new ShardKey(9)));
        Assert.Equal(10, restarted.EnsureShard(new ShardKey(4), T0).Originator);
    }

    [Fact]
    public void Heartbeats_only_succeed_for_registered_nodes()
    {
        _postgres.SkipUnlessAvailable();
        var (store, _) = CreateStore();
        Assert.False(store.Heartbeat("ghost", T0));
        store.RegisterNode("a", "http://a", T0);
        Assert.True(store.Heartbeat("a", T0.AddSeconds(3)));
        Assert.Equal(T0.AddSeconds(3), store.Nodes().Single().LastSeen);
    }

    /// <summary>
    /// Phase 30 step 2d: the replica column round-trips, a replica never sits on its owner, and the
    /// store clears it where a death or a change of owner would leave it pointing wrong, without
    /// touching the fencing token.
    /// </summary>
    [Fact]
    public void A_replica_is_recorded_and_cleared_where_a_death_or_a_move_would_leave_it_wrong()
    {
        var (store, _) = CreateStore();
        store.RegisterNode("a", "http://a", T0);
        store.RegisterNode("b", "http://b", T0);
        store.RegisterNode("c", "http://c", T0);
        var shard = new ShardKey(77);
        var owner = store.EnsureShard(shard, T0).NodeName!;
        var other = new[] { "a", "b", "c" }.First(n => n != owner);

        Assert.Throws<InvalidOperationException>(() => store.SetReplica(shard, owner));
        var placed = store.SetReplica(shard, other);
        Assert.Equal(other, placed.ReplicaNode);
        Assert.Equal(1, placed.FencingToken); // A replica owns nothing: no new term.
        Assert.Equal(other, store.GetAssignment(shard)!.ReplicaNode);

        // The owner moves onto the replica's node: no replica on the owner.
        var moved = store.Reassign(shard, other, T0);
        Assert.Null(moved.ReplicaNode);

        // A replica's node dies: the replica goes with it.
        var third = new[] { "a", "b", "c" }.First(n => n != other && n != owner);
        store.SetReplica(shard, third);
        store.MarkDead(third, T0);
        Assert.Null(store.GetAssignment(shard)!.ReplicaNode);
        Assert.Throws<InvalidOperationException>(() => store.SetReplica(shard, third));
    }

    /// <summary>
    /// Phase 30 step 2e: a dead owner's shard goes to its replica's node, which holds the warm
    /// projection, even when another node is the least loaded. The token is bumped as for any
    /// death, and the shard has no replica until the hub places a new one.
    /// </summary>
    [Fact]
    public void A_dead_owners_shard_goes_to_its_replica_rather_than_the_least_loaded_node()
    {
        var (store, _) = CreateStore();
        store.RegisterNode("a", "http://a", T0);
        store.RegisterNode("b", "http://b", T0);
        store.RegisterNode("c", "http://c", T0);
        var shard = new ShardKey(78);
        var before = store.EnsureShard(shard, T0);

        // The non-owner the least-loaded rule would not pick: the later name on a tie.
        var replica = new[] { "a", "b", "c" }.Where(n => n != before.NodeName).Max(StringComparer.Ordinal)!;
        store.SetReplica(shard, replica);

        var promoted = Assert.Single(store.MarkDead(before.NodeName!, T0));
        Assert.Equal(replica, promoted.NodeName);
        Assert.Equal(before.FencingToken + 1, promoted.FencingToken);
        Assert.Null(promoted.ReplicaNode);
        Assert.Equal(promoted, store.GetAssignment(shard));
    }
}
