using Azure.Core;
using Azure.Core.Pipeline;
using MelangeDB.Client;
using MelangeDB.Core;
using MelangeDB.Storage.AzureBlob;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// A cluster on Azure Blob shard storage (road-to-0.6 phase 39, beta), against Azurite: every shard
/// node has a working directory of its own and nothing is shared. Covers the cluster's selection of
/// the storage, failover without a shared filesystem, and what a client that saw commits a new owner
/// does not have ends up holding.
/// </summary>
[Collection(AzureClusterCollection.Name)]
public sealed class AzureBlobClusterTests : IAsyncLifetime
{
    private string _connectionString = "";
    private readonly BetaWarnings _warnings = new();
    private readonly string _root = Directory.CreateTempSubdirectory("melange-azcluster-").FullName;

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
    public async Task A_dead_nodes_shard_moves_to_another_node_with_no_shared_directory_and_every_row()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var cluster = await StartAsync([]);
        Assert.Equal(["node-a", "node-b"], _warnings.Nodes.Order()); // Beta: one warning a node.
        var owner = await cluster.EnsureShardOwnedAsync(21);
        await using var client = cluster.CreateClient(TestTokens.For("azure-failover"));
        await client.ConnectAsync(ct);
        await client.CallReducerAsync("SetLocation", [21u], ct);
        for (var i = 0; i < 5; i++)
            await client.CallReducerAsync("SpawnMob", [21u, i], ct);
        var mobs = await client.SubscribeAsync("SELECT * FROM Mob WHERE InstanceId = 21", null, ct);
        await ClusterFixture.WaitUntilAsync(() => mobs.Count == 5, "the client's mobs");
        var epoch = cluster.ShardOf(21).Engine.Log.EpochId;

        await cluster.StopNodeAsync(owner.Name);
        await ClusterFixture.WaitUntilAsync(
            () => cluster.Nodes.Any(n => n.App is not null && n.Runtime.TryGetShard(new ShardKey(21)) is not null),
            "another node takes the shard");

        var taken = cluster.ShardOf(21);
        Assert.Equal(5, taken.Engine.CommittedView.Count<Mob>());
        Assert.Equal(epoch, taken.Engine.Log.EpochId);
        Assert.StartsWith(Path.Combine(_root, cluster.Nodes.Single(n => n.App is not null).Name), taken.Directory);
        await client.CallReducerAsync("SpawnMob", [21u, 99], ct);
        await ClusterFixture.WaitUntilAsync(() => mobs.Count == 6, "the client follows the shard");
    }

    [Fact]
    public async Task Rows_lost_under_interval_leave_a_clients_cache_when_the_shard_fails_over()
    {
        // Interval acknowledges and sends deltas before the storage has the commits. A node that
        // dies first loses them, the new owner keeps the epoch and reuses their LSNs, and the
        // client must not keep them: it comes through the gateway, which never resumes against a
        // shard's log and re-subscribes it when the attachment is lost.
        var ct = TestContext.Current.CancellationToken;
        var severed = new SeverableTransport();
        await using var cluster = await StartAsync(
            new()
            {
                ["MelangeDb:CommitLog:FsyncPolicy"] = "Interval",
                ["MelangeDb:CommitLog:FsyncIntervalMs"] = "60000",
            },
            severed);
        var owner = await cluster.EnsureShardOwnedAsync(22);
        await using var client = cluster.CreateClient(TestTokens.For("azure-lost"));
        await client.ConnectAsync(ct);
        await client.CallReducerAsync("SetLocation", [22u], ct);
        await client.CallReducerAsync("SpawnMob", [22u, 1], ct);
        var engine = cluster.ShardOf(22).Engine;
        engine.ShipThrough(engine.Log.HeadLsn);
        var mobs = await client.SubscribeAsync("SELECT * FROM Mob WHERE InstanceId = 22", null, ct);

        await client.CallReducerAsync("SpawnMob", [22u, 2], ct);
        await client.CallReducerAsync("SpawnMob", [22u, 3], ct);
        await ClusterFixture.WaitUntilAsync(() => mobs.Count == 3, "the client sees commits not yet stored");

        severed.Sever(owner.Name); // Nothing more from this node reaches the storage.
        await cluster.StopNodeAsync(owner.Name);
        await ClusterFixture.WaitUntilAsync(
            () => cluster.Nodes.Any(n => n.App is not null && n.Runtime.TryGetShard(new ShardKey(22)) is not null),
            "another node takes the shard");

        Assert.Equal(1, cluster.ShardOf(22).Engine.CommittedView.Count<Mob>());
        await ClusterFixture.WaitUntilAsync(() => mobs.Count == 1, "the client drops what was lost");
        Assert.Equal(1, Assert.Single(mobs.Rows).Columns["Hp"]);
    }

    [Fact]
    public async Task A_handoffs_markers_are_stored_before_the_saga_moves_on_even_under_interval()
    {
        // Under Interval nothing else would append for a minute. A freeze the destination acted on,
        // lost with the origin, would leave the player owned twice.
        var ct = TestContext.Current.CancellationToken;
        await using var cluster = await StartAsync(new()
        {
            ["MelangeDb:CommitLog:FsyncPolicy"] = "Interval",
            ["MelangeDb:CommitLog:FsyncIntervalMs"] = "60000",
        });
        var player = TestTokens.IdentityOf("azure-traveller");
        var origin = (await cluster.EnsureShardOwnedAsync(30)).Runtime.TryGetShard(new ShardKey(30))!;
        var destination = (await cluster.EnsureShardOwnedAsync(31)).Runtime.TryGetShard(new ShardKey(31))!;
        origin.ReducerHost.Call("GrantGold", player, 30u, 100);

        var storedAtRelease = (Origin: 0UL, Head: 1UL, Destination: 0UL, DestinationHead: 1UL);
        cluster.Hub.HandoffStepHook = step =>
        {
            if (step == "release")
            {
                // The freeze is the origin's last record and the import the destination's.
                storedAtRelease = (origin.Engine.EgressLsn, origin.Engine.Log.HeadLsn,
                    destination.Engine.EgressLsn, destination.Engine.Log.HeadLsn);
            }

            return Task.CompletedTask;
        };
        await cluster.Coordinator.TransferPlayerAsync(player, new ShardKey(30), new ShardKey(31), ct);

        Assert.Equal(storedAtRelease.Head, storedAtRelease.Origin);
        Assert.Equal(storedAtRelease.DestinationHead, storedAtRelease.Destination);
        Assert.Equal(origin.Engine.Log.HeadLsn, origin.Engine.EgressLsn); // The release too.
        Assert.Equal(100, destination.Engine.CommittedView.Find<PlayerState>(player)!.Value.Gold);
    }

    [Theory]
    [InlineData("OnCommit")]
    [InlineData("Interval")]
    public async Task Reaping_removes_the_shard_from_the_storage_and_a_visit_again_is_a_new_shard(string policy)
    {
        // Under Interval nothing appends for a minute unless the reap asks for it.
        var ct = TestContext.Current.CancellationToken;
        var container = NewContainer();
        await using var cluster = await StartAsync(
            new()
            {
                ["MelangeDb:CommitLog:FsyncPolicy"] = policy,
                ["MelangeDb:CommitLog:FsyncIntervalMs"] = "60000",
            },
            container: container);
        var storage = Storage(container);
        var owner = await cluster.EnsureShardOwnedAsync(23);
        var shard = owner.Runtime.TryGetShard(new ShardKey(23))!;
        var directory = shard.Directory;
        var originator = Recorded(cluster, 23);

        // History that leaves no row behind.
        shard.ReducerHost.Call("PutDrifter", ClusterFixture.Caller, 23u, 1L, 1);
        shard.ReducerHost.Call("DeleteDrifter", ClusterFixture.Caller, 1L);
        Assert.Equal([23UL], storage.ListShards());

        Assert.True(await cluster.Hub.ReapShardAsync(new ShardKey(23), ct));

        Assert.Null(cluster.Hub.Membership.GetAssignment(new ShardKey(23)));
        Assert.Empty(storage.ListShards());
        Assert.Empty(ShardOriginators.Inventory(storage));
        await ClusterFixture.WaitUntilAsync(() => !Directory.Exists(directory), "the working copy went away");

        // The new shard's first term is below the reaped one's: its first open is refused, reported,
        // and the hub raises it, as for any term a log refused (#314).
        await cluster.EnsureShardOwnedAsync(23);
        Assert.NotEqual(originator, Recorded(cluster, 23));
        Assert.Equal(0, cluster.ShardOf(23).Engine.CommittedView.Count<Drifter>());
        cluster.ShardOf(23).ReducerHost.Call("PutDrifter", ClusterFixture.Caller, 23u, 2L, 1);
        Assert.Equal([23UL], storage.ListShards());
    }

    [Fact]
    public async Task A_reap_is_abandoned_when_the_shard_moves_while_the_owner_is_deciding()
    {
        // The new owner may already be serving the shard, and the delete would remove it.
        var ct = TestContext.Current.CancellationToken;
        var container = NewContainer();
        await using var cluster = await StartAsync([], container: container);
        var owner = await cluster.EnsureShardOwnedAsync(25);
        var other = cluster.Nodes.Single(n => n != owner).Name;
        cluster.Hub.BeforeReapRetireHook = () =>
        {
            cluster.Hub.Membership.Reassign(new ShardKey(25), other, DateTimeOffset.UtcNow);
            return Task.CompletedTask;
        };

        Assert.False(await cluster.Hub.ReapShardAsync(new ShardKey(25), ct));

        Assert.Equal(other, cluster.Hub.Membership.GetAssignment(new ShardKey(25))!.NodeName);
        Assert.Equal([25UL], Storage(container).ListShards());
        await ClusterFixture.WaitUntilAsync(
            () => cluster.Node(other).Runtime.TryGetShard(new ShardKey(25)) is not null, "the new owner serves the shard");
    }

    [Fact]
    public async Task A_shard_that_still_owns_rows_is_refused_a_reap_and_stays_in_the_storage()
    {
        var ct = TestContext.Current.CancellationToken;
        var container = NewContainer();
        await using var cluster = await StartAsync([], container: container);
        var owner = await cluster.EnsureShardOwnedAsync(24);
        owner.Runtime.TryGetShard(new ShardKey(24))!.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 24u, 1);

        Assert.False(await cluster.Hub.ReapShardAsync(new ShardKey(24), ct));

        Assert.NotNull(cluster.Hub.Membership.GetAssignment(new ShardKey(24)));
        Assert.Equal([24UL], Storage(container).ListShards());
        Assert.Equal(1, cluster.ShardOf(24).Engine.CommittedView.Count<Mob>());
    }

    [Fact]
    public async Task Selecting_azure_blob_storage_without_registering_it_fails_at_startup()
    {
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => ClusterFixture.StartAsync(
            shardNodes: 1,
            extraSettings: new Dictionary<string, string?> { ["MelangeDb:Cluster:ShardStorage"] = "AzureBlob" }));

        Assert.Contains("UseAzureBlobShardStorage()", refused.Message);
    }

    [Fact]
    public async Task A_hub_that_forgot_its_membership_learns_every_shards_originator_from_the_storage()
    {
        // No node of the second life has a working copy of anything: what it knows about the
        // shards of the first, it reads from the storage.
        var ct = TestContext.Current.CancellationToken;
        var container = NewContainer();
        static void InMemory(IServiceCollection services) =>
            services.AddSingleton<IMembershipStore, InMemoryMembershipStore>();
        ushort first, second;
        await using (var life = await StartAsync([], container: container, life: "first", configureHub: InMemory))
        {
            await life.EnsureShardOwnedAsync(41);
            await life.EnsureShardOwnedAsync(42);
            first = Recorded(life, 41);
            second = Recorded(life, 42);
        }

        await using var again = await StartAsync([], container: container, life: "second", configureHub: InMemory);

        // A shard the forgetful hub has never seen is minted above every recorded originator: the
        // registrations raised the mark before any shard opened, so the mint is right first time.
        var fresh = again.Hub.ResolveShard(new ShardKey(43)).Assignment.Originator;
        Assert.True(fresh > Math.Max(first, second), $"Shard 43 was minted originator {fresh} beside {first} and {second}.");

        // The old shards, asked for in the other order, keep their own.
        await again.EnsureShardOwnedAsync(42);
        await again.EnsureShardOwnedAsync(41);
        Assert.Equal(second, Recorded(again, 42));
        Assert.Equal(first, Recorded(again, 41));
        ct.ThrowIfCancellationRequested();
    }

    [Fact]
    public void A_node_that_never_opened_a_shard_still_sees_its_originator()
    {
        var container = NewContainer();
        var a = Storage(container);
        var b = Storage(container);

        // Shard 51 records originator 3 the way a shard pushed into the container would: a record,
        // and no reservation.
        using var held = Open(a, "a", 51);
        Directory.CreateDirectory(Path.Combine(held.Directory, "log"));
        OriginatorRecord.Write(Path.Combine(held.Directory, "log"), 3);
        held.PublishFile(ShardOriginators.RecordPath);

        using var other = Open(b, "b", 52);
        var conflict = Assert.Throws<OriginatorConflictException>(
            () => ShardOriginators.Claim(b, other.Directory, new ShardKey(52), 3, other.PublishFile));

        Assert.Equal(new RecordedOriginator(new ShardKey(51), 3), conflict.Report);
        Assert.Null(OriginatorRecord.Read(Path.Combine(other.Directory, "log")));
        Assert.Equal([new RecordedOriginator(new ShardKey(51), 3)], ShardOriginators.Inventory(b));
    }

    [Fact]
    public void A_claimed_originator_is_stored_at_once_and_one_reserved_elsewhere_is_refused()
    {
        var container = NewContainer();
        var a = Storage(container);
        var b = Storage(container);

        // The claim publishes the record before any engine has opened.
        using var claimed = Open(a, "a", 61);
        ShardOriginators.Claim(a, claimed.Directory, new ShardKey(61), 4, claimed.PublishFile);
        Assert.Equal([new RecordedOriginator(new ShardKey(61), 4)], ShardOriginators.Inventory(b));

        // Shard 62 holds originator 5 and has not published its record yet: another new shard,
        // whose check of the records sees nothing, is still refused.
        Assert.Null(a.ReserveOriginator(62, 5));
        using var other = Open(b, "b", 63);
        var conflict = Assert.Throws<OriginatorConflictException>(
            () => ShardOriginators.Claim(b, other.Directory, new ShardKey(63), 5, other.PublishFile));
        Assert.Equal(new RecordedOriginator(new ShardKey(62), 5), conflict.Report);
        Assert.Null(OriginatorRecord.Read(Path.Combine(other.Directory, "log")));
    }

    [Fact]
    public async Task A_replica_follows_from_the_storage_and_a_dead_owners_shard_is_promoted_from_it()
    {
        var requests = new RequestCounter();
        await using var cluster = await StartAsync([], counted: requests);
        var owner = await cluster.EnsureShardOwnedAsync(71);
        var other = cluster.Nodes.Single(n => n != owner);
        var shard = owner.Runtime.TryGetShard(new ShardKey(71))!;
        for (var i = 0; i < 5; i++)
            shard.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 71u, i);
        await ClusterFixture.WaitUntilAsync(
            () => other.Runtime.ReplicaAppliedLsn(new ShardKey(71)) == shard.Engine.Log.HeadLsn,
            "the replica on the other node caught up");
        var mirror = other.Runtime.TryGetMirror(new ShardKey(71))!;
        Assert.StartsWith(Path.Combine(_root, other.Name), mirror.Directory);

        // Caught up, a replica asks the account nothing until the owner stores something more.
        await Task.Delay(700, TestContext.Current.CancellationToken);
        var idle = requests.Of(other.Name);
        await Task.Delay(1_500, TestContext.Current.CancellationToken);
        Assert.Equal(idle, requests.Of(other.Name));

        var applied = shard.Engine.Log.HeadLsn;
        await cluster.StopNodeAsync(owner.Name);
        await ClusterFixture.WaitUntilAsync(
            () => other.Runtime.TryGetShard(new ShardKey(71)) is not null, "the replica's node takes the shard");

        var promoted = other.Runtime.TryGetShard(new ShardKey(71))!;
        Assert.True(promoted.WarmStartedFrom >= applied, $"Promoted from {promoted.WarmStartedFrom}; the replica had applied {applied}.");
        Assert.Equal(mirror.Directory, promoted.Directory);
        Assert.Equal(5, promoted.Engine.CommittedView.Count<Mob>());
        promoted.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 71u, 9);
        Assert.Equal(6, promoted.Engine.CommittedView.Count<Mob>());
    }

    [Fact]
    public async Task A_node_that_cannot_reach_the_storage_hands_its_shard_to_one_that_can()
    {
        var ct = TestContext.Current.CancellationToken;
        var severed = new SeverableTransport();
        await using var cluster = await StartAsync([], severed);
        var owner = await cluster.EnsureShardOwnedAsync(91);
        var other = cluster.Nodes.Single(n => n != owner);
        var shard = owner.Runtime.TryGetShard(new ShardKey(91))!;
        shard.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 91u, 1);

        severed.Sever(owner.Name); // Its heartbeats still arrive.
        Assert.ThrowsAny<InvalidOperationException>(() => shard.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 91u, 2));

        await ClusterFixture.WaitUntilAsync(
            () => other.Runtime.TryGetShard(new ShardKey(91)) is not null, "the hub moved the shard to the node that reaches the storage");
        Assert.Equal(other.Name, cluster.Hub.Membership.GetAssignment(new ShardKey(91))!.NodeName);
        Assert.Null(owner.Runtime.TryGetShard(new ShardKey(91)));
        Assert.True(cluster.Hub.Membership.Nodes().Single(n => n.NodeName == owner.Name).Alive);
        var moved = other.Runtime.TryGetShard(new ShardKey(91))!;
        Assert.Equal(1, Assert.Single(moved.Engine.CommittedView.Scan<Mob>()).Hp);
        moved.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 91u, 3);

        var health = await LogHealthAsync(owner, ct);
        Assert.Equal(HealthStatus.Degraded, health.Status);
        Assert.Contains("91", health.Description);
        Assert.Equal(HealthStatus.Healthy, (await LogHealthAsync(other, ct)).Status);
    }

    [Fact]
    public async Task A_shard_assigned_to_a_node_that_cannot_reach_the_storage_is_opened_elsewhere()
    {
        var severed = new SeverableTransport();
        await using var cluster = await StartAsync([], severed);
        severed.Sever("node-a");

        foreach (var shard in new ulong[] { 92, 93, 94 })
            cluster.Coordinator.EnsureShard(new ShardKey(shard));

        await ClusterFixture.WaitUntilAsync(
            () => new ulong[] { 92, 93, 94 }.All(s => cluster.Node("node-b").Runtime.TryGetShard(new ShardKey(s)) is not null),
            "every shard was opened by the node that reaches the storage",
            timeoutSeconds: 60);
        Assert.Empty(cluster.Node("node-a").Runtime.OwnedShards);
    }

    [Fact]
    public async Task With_the_storage_out_everywhere_the_shard_stays_and_is_served_again_when_it_returns()
    {
        var severed = new SeverableTransport();
        var log = new CapturedEvents();
        await using var cluster = await StartAsync([], severed, configureHub: services => services.AddSingleton<ILoggerProvider>(log));
        var owner = await cluster.EnsureShardOwnedAsync(95);
        var shard = owner.Runtime.TryGetShard(new ShardKey(95))!;
        shard.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 95u, 1);

        severed.SeverAll();
        Assert.ThrowsAny<InvalidOperationException>(() => shard.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 95u, 2));
        await ClusterFixture.WaitUntilAsync(() => log.Count(1779) > 0, "the hub found no node left to move it to", timeoutSeconds: 60);
        var moves = log.Count(1778);
        Assert.Equal(1, moves); // One try on the other node, then it stays.
        var holder = cluster.Node(cluster.Hub.Membership.GetAssignment(new ShardKey(95))!.NodeName!);
        await ClusterFixture.WaitUntilAsync(() => holder.Runtime.TryGetShard(new ShardKey(95)) is null, "it is not served there");
        var unserved = await LogHealthAsync(holder, TestContext.Current.CancellationToken);
        Assert.Equal(HealthStatus.Unhealthy, unserved.Status);
        Assert.Contains("95", unserved.Description);

        severed.Sever(null);
        await ClusterFixture.WaitUntilAsync(
            () => cluster.Nodes.Any(n => n.Runtime.TryGetShard(new ShardKey(95)) is { Engine.LogFailure: null }),
            "the shard is served again", timeoutSeconds: 60);
        Assert.Equal(1, cluster.ShardOf(95).Engine.CommittedView.Count<Mob>());
        cluster.ShardOf(95).ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 95u, 3);
        Assert.Equal(1, log.Count(1778));
    }

    [Fact]
    public async Task Stopping_a_node_whose_storage_is_out_waits_for_it_once_not_once_a_shard()
    {
        // Under Interval nothing has been appended, so each shard's close tries to ship.
        var severed = new SeverableTransport();
        await using var cluster = await StartAsync(
            new()
            {
                ["MelangeDb:CommitLog:FsyncPolicy"] = "Interval",
                ["MelangeDb:CommitLog:FsyncIntervalMs"] = "600000",
            },
            severed);
        severed.Sever(null);
        var shards = new ulong[] { 96, 97, 98, 99, 100, 101, 102, 103 };
        foreach (var shard in shards)
            await cluster.EnsureShardOwnedAsync(shard);
        var node = cluster.Nodes.OrderByDescending(n => n.Runtime.OwnedShards.Count).First();
        var owned = node.Runtime.OwnedShards;
        Assert.True(owned.Count >= 4);
        foreach (var shard in owned)
            node.Runtime.TryGetShard(shard)!.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, (uint)shard.Value, 1);

        severed.Sever(node.Name);
        var runtime = node.Runtime;
        var started = System.Diagnostics.Stopwatch.StartNew();
        await Task.Run(runtime.Dispose, TestContext.Current.CancellationToken);

        // The deadline is Cluster:FailureTimeoutMs: one, not one for each of at least four shards.
        var deadline = TimeSpan.FromMilliseconds(2_000 * TestTime.Scale);
        Assert.True(started.Elapsed < 2.5 * deadline, $"Closing {owned.Count} shards took {started.Elapsed.TotalSeconds:F1}s.");
    }

    /// <summary>The node's registered <c>melange-log</c> check, as a host's health endpoint would run it.</summary>
    [Theory]
    [InlineData("events.cursor", "cluster-events")]
    [InlineData("borrowed.sidecar", "shard-sidecar")]
    public async Task Truncation_is_held_to_the_stored_copy_of_what_the_next_owner_would_read(string file, string floor)
    {
        // The local file moves on while the stored one cannot be replaced. A new owner would start
        // from the stored one, so the log it needs must not be removed.
        var ct = TestContext.Current.CancellationToken;
        var blocked = new BlockedUploads();
        await using var cluster = await StartAsync([], blocked: blocked);
        var owner = await cluster.EnsureShardOwnedAsync(110);
        var shard = owner.Runtime.TryGetShard(new ShardKey(110))!;
        var path = Path.Combine(shard.Directory, file);
        async Task SettleAsync()
        {
            await Task.Delay(800, ct); // The forwarder's cursor reaches the head.
            shard.Engine.TakeSnapshot(); // A truncation decision writes the sidecar.
            shard.Engine.FlushShardStore();
        }

        shard.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 110u, 1);
        await SettleAsync();
        var stored = StoredLsn(file, shard.Engine.ReadStoredElsewhere(path)!);
        Assert.True(stored > 0);

        blocked.File = "/" + file;
        for (var i = 0; i < 20; i++)
            shard.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 110u, i);
        await SettleAsync();
        await SettleAsync();

        Assert.Equal(stored, StoredLsn(file, shard.Engine.ReadStoredElsewhere(path)!));
        Assert.True(StoredLsn(file, await File.ReadAllBytesAsync(path, ct)) > stored, "The local copy did not move on.");
        Assert.True(shard.Engine.Log.BaseLsn <= stored, $"Truncated to LSN {shard.Engine.Log.BaseLsn}; the stored {file} is at {stored}.");
        Assert.Contains(shard.Engine.TruncationFloors!.Floors, f => f.Name == floor && f.Lsn == stored);

        blocked.File = null;
        await SettleAsync();
        await SettleAsync();
        shard.Engine.TakeSnapshot();
        Assert.True(shard.Engine.Log.BaseLsn > stored, "Nothing was truncated once the stored copy moved on.");
    }

    private static ulong StoredLsn(string file, byte[] content) => file == "events.cursor"
        ? ulong.Parse(System.Text.Encoding.UTF8.GetString(content).Split('|')[1], System.Globalization.CultureInfo.InvariantCulture)
        : System.Text.Json.Nodes.JsonNode.Parse(content)!["Lsn"]!.GetValue<ulong>();

    [Fact]
    public async Task Border_rows_reach_a_neighbour_only_once_they_are_stored()
    {
        // Under Interval nothing is appended until asked. A neighbour holding a row that a crash
        // then takes from its owner would keep a copy of a row that never was.
        var ct = TestContext.Current.CancellationToken;
        await using var cluster = await StartAsync(
            new()
            {
                ["MelangeDb:CommitLog:FsyncPolicy"] = "Interval",
                ["MelangeDb:CommitLog:FsyncIntervalMs"] = "600000",
            },
            spatial: true);
        var a = SpatialShardStrategy.ShardOfBlock(0, 0).Value;
        var b = SpatialShardStrategy.ShardOfBlock(1, 0).Value;
        var shardA = (await cluster.EnsureShardOwnedAsync(a)).Runtime.TryGetShard(new ShardKey(a))!;
        var shardB = (await cluster.EnsureShardOwnedAsync(b)).Runtime.TryGetShard(new ShardKey(b))!;

        // A row of B's inside A's band, stored, so that the stream is up and past its first reset.
        shardB.ReducerHost.Call("SpawnCritter", ClusterFixture.Caller, 1UL, Chunks.Id(4, 2));
        shardB.Engine.ShipThrough(shardB.Engine.Log.HeadLsn);
        await ClusterFixture.WaitUntilAsync(() => shardA.BorrowedRowCount == 1, "the first row reached the neighbour");

        shardB.ReducerHost.Call("SpawnCritter", ClusterFixture.Caller, 2UL, Chunks.Id(4, 2));
        var second = shardB.Engine.Log.HeadLsn;

        // The invariant, watched: the neighbour never holds the second row while it is unstored. A
        // band reset may store it meanwhile (a reset ships before it sends), which is no breach.
        var watched = System.Diagnostics.Stopwatch.StartNew();
        while (watched.Elapsed < TimeSpan.FromMilliseconds(1_500))
        {
            var borrowed = shardA.BorrowedRowCount; // First: what is stored only ever grows.
            var stored = shardB.Engine.EgressLsn;
            Assert.True(borrowed == 1 || stored >= second, $"The neighbour holds an unstored row (stored LSN {stored}, row at {second}).");
            await Task.Delay(10, ct);
        }

        shardB.Engine.ShipThrough(shardB.Engine.Log.HeadLsn);
        await ClusterFixture.WaitUntilAsync(() => shardA.BorrowedRowCount == 2, "the stored row reached the neighbour");
    }

    private static async Task<HealthCheckResult> LogHealthAsync(ClusterNode node, CancellationToken ct)
    {
        var services = node.App!.Services;
        var registration = services.GetRequiredService<IOptions<HealthCheckServiceOptions>>()
            .Value.Registrations.Single(static r => r.Name == "melange-log");
        return await registration.Factory(services).CheckHealthAsync(new HealthCheckContext { Registration = registration }, ct);
    }

    private const string BackupOwnerRole = "melange-backup-owner";

    [Fact]
    public async Task The_hubs_backup_reads_every_shard_from_the_storage_while_its_owner_writes_it()
    {
        var ct = TestContext.Current.CancellationToken;
        var archive = Path.Combine(_root, "cluster.mbak");
        ushort first, second;
        var acknowledged = 0;
        int acknowledgedBefore;
        await using (var cluster = await StartAsync(
            [], everySettings: new() { ["MelangeDb:Backup:Enabled"] = "true" }))
        {
            await cluster.EnsureShardOwnedAsync(81);
            await cluster.EnsureShardOwnedAsync(82);
            first = Recorded(cluster, 81);
            second = Recorded(cluster, 82);
            cluster.HubReducers.Call("BumpGlobal", ClusterFixture.Caller, 7L);
            for (var i = 0; i < 3; i++)
                cluster.ShardOf(81).ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 81u, i);
            Assert.NotNull(cluster.ShardOf(81).Engine.TakeSnapshot()); // Snapshot plus tail, for one.

            // The other is written throughout.
            using var stop = new CancellationTokenSource();
            var busy = cluster.ShardOf(82);
            var writer = Task.Run(async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    busy.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 82u, 1);
                    Interlocked.Increment(ref acknowledged);
                    await Task.Delay(1, ct);
                }
            }, ct);
            await ClusterFixture.WaitUntilAsync(() => Volatile.Read(ref acknowledged) > 20, "the shard is busy");

            acknowledgedBefore = Volatile.Read(ref acknowledged);
            using var http = new HttpClient();
            http.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue(
                "Bearer", TestTokens.For("operator", role: BackupOwnerRole));
            var response = await http.GetAsync(new Uri($"http://127.0.0.1:{cluster.GatewayUri.Port}/melange/backup"), ct);
            Assert.True(response.IsSuccessStatusCode, await response.Content.ReadAsStringAsync(ct));
            await File.WriteAllBytesAsync(archive, await response.Content.ReadAsByteArrayAsync(ct), ct);

            await stop.CancelAsync();
            await writer;
            busy.ReducerHost.Call("SpawnMob", ClusterFixture.Caller, 82u, 1); // Never fenced.
        }

        var report = MelangeBackup.Verify(archive);
        Assert.Equal(["hub", "shard-81", "shard-82"], report.Engines.Select(static e => e.Identity.Key));

        // An archive restores into directories, so into a filesystem cluster.
        var restored = Path.Combine(_root, "restored");
        MelangeBackup.Restore(archive, restored);
        var reborn = Path.Combine(_root, "reborn");
        Directory.CreateDirectory(Path.Combine(reborn, "hub"));
        Directory.Move(Path.Combine(restored, "hub"), Path.Combine(reborn, "hub", "log"));
        Directory.Move(Path.Combine(restored, "shards"), Path.Combine(reborn, "shards"));
        await using var again = await ClusterFixture.StartAsync(shardNodes: 2, dataRoot: reborn);
        await again.EnsureShardOwnedAsync(82);
        await again.EnsureShardOwnedAsync(81);
        Assert.Equal(3, again.ShardOf(81).Engine.CommittedView.Count<Mob>());
        var mobs = again.ShardOf(82).Engine.CommittedView.Count<Mob>();
        Assert.True(mobs >= acknowledgedBefore, $"{mobs} mobs restored; {acknowledgedBefore} were acknowledged before the backup.");
        Assert.Equal(1, again.HubEngine.CommittedView.Count<GlobalCounter>());
        Assert.Equal(first, Recorded(again, 81));
        Assert.Equal(second, Recorded(again, 82));
    }

    [Fact]
    public async Task A_hub_without_the_shard_storage_registered_refuses_a_backup_rather_than_leave_shards_out()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var cluster = await StartAsync(
            [], everySettings: new() { ["MelangeDb:Backup:Enabled"] = "true" }, registerOnHub: false);
        await cluster.EnsureShardOwnedAsync(83);
        using var http = new HttpClient();
        http.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue(
            "Bearer", TestTokens.For("operator", role: BackupOwnerRole));

        var response = await http.GetAsync(new Uri($"http://127.0.0.1:{cluster.GatewayUri.Port}/melange/backup"), ct);

        Assert.Equal(System.Net.HttpStatusCode.Forbidden, response.StatusCode);
        Assert.Contains("UseAzureBlobShardStorage()", await response.Content.ReadAsStringAsync(ct));
    }

    private static ushort Recorded(ClusterFixture cluster, ulong shard) =>
        OriginatorRecord.Read(Path.Combine(cluster.ShardOf(shard).Directory, "log"))!.Value;

    private static string NewContainer() => "c" + Guid.NewGuid().ToString("N")[..16];

    private AzureBlobShardStorage Storage(string container) => new(new ClusterOptions
    {
        ShardStorage = ShardStorageKind.AzureBlob,
        AzureBlob =
        {
            ConnectionString = AzuriteForClusters.Endpoint is null ? _connectionString : "",
            ServiceUri = AzuriteForClusters.Endpoint ?? "",
            Container = container,
        },
    });

    private IShardStore Open(AzureBlobShardStorage storage, string node, ulong shard) => storage.Open(new ShardStoreRequest
    {
        Shard = shard,
        Term = 1,
        Options = new MelangeDbOptions { Cluster = { ShardDataPath = Path.Combine(_root, "direct", node) } },
    });

    private async Task<ClusterFixture> StartAsync(
        Dictionary<string, string?> shardSettings,
        SeverableTransport? severed = null,
        string? container = null,
        string life = "",
        Action<IServiceCollection>? configureHub = null,
        Dictionary<string, string?>? everySettings = null,
        bool registerOnHub = true,
        RequestCounter? counted = null,
        BlockedUploads? blocked = null,
        bool spatial = false)
    {
        var every = new Dictionary<string, string?>(everySettings ?? [])
        {
            ["MelangeDb:Cluster:ShardStorage"] = "AzureBlob",
            [AzuriteForClusters.AccountKey] = _connectionString,
            ["MelangeDb:Cluster:AzureBlob:Container"] = container ?? NewContainer(),
            ["MelangeDb:Cluster:AzureBlob:MinAppendIntervalMs"] = "0",
        };
        return await ClusterFixture.StartAsync(
            shardNodes: 2,
            heartbeatMs: 150,
            failureTimeoutMs: 2_000,
            spatial: spatial,
            configureHub: configureHub,
            configureHubMelange: registerOnHub ? static melange => melange.UseAzureBlobShardStorage() : null,
            extraSettings: every,
            shardNodeSettings: shardSettings,
            perNodeSettings: name => new Dictionary<string, string?>
            {
                ["MelangeDb:Cluster:ShardDataPath"] = Path.Combine(_root, life, name),
            },
            configureShardNode: (name, melange) =>
            {
                melange.Services.AddSingleton<ILoggerProvider>(_warnings.For(name));
                melange.UseAzureBlobShardStorage(client =>
                {
                    if (severed is not null)
                        client.AddPolicy(severed.For(name), HttpPipelinePosition.PerRetry);
                    if (counted is not null)
                        client.AddPolicy(counted.For(name), HttpPipelinePosition.PerRetry);
                    if (blocked is not null)
                        client.AddPolicy(blocked, HttpPipelinePosition.PerRetry);
                });
            });
    }

    /// <summary>The nodes that logged EventId 1776, once per time they logged it.</summary>
    private sealed class BetaWarnings
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<string> _nodes = new();

        public IEnumerable<string> Nodes => _nodes;

        public ILoggerProvider For(string node) => new Provider(this, node);

        private sealed class Provider(BetaWarnings warnings, string node) : ILoggerProvider, ILogger
        {
            public ILogger CreateLogger(string categoryName) => this;

            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (eventId.Id == 1776 && logLevel == LogLevel.Warning)
                    warnings._nodes.Enqueue(node);
            }

            public void Dispose()
            {
            }
        }
    }

    /// <summary>Refuses every write of the blob whose name ends with <see cref="File"/>.</summary>
    private sealed class BlockedUploads : HttpPipelinePolicy
    {
        private volatile string? _file;

        public string? File
        {
            set => _file = value;
        }

        public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
        {
            if (_file is { } file && message.Request.Method == Azure.Core.RequestMethod.Put
                && message.Request.Uri.Path.EndsWith(file, StringComparison.Ordinal))
            {
                throw new Azure.RequestFailedException(403, "Not authorized (injected).", "AuthorizationFailure", null);
            }

            ProcessNext(message, pipeline);
        }

        public override ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline) =>
            throw new NotSupportedException();
    }

    /// <summary>Counts each node's requests to the storage.</summary>
    private sealed class RequestCounter
    {
        private readonly System.Collections.Concurrent.ConcurrentDictionary<string, int> _requests = new();

        public int Of(string node) => _requests.GetValueOrDefault(node);

        public HttpPipelinePolicy For(string node) => new Policy(this, node);

        private sealed class Policy(RequestCounter counter, string node) : HttpPipelinePolicy
        {
            public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
            {
                counter._requests.AddOrUpdate(node, 1, static (_, count) => count + 1);
                ProcessNext(message, pipeline);
            }

            public override ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline) =>
                throw new NotSupportedException();
        }
    }

    /// <summary>Counts the events a host logged, by event id.</summary>
    private sealed class CapturedEvents : ILoggerProvider, ILogger
    {
        private readonly System.Collections.Concurrent.ConcurrentDictionary<int, int> _events = new();

        public int Count(int eventId) => _events.GetValueOrDefault(eventId);

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            _events.AddOrUpdate(eventId.Id, 1, static (_, count) => count + 1);

        public void Dispose()
        {
        }
    }

    /// <summary>Cuts one node off from the storage, as a node that dies before its next append is.</summary>
    private sealed class SeverableTransport
    {
        private volatile string? _severed;
        private volatile bool _all;

        public void Sever(string? node)
        {
            _all = false;
            _severed = node;
        }

        public void SeverAll() => _all = true;

        public HttpPipelinePolicy For(string node) => new Policy(this, node);

        private sealed class Policy(SeverableTransport transport, string node) : HttpPipelinePolicy
        {
            public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
            {
                if (transport._all || transport._severed == node)
                    throw new IOException("Severed from the storage (injected).");
                ProcessNext(message, pipeline);
            }

            public override ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline) =>
                throw new NotSupportedException();
        }
    }
}
