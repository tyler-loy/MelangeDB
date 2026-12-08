using MelangeDB.Client;
using MelangeDB.Core;
using MelangeDB.Protocol;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// The phase 10 acceptance bar, through the gateway with a real client: a world spanning three
/// shard nodes, a player walking a continuous path across every boundary with no disconnect, no
/// resync error, and no missing terrain — and the two kill-a-node-mid-handoff outcomes, observed
/// from the client's chair. Blocks are 4x4 chunks along the x axis; the walk is along y=2.
/// </summary>
public class SeamlessWalkTests
{
    /// <summary>Where this class's clusters keep their shards; overridden to run it on another storage.</summary>
    private protected virtual IClusterStorage? Storage => null;

    private static readonly ulong BlockA = SpatialShardStrategy.ShardOfBlock(0, 0).Value; // x 0..3
    private static readonly ulong BlockB = SpatialShardStrategy.ShardOfBlock(1, 0).Value; // x 4..7
    private static readonly ulong BlockC = SpatialShardStrategy.ShardOfBlock(2, 0).Value; // x 8..11

    // Band 3: the band must cover the distance walked during one handoff window (the derivation
    // behind the default), and this walk steps faster than the reference workload moves.
    private Task<ClusterFixture> StartAsync(int shardNodes = 3) => ClusterFixture.StartAsync(
        storage: Storage, shardNodes: shardNodes,
        heartbeatMs: 150,
        failureTimeoutMs: 60_000,
        spatial: true,
        extraSettings: new Dictionary<string, string?>
        {
            ["MelangeDb:Cluster:HandoffMinIntervalMs"] = "300",
            ["MelangeDb:Cluster:BorderBandChunks"] = "3",
        });

    /// <summary>Seeds one terrain row per chunk of the given block, on that block's owner.</summary>
    private static async Task SeedTerrainAsync(ClusterFixture cluster, int bx)
    {
        var owner = await cluster.EnsureShardOwnedAsync(SpatialShardStrategy.ShardOfBlock(bx, 0).Value);
        var shard = owner.Runtime.TryGetShard(SpatialShardStrategy.ShardOfBlock(bx, 0))!;
        for (var cx = bx * 4; cx < bx * 4 + 4; cx++)
        {
            for (var cy = 0; cy < 4; cy++)
                shard.ReducerHost.Call("PlaceTerrain", ClusterFixture.Caller, Chunks.Id(cx, cy));
        }
    }

    private static bool HasTerrain(MelangeSubscription terrain, int cx, int cy) =>
        terrain.Rows.Any(row => Convert.ToUInt32(row.Columns["ChunkId"]) == Chunks.Id(cx, cy));

    /// <summary>
    /// One walk step, retried the way a real client ticks. Mid-handoff the player is writable
    /// nowhere (the frozen-row guard), and just after the map flips a stale route can land on a
    /// border copy — transient rejections the load driver's tick loop absorbs by design
    /// (PlayerDriver.CallAsync), so the walk absorbs them too. Bounded by a dilated deadline: a
    /// persistent failure still rethrows and fails the test with the real error.
    /// </summary>
    private static async Task MoveAsync(MelangeClient client, uint chunkId)
    {
        var deadline = TestTime.Dilated(TimeSpan.FromSeconds(15));
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        while (true)
        {
            try
            {
                await client.CallReducerAsync("Move", [chunkId], TestContext.Current.CancellationToken);
                return;
            }
            catch (MelangeCallException) when (stopwatch.Elapsed < deadline)
            {
                await Task.Delay(25, TestContext.Current.CancellationToken);
            }
        }
    }

    [Fact]
    public async Task A_client_walks_across_three_shard_nodes_with_no_disconnect_no_resync_and_no_missing_terrain()
    {
        await using var cluster = await StartAsync();
        await SeedTerrainAsync(cluster, 0);
        await SeedTerrainAsync(cluster, 1);
        await SeedTerrainAsync(cluster, 2);

        // Three blocks, three distinct nodes: the world genuinely spans the cluster.
        var owners = new[] { BlockA, BlockB, BlockC }
            .Select(shard => cluster.Hub.Membership.GetAssignment(new ShardKey(shard))!.NodeName)
            .ToArray();
        Assert.Equal(3, owners.Distinct().Count());

        await using var client = cluster.CreateClient(TestTokens.For("wanderer"));
        var player = TestTokens.IdentityOf("wanderer");
        var disconnected = false;
        var resyncErrors = new List<string>();
        client.OnDisconnected += () => disconnected = true;
        client.OnError += error => resyncErrors.Add($"{error.Code}: {error.Message}");
        await client.ConnectAsync(TestContext.Current.CancellationToken);

        var saga = new RecordingObserver();
        using var recording = cluster.Hub.Handoffs.Register(player, saga);
        await client.CallReducerAsync("Move", [Chunks.Id(1, 2)], TestContext.Current.CancellationToken);
        var terrain = await client.SubscribeAsync("SELECT * FROM Terrain", null, TestContext.Current.CancellationToken);
        var positions = await client.SubscribeAsync("SELECT * FROM PlayerPos", null, TestContext.Current.CancellationToken);

        // The continuous path: x 1 -> 10 along y=2, crossing A->B at x=4 and B->C at x=8. Every
        // step must leave the client holding its own position and the full 3x3 terrain
        // neighbourhood — served first by the origin (whose band covers the far side of each
        // line) and, after the invisible swap, by the destination.
        for (var cx = 2; cx <= 10; cx++)
        {
            await MoveAsync(client, Chunks.Id(cx, 2));
            var expectedX = cx;
            await ClusterFixture.WaitUntilAsync(
                () => positions.Rows.Any(row => Convert.ToUInt32(row.Columns["ChunkId"]) == Chunks.Id(expectedX, 2)),
                $"the client sees its own position at x={expectedX}");
            for (var dx = -1; dx <= 1; dx++)
            {
                for (var dy = -1; dy <= 1; dy++)
                {
                    var (nx, ny) = (expectedX + dx, 2 + dy);
                    if (nx is >= 0 and <= 11)
                    {
                        try
                        {
                            await ClusterFixture.WaitUntilAsync(
                                () => HasTerrain(terrain, nx, ny),
                                $"terrain ({nx},{ny}) visible while standing at ({expectedX},2)");
                        }
                        catch (Exception)
                        {
                            var map = cluster.HubEngine.CommittedView.Find<PlayerShardMap>(player)?.Shard;
                            var metrics = cluster.Hub.Metrics;
                            var rows = string.Join("; ", cluster.Nodes.Where(n => n.App is not null).SelectMany(
                                n => n.Runtime.OwnedShards.Select(s => (n.Name, Shard: s, Runtime: n.Runtime.TryGetShard(s)))
                                    .Where(m => m.Runtime?.Engine.CommittedView.Find<PlayerPos>(player) is not null)
                                    .Select(m =>
                                    {
                                        var pos = m.Runtime!.Engine.CommittedView.Find<PlayerPos>(player)!.Value;
                                        return $"{m.Name}/{SpatialShardStrategy.BlockOf(m.Shard)}: chunk={Chunks.At(pos.ChunkId)} steps={pos.Steps} borrowed={m.Runtime.BorrowedOwnerOf(m.Runtime.Engine.Schema.Get(typeof(PlayerPos)).Id, SchemaKeyCodec.Encode(m.Runtime.Engine.Schema.Get(typeof(PlayerPos)).PrimaryKey, player))}";
                                    })));
                            var monitors = string.Join("; ", cluster.Nodes.Where(n => n.App is not null).SelectMany(
                                n => n.Runtime.OwnedShards.Select(s => (n.Name, Shard: s, Monitor: n.Runtime.TryGetMonitor(s)))
                                    .Where(m => m.Monitor is not null)
                                    .Select(m => $"{m.Name}/{SpatialShardStrategy.BlockOf(m.Shard)}: crossed={m.Monitor!.CrossingsObserved} sent={m.Monitor.RequestsSent} strays={m.Monitor.StrayCount} sweeps={m.Monitor.SweepPasses}")));
                            Assert.Fail(
                                $"terrain ({nx},{ny}) missing at ({expectedX},2): map={map} started={metrics.HandoffsStarted} " +
                                $"completed={metrics.HandoffsCompleted} aborted={metrics.HandoffsAborted} " +
                                $"unresolved={metrics.HandoffsUnresolved} rateLimited={metrics.HandoffsRateLimited} " +
                                $"inFlight={metrics.HandoffsInFlight} requestsReceived={metrics.HandoffRequestsReceived} " +
                                $"terrainRows={terrain.Count} errors=[{string.Join("; ", resyncErrors)}] " +
                                $"rows=[{rows}] monitors=[{monitors}] events=[{string.Join("; ", saga.Events)}]");
                        }
                    }
                }
            }
        }

        // The player crossed two boundaries and ended owned by the far shard, with the client's
        // socket never dropping and no resync ever demanded of it. The trigger is commit-driven,
        // so a transfer suppressed by the rate limiter needs another step to re-fire — the wiggle
        // below is a player shifting their weight, not a workaround.
        var settled = System.Diagnostics.Stopwatch.StartNew();
        while (cluster.HubEngine.CommittedView.Find<PlayerShardMap>(player)?.Shard != BlockC)
        {
            Assert.True(settled.Elapsed < TestTime.Dilated(TimeSpan.FromSeconds(20)), "ownership must follow the walk to the far shard");
            try
            {
                await client.CallReducerAsync("Move", [Chunks.Id(10, 2)], TestContext.Current.CancellationToken);
            }
            catch (MelangeCallException)
            {
                // A step colliding with the transfer window; the next one re-fires the trigger.
            }

            await Task.Delay(150, TestContext.Current.CancellationToken);
        }

        // The hub map (what the loop above watches) flips before the release round-trip, and
        // HandoffEnded counts the completion only after it — wait for the count, don't race it.
        await ClusterFixture.WaitUntilAsync(
            () => cluster.Hub.Metrics.HandoffsCompleted >= 2,
            "both boundary crossings closed their sagas and counted");
        Assert.True(client.IsConnected, "the client must never observe a disconnect");
        Assert.False(disconnected);
        Assert.Empty(resyncErrors);
        Assert.Equal(0, terrain.Inconsistencies);
        Assert.Equal(0, positions.Inconsistencies);
    }

    private sealed class RecordingObserver : IPlayerHandoffObserver
    {
        public System.Collections.Concurrent.ConcurrentQueue<string> Events { get; } = new();

        public void OnApproach(ShardKey from, ShardKey to) => Events.Enqueue($"approach {B(from)}->{B(to)}");

        public void OnStarted(ShardKey from, ShardKey to) => Events.Enqueue($"started {B(from)}->{B(to)}");

        public void OnDestinationAuthoritative(ShardKey from, ShardKey to) => Events.Enqueue($"authoritative {B(from)}->{B(to)}");

        public void OnClosed(ShardKey from, ShardKey to, bool success) => Events.Enqueue($"closed {B(from)}->{B(to)} {success}");

        private static string B(ShardKey shard) => $"{SpatialShardStrategy.BlockOf(shard)}";
    }

    [Fact]
    public async Task A_reducer_call_made_mid_handoff_is_queued_invisibly_and_lands_on_the_destination()
    {
        await using var cluster = await StartAsync(shardNodes: 2);
        await SeedTerrainAsync(cluster, 0);
        await SeedTerrainAsync(cluster, 1);
        await using var client = cluster.CreateClient(TestTokens.For("queued-walker"));
        var player = TestTokens.IdentityOf("queued-walker");
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        await client.CallReducerAsync("Move", [Chunks.Id(3, 2)], TestContext.Current.CancellationToken);

        // Pause the saga between freeze and import: the player is frozen everywhere, which is
        // exactly when a naive design would surface an error to the player.
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reachedImport = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.Hub.HandoffStepHook = async step =>
        {
            if (step == "import")
            {
                reachedImport.TrySetResult();
                await gate.Task;
            }
        };
        try
        {
            await client.CallReducerAsync("Move", [Chunks.Id(4, 2)], TestContext.Current.CancellationToken);
            await client.CallReducerAsync("Move", [Chunks.Id(5, 2)], TestContext.Current.CancellationToken);
            await reachedImport.Task.WaitAsync(TestTime.Dilated(TimeSpan.FromSeconds(15)), TestContext.Current.CancellationToken);

            // Mid-freeze call: no error, no result yet — held at the gateway.
            var held = client.CallReducerAsync("Move", [Chunks.Id(6, 2)], TestContext.Current.CancellationToken);
            await Task.Delay(400, TestContext.Current.CancellationToken);
            Assert.False(held.IsCompleted, "the mid-handoff call must be held, not rejected");

            gate.TrySetResult();
            await held.WaitAsync(TestTime.Dilated(TimeSpan.FromSeconds(20)), TestContext.Current.CancellationToken);
        }
        finally
        {
            gate.TrySetResult();
            cluster.Hub.HandoffStepHook = null;
        }

        // The held call executed on the destination, in order, after the swap.
        await ClusterFixture.WaitUntilAsync(
            () => cluster.ShardOf(BlockB).Engine.CommittedView.Find<PlayerPos>(player)?.ChunkId == Chunks.Id(6, 2),
            "the queued call landed on the destination");
    }

    [Fact]
    public async Task A_completed_handoff_is_timed_and_each_node_reports_the_shards_it_owns()
    {
        using var metrics = new MetricCapture("melange.handoff.duration", "melange.shard.owned");
        await using var cluster = await StartAsync(shardNodes: 2);
        await SeedTerrainAsync(cluster, 0);
        await SeedTerrainAsync(cluster, 1);
        await using var client = cluster.CreateClient(TestTokens.For("timed-walker"));
        var player = TestTokens.IdentityOf("timed-walker");
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        await MoveAsync(client, Chunks.Id(3, 2));
        await MoveAsync(client, Chunks.Id(4, 2));
        await MoveAsync(client, Chunks.Id(5, 2));
        await ClusterFixture.WaitUntilAsync(
            () => cluster.ShardOf(BlockB).Engine.CommittedView.Find<PlayerPos>(player) is { } pos
                && cluster.ShardOf(BlockB).BorrowedOwnerOf(
                    cluster.ShardOf(BlockB).Engine.Schema.Get(typeof(PlayerPos)).Id,
                    SchemaKeyCodec.Encode(cluster.ShardOf(BlockB).Engine.Schema.Get(typeof(PlayerPos)).PrimaryKey, player)) is null
                && metrics.Of("melange.handoff.duration").Any(),
            "the transfer completed and was timed");

        Assert.All(metrics.Of("melange.handoff.duration"), static m => Assert.True(m.Value > 0));

        metrics.Observe();
        var nodeNames = cluster.Nodes.Select(static n => n.Name).ToHashSet();
        var owned = metrics.Of("melange.shard.owned")
            .Where(m => m.Tags.TryGetValue("node", out var node) && node is string name && nodeNames.Contains(name))
            .ToList();
        Assert.NotEmpty(owned);
        Assert.True(owned.Sum(static m => m.Value) >= 2, "the two seeded blocks are owned by this cluster's nodes");
    }

    [Fact]
    public async Task A_handoff_that_cannot_finish_counts_as_failed_with_its_reason()
    {
        using var metrics = new MetricCapture("melange.handoff.failed");
        await using var cluster = await StartAsync(shardNodes: 2);
        await SeedTerrainAsync(cluster, 0);
        await SeedTerrainAsync(cluster, 1);
        await using var client = cluster.CreateClient(TestTokens.For("stuck-walker"));
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        await client.CallReducerAsync("Move", [Chunks.Id(3, 2)], TestContext.Current.CancellationToken);

        // The hub loses the import's answer: the outcome is unknown, so the origin keeps its freeze
        // and the saga ends unresolved.
        cluster.Hub.HandoffStepHook = static step => step == "import"
            ? throw new TimeoutException("the import's answer was lost")
            : Task.CompletedTask;
        try
        {
            await client.CallReducerAsync("Move", [Chunks.Id(4, 2)], TestContext.Current.CancellationToken);
            await client.CallReducerAsync("Move", [Chunks.Id(5, 2)], TestContext.Current.CancellationToken);
            // This test's reason, not just any failure: the capture is process-wide, and a test in
            // parallel can count an aborted transfer first.
            await ClusterFixture.WaitUntilAsync(
                () => metrics.Of("melange.handoff.failed").Any(static m => (string?)m.Tags["reason"] == "unresolved"),
                "the stuck transfer was counted");
        }
        finally
        {
            cluster.Hub.HandoffStepHook = null;
        }

        Assert.Contains(metrics.Of("melange.handoff.failed"), static m => (string?)m.Tags["reason"] == "unresolved");
    }

    [Fact]
    public async Task A_call_past_the_gateways_held_call_cap_is_refused_as_transient()
    {
        await using var cluster = await StartAsync(shardNodes: 2);
        await SeedTerrainAsync(cluster, 0);
        await SeedTerrainAsync(cluster, 1);
        await using var client = cluster.CreateClient(TestTokens.For("capped-walker"));
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        await client.CallReducerAsync("Move", [Chunks.Id(3, 2)], TestContext.Current.CancellationToken);

        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reachedImport = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.Hub.HandoffStepHook = async step =>
        {
            if (step == "import")
            {
                reachedImport.TrySetResult();
                await gate.Task;
            }
        };
        List<Task> calls = [];
        try
        {
            await client.CallReducerAsync("Move", [Chunks.Id(4, 2)], TestContext.Current.CancellationToken);
            await client.CallReducerAsync("Move", [Chunks.Id(5, 2)], TestContext.Current.CancellationToken);
            await reachedImport.Task.WaitAsync(TestTime.Dilated(TimeSpan.FromSeconds(15)), TestContext.Current.CancellationToken);

            // The gateway holds 256 calls for a transfer. One more is refused at once, and nothing
            // was sent anywhere, so it is a retry, not an internal failure.
            for (var i = 0; i < 257; i++)
                calls.Add(client.CallReducerAsync("Move", [Chunks.Id(5, 2)], TestContext.Current.CancellationToken));
            var refused = await Assert.ThrowsAsync<MelangeCallException>(() => calls[^1]
                .WaitAsync(TestTime.Dilated(TimeSpan.FromSeconds(15)), TestContext.Current.CancellationToken));
            Assert.Equal(MelangeErrorCodes.Transient, refused.Code);
            Assert.True(refused.IsTransient);
        }
        finally
        {
            gate.TrySetResult();
            cluster.Hub.HandoffStepHook = null;
        }

        // The held ones replay on the destination once the transfer lands. Some may be refused
        // there (the replay is a burst the per-identity rate limit can see), but none is lost.
        foreach (var call in calls[..^1])
        {
            try
            {
                await call.WaitAsync(TestTime.Dilated(TimeSpan.FromSeconds(30)), TestContext.Current.CancellationToken);
            }
            catch (MelangeCallException exception)
            {
                Assert.NotEqual(MelangeErrorCodes.Internal, exception.Code);
            }
        }
    }

    [Fact]
    public async Task Killing_the_destination_mid_handoff_leaves_the_player_on_the_origin_alive_and_playable()
    {
        await using var cluster = await StartAsync(shardNodes: 2);
        await SeedTerrainAsync(cluster, 0);
        await SeedTerrainAsync(cluster, 1);
        var player = TestTokens.IdentityOf("survivor");
        var originOwner = cluster.Hub.Membership.GetAssignment(new ShardKey(BlockA))!.NodeName!;
        var destinationOwner = cluster.Hub.Membership.GetAssignment(new ShardKey(BlockB))!.NodeName!;
        Assert.NotEqual(originOwner, destinationOwner);

        await using var client = cluster.CreateClient(TestTokens.For("survivor"));
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        await client.CallReducerAsync("Move", [Chunks.Id(3, 2)], TestContext.Current.CancellationToken);
        await client.CallReducerAsync("EarnGold", [25], TestContext.Current.CancellationToken);

        var saga = new RecordingObserver();
        using var recording = cluster.Hub.Handoffs.Register(player, saga);
        cluster.Hub.HandoffStepHook = async step =>
        {
            if (step == "import")
                await cluster.StopNodeAsync(destinationOwner);
        };
        await client.CallReducerAsync("Move", [Chunks.Id(4, 2)], TestContext.Current.CancellationToken);
        await client.CallReducerAsync("Move", [Chunks.Id(5, 2)], TestContext.Current.CancellationToken);

        // The import's fate is unknowable, so the player freezes — until the revived
        // destination's log proves it never imported, and the origin aborts.
        var origin = cluster.Node(originOwner).Runtime.TryGetShard(new ShardKey(BlockA))!;
        await ClusterFixture.WaitUntilAsync(() => origin.PendingFreezes.Count == 1, "the freeze is pending");

        // The kill runs inside the (fire-and-forget) saga's hook; reviving before the stop
        // finished would race two apps over one log directory.
        await ClusterFixture.WaitUntilAsync(
            () => cluster.Node(destinationOwner).App is null, "the destination node finished stopping");
        cluster.Hub.HandoffStepHook = null;
        await cluster.StartNodeAsync(destinationOwner);

        // Same envelope as the origin-revival wait in the test below: the revived destination's
        // link reconnect, the reconciler's 1s cadence, and 15s per link round-trip all sit
        // between the restart and this resolution — sixty seconds covers one bad cycle of each.
        // The first close the hub hears is the reconciler's verdict on the killed saga.
        await ClusterFixture.WaitUntilAsync(
            () => saga.Events.Any(static e => e.StartsWith("closed ", StringComparison.Ordinal)),
            "the origin's reconciler resolved the unknowable import",
            timeoutSeconds: 60);
        Assert.EndsWith(" False", saga.Events.First(static e => e.StartsWith("closed ", StringComparison.Ordinal)));

        // The abort leaves the player on the origin, but standing at x=5, inside block B: the
        // origin's stray sweep asks for the handoff again within a second, and the revived
        // destination may take it. That retry is the design working, so the test does not race
        // it. It walks back into block A, through the same client with no reconnect, and checks
        // the player ends up owned once, by the origin, with its gold intact — never duplicated.
        Assert.True(client.IsConnected);
        await MoveAsync(client, Chunks.Id(2, 2));
        var destinationShard = cluster.Node(destinationOwner).Runtime.TryGetShard(new ShardKey(BlockB))!;
        await ClusterFixture.WaitUntilAsync(
            () => origin.PendingFreezes.Count == 0
                && origin.Engine.CommittedView.Find<PlayerPos>(player)?.ChunkId == Chunks.Id(2, 2)
                && !OwnsAuthoritatively<Pack>(destinationShard, player)
                && !OwnsAuthoritatively<PlayerPos>(destinationShard, player),
            "the player is back on the origin, at x=2, and the destination holds no authoritative copy");

        var kept = origin.Engine.CommittedView.Find<Pack>(player);
        Assert.NotNull(kept);
        Assert.Equal(25, kept!.Value.Gold);

        Assert.True(client.IsConnected);
    }

    /// <summary>
    /// Whether the shard holds the player's row as its own. A read-only border copy does not
    /// count: the player stands in the shard's band, and that copy is the visibility design working.
    /// </summary>
    private static bool OwnsAuthoritatively<T>(ShardRuntime shard, Identity player) where T : struct
    {
        if (shard.Engine.CommittedView.Find<T>(player) is null)
            return false;
        var table = shard.Engine.Schema.Get(typeof(T));
        return shard.BorrowedOwnerOf(table.Id, SchemaKeyCodec.Encode(table.PrimaryKey, player)) is null;
    }

    [Fact]
    public async Task Killing_the_origin_mid_handoff_leaves_the_player_on_the_destination_with_no_duplicate()
    {
        await using var cluster = await StartAsync(shardNodes: 2);
        await SeedTerrainAsync(cluster, 0);
        await SeedTerrainAsync(cluster, 1);
        var player = TestTokens.IdentityOf("crosser");
        var originOwner = cluster.Hub.Membership.GetAssignment(new ShardKey(BlockA))!.NodeName!;
        var destinationOwner = cluster.Hub.Membership.GetAssignment(new ShardKey(BlockB))!.NodeName!;

        await using var client = cluster.CreateClient(TestTokens.For("crosser"));
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        await client.CallReducerAsync("Move", [Chunks.Id(3, 2)], TestContext.Current.CancellationToken);
        await client.CallReducerAsync("EarnGold", [66], TestContext.Current.CancellationToken);

        // The import lands (destination authoritative, gateway swapped); the origin dies before
        // it can release.
        cluster.Hub.HandoffStepHook = async step =>
        {
            if (step == "release")
                await cluster.StopNodeAsync(originOwner);
        };
        await client.CallReducerAsync("Move", [Chunks.Id(4, 2)], TestContext.Current.CancellationToken);
        await client.CallReducerAsync("Move", [Chunks.Id(5, 2)], TestContext.Current.CancellationToken);
        var destination = cluster.Node(destinationOwner).Runtime.TryGetShard(new ShardKey(BlockB))!;
        await ClusterFixture.WaitUntilAsync(
            () => destination.Engine.CommittedView.Find<Pack>(player) is not null,
            "the destination holds the imported player");

        // The Pack is visible the instant the destination's import handler commits — while the
        // hub is still finishing the import round-trip. Clearing the hook on that evidence raced
        // the saga's release-step check (a hub-side window of a few milliseconds, stretched by a
        // loaded machine) and silently skipped the kill, leaving the origin alive and the wait
        // below eternal. The hook stays armed until its kill demonstrably ran.
        await ClusterFixture.WaitUntilAsync(
            () => cluster.Node(originOwner).App is null, "the hook's kill of the origin finished");
        cluster.Hub.HandoffStepHook = null;

        // Playable on the destination immediately, through the same connection.
        Assert.True(client.IsConnected);
        await client.CallReducerAsync("Move", [Chunks.Id(7, 2)], TestContext.Current.CancellationToken)
            .WaitAsync(TestTime.Dilated(TimeSpan.FromSeconds(20)), TestContext.Current.CancellationToken);
        Assert.Equal(Chunks.Id(7, 2), destination.Engine.CommittedView.Find<PlayerPos>(player)!.Value.ChunkId);
        Assert.Equal(66, destination.Engine.CommittedView.Find<Pack>(player)!.Value.Gold);

        // The revived origin replays its freeze, learns the import happened, and releases: no
        // duplicate — exactly one authoritative copy in the world. Two allowances make this wait
        // honest. Deadline: StartNodeAsync returns at Kestrel start, and the resolution then
        // needs the hub-link reconnect (10s challenge timeout per attempt, 0.5s retry), the
        // assignment-driven shard reopen and log recovery, the reconciler's 1s sweep, and two
        // link round-trips each under a 15s request timeout — sixty seconds covers one bad cycle
        // of every stage. Condition: the release deliberately keeps a row the border stream
        // already adopted as a marked copy (the player stands inside A's observer band during
        // the transfer), so "released" means absent or borrowed — never a second authority.
        await cluster.StartNodeAsync(originOwner);
        var posTable = destination.Engine.Schema.Get(typeof(PlayerPos));
        await ClusterFixture.WaitUntilAsync(
            () => cluster.Node(originOwner).Runtime.TryGetShard(new ShardKey(BlockA)) is { } reopened
                && (reopened.Engine.CommittedView.Find<PlayerPos>(player) is null
                    || reopened.BorrowedOwnerOf(posTable.Id, SchemaKeyCodec.Encode(posTable.PrimaryKey, player)) is not null),
            "the recovered origin released the transferred player",
            timeoutSeconds: 60);
    }
}
