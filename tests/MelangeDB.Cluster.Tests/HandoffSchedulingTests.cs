using System.Diagnostics;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// Saturates the process's shared thread pool, so it runs alone: every other test in the process
/// would queue behind the same backlog.
/// </summary>
[CollectionDefinition(nameof(PoolSaturationCollection), DisableParallelization = true)]
public sealed class PoolSaturationCollection;

/// <summary>
/// A handoff saga's steps run on dedicated threads on both ends (phase 36), so a saga's time does not
/// follow the shared thread pool's queue. Under load the pool held thousands of queued items and each
/// of the saga's round trips waited in it twice.
/// </summary>
[Collection(nameof(PoolSaturationCollection))]
public class HandoffPoolSaturationTests
{
    /// <summary>
    /// More blocking work items than the pool has threads, so its queue drains only as fast as the
    /// pool injects threads, about two a second. A saga whose steps waited in that queue would take
    /// tens of seconds; on the handoff threads it takes what its steps take. The test thread waits
    /// without awaiting, since resuming an <c>await</c> would itself need the pool.
    /// </summary>
    [Fact]
    public async Task A_handoff_completes_while_the_shared_thread_pool_is_saturated()
    {
        await using var cluster = await ClusterFixture.StartAsync(shardNodes: 2, heartbeatMs: 150, failureTimeoutMs: 60_000);
        var originOwner = await cluster.EnsureShardOwnedAsync(1);
        var destinationOwner = await cluster.EnsureShardOwnedAsync(2);
        Assert.NotEqual(originOwner.Name, destinationOwner.Name);
        var origin = originOwner.Runtime.TryGetShard(new ShardKey(1))!;
        var destination = destinationOwner.Runtime.TryGetShard(new ShardKey(2))!;

        // Once unsaturated, so the measured saga pays no first-use costs.
        var warmup = TestTokens.IdentityOf("pool-warmup-traveller");
        origin.ReducerHost.Call("GrantGold", warmup, 1u, 1);
        await cluster.Coordinator.TransferPlayerAsync(warmup, new ShardKey(1), new ShardKey(2), TestContext.Current.CancellationToken);

        var player = TestTokens.IdentityOf("pool-starved-traveller");
        origin.ReducerHost.Call("GrantGold", player, 1u, 500);
        var gateway = new ClosingObserver();
        using var registration = cluster.Hub.Handoffs.Register(player, gateway);

        var bound = TestTime.Dilated(TimeSpan.FromSeconds(5));
        var blockers = new Blockers();
        Task transfer;
        TimeSpan elapsed;
        long queued;
        try
        {
            ThreadPool.GetMinThreads(out var minWorkers, out _);
            var count = Math.Max(ThreadPool.ThreadCount, minWorkers) + 128;
            for (var i = 0; i < count; i++)
                ThreadPool.UnsafeQueueUserWorkItem(static b => b.Block(), blockers, preferLocal: false);
            Assert.True(
                SpinWait.SpinUntil(() => ThreadPool.PendingWorkItemCount >= 64, TestTime.Dilated(TimeSpan.FromSeconds(10))),
                $"the pool never backed up: {ThreadPool.PendingWorkItemCount} queued, {ThreadPool.ThreadCount} threads");

            var stopwatch = Stopwatch.StartNew();
            transfer = cluster.Coordinator.TransferPlayerAsync(player, new ShardKey(1), new ShardKey(2), CancellationToken.None);
            var closed = SpinWait.SpinUntil(() => gateway.Closed is not null, bound);
            elapsed = stopwatch.Elapsed;
            queued = ThreadPool.PendingWorkItemCount;
            Assert.True(
                closed,
                $"the saga did not close within {bound.TotalSeconds:F0} s while the pool had {queued} work items queued: " +
                $"freeze {cluster.Hub.Metrics.HandoffFreeze.Count}, import {cluster.Hub.Metrics.HandoffImport.Count}, " +
                $"release {cluster.Hub.Metrics.HandoffRelease.Count} answered");
        }
        finally
        {
            blockers.Release();
        }

        await transfer;
        Assert.True(gateway.Closed);
        Assert.True(queued > 0, "the pool's queue drained before the saga closed; the test measured nothing");
        Assert.Equal(500, destination.Engine.CommittedView.Find<PlayerState>(player)!.Value.Gold);
        Assert.Null(origin.Engine.CommittedView.Find<PlayerState>(player));
        TestContext.Current.SendDiagnosticMessage($"saga closed in {elapsed.TotalMilliseconds:F0} ms with {queued} pool items queued");
    }

    private sealed class Blockers
    {
        private volatile bool _released;

        // Sleeping, not waiting on an event: the pool does not count it as blocking, so it adds threads
        // only at its starvation rate.
        public void Block()
        {
            while (!_released)
                Thread.Sleep(5);
        }

        public void Release() => _released = true;
    }

    private sealed class ClosingObserver : IPlayerHandoffObserver
    {
        private volatile object? _closed;

        public bool? Closed => (bool?)_closed;

        public void OnApproach(ShardKey from, ShardKey to)
        {
        }

        public void OnStarted(ShardKey from, ShardKey to)
        {
        }

        public void OnDestinationAuthoritative(ShardKey from, ShardKey to)
        {
        }

        public void OnClosed(ShardKey from, ShardKey to, bool success) => _closed = success;
    }
}

/// <summary>
/// What the handoff threads must not do: hold a saga past its timeout, or outlive their runtime.
/// </summary>
public class HandoffSchedulingTests
{
    /// <summary>Where this class's clusters keep their shards; overridden to run it on another storage.</summary>
    private protected virtual IClusterStorage? Storage => null;

    /// <summary>
    /// A step that never answers holds one of the origin's handoff threads. The saga's own request
    /// timeout still ends it, from the timer, whatever the threads are doing; the saga aborts before
    /// the import, and another player's handoff completes on the remaining thread meanwhile.
    /// </summary>
    [Fact]
    public async Task A_blocked_step_still_times_out_and_other_handoffs_proceed()
    {
        await using var cluster = await ClusterFixture.StartAsync(storage: Storage, shardNodes: 2, heartbeatMs: 150, failureTimeoutMs: 60_000);
        var originOwner = await cluster.EnsureShardOwnedAsync(1);
        var destinationOwner = await cluster.EnsureShardOwnedAsync(2);
        Assert.NotEqual(originOwner.Name, destinationOwner.Name);
        var origin = originOwner.Runtime.TryGetShard(new ShardKey(1))!;
        var destination = destinationOwner.Runtime.TryGetShard(new ShardKey(2))!;
        var stuck = TestTokens.IdentityOf("stuck-traveller");
        var other = TestTokens.IdentityOf("unhindered-traveller");
        origin.ReducerHost.Call("GrantGold", stuck, 1u, 500);
        origin.ReducerHost.Call("GrantGold", other, 1u, 700);

        using var gate = new ManualResetEventSlim();
        var blocked = 0;
        originOwner.Runtime.BeforeHandoffStep = type =>
        {
            if (type == "handoff-freeze" && Interlocked.Exchange(ref blocked, 1) == 0)
                gate.Wait();
        };
        try
        {
            cluster.Hub.HandoffRequestTimeoutMs = 1_000;
            var stopwatch = Stopwatch.StartNew();
            var timedOut = await Assert.ThrowsAsync<NodeLinkException>(() => cluster.Coordinator.TransferPlayerAsync(
                stuck, new ShardKey(1), new ShardKey(2), TestContext.Current.CancellationToken));
            Assert.Contains("handoff-freeze", timedOut.Message);
            Assert.True(stopwatch.Elapsed < TestTime.Dilated(TimeSpan.FromSeconds(10)), $"the timeout fired after {stopwatch.Elapsed}");
            Assert.Equal(1, cluster.Hub.Metrics.HandoffsAborted);
            Assert.Equal(0, cluster.Hub.Metrics.HandoffsUnresolved);

            cluster.Hub.HandoffRequestTimeoutMs = 15_000;
            Assert.False(gate.IsSet);
            await cluster.Coordinator.TransferPlayerAsync(other, new ShardKey(1), new ShardKey(2), TestContext.Current.CancellationToken);
            Assert.Equal(700, destination.Engine.CommittedView.Find<PlayerState>(other)!.Value.Gold);
        }
        finally
        {
            originOwner.Runtime.BeforeHandoffStep = null;
            gate.Set();
        }

        // The freeze lands after its saga gave up (its answer is the second the origin sends); the
        // origin's reconciler aborts it, and the player is writable where it was.
        await ClusterFixture.WaitUntilAsync(
            () => originOwner.Metrics.SentByType.GetValueOrDefault("handoff-freeze-ok") >= 2, "the late freeze landed");
        await ClusterFixture.WaitUntilAsync(
            () => origin.PendingFreezes.Count == 0, "the origin's reconciler resolved the late freeze");
        origin.ReducerHost.Call("GrantGold", stuck, 1u, 1);
        Assert.Equal(501, origin.Engine.CommittedView.Find<PlayerState>(stuck)!.Value.Gold);
    }

    [Fact]
    public async Task The_handoff_threads_stop_with_their_runtime()
    {
        var cluster = await ClusterFixture.StartAsync(storage: Storage, shardNodes: 1, heartbeatMs: 150, failureTimeoutMs: 60_000);
        var node = cluster.Nodes.Single();
        var nodeThreads = node.Runtime.HandoffScheduler;
        var hubThreads = cluster.Hub.HandoffScheduler;
        Assert.True(nodeThreads.AnyThreadAlive);
        Assert.True(hubThreads.AnyThreadAlive);

        await cluster.StopNodeAsync(node.Name);
        await ClusterFixture.WaitUntilAsync(() => !nodeThreads.AnyThreadAlive, "the node's handoff threads exited");

        await cluster.DisposeAsync();
        await ClusterFixture.WaitUntilAsync(() => !hubThreads.AnyThreadAlive, "the hub's handoff threads exited");
    }
}
