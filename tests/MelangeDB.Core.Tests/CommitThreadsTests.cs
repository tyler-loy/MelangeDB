using System.Diagnostics;
using Xunit;

namespace MelangeDB.Core.Tests;

/// <summary>
/// Moves the process's shared thread pool's minimum and leans on the pool, so it runs alone.
/// </summary>
[CollectionDefinition(nameof(CommitThreadsCollection), DisableParallelization = true)]
public sealed class CommitThreadsCollection;

/// <summary>
/// What road-to-0.7 phase 41 exists for: callers committing to a shard whose storage takes tens of
/// milliseconds to accept a write do not hold pool threads while it does. Phase 39's driver failed
/// under the game load because every commit waiting on the storage held one, about 100 at once, and
/// the pool's default minimum injects threads at a couple a second.
/// <para>
/// The mutation check this test was written against: with the <c>await</c> in
/// <see cref="MelangeReducerHost.CallAsync"/> replaced by <c>.GetAwaiter().GetResult()</c>, every
/// caller holds its thread through the shipment, batches shrink to the threads the pool has, and
/// this test fails on the shipment count and the pool's growth.
/// </para>
/// </summary>
[Collection(nameof(CommitThreadsCollection))]
public sealed class CommitThreadsTests
{
    private const int Callers = 300;
    private const int CallsEach = 5;
    private const int ShipLatencyMs = 35;

    private static readonly int TimeScale =
        int.TryParse(Environment.GetEnvironmentVariable("MELANGE_TEST_TIME_SCALE"), out var scale) && scale > 0 ? scale : 1;

    [Fact]
    public async Task Three_hundred_callers_on_a_35_ms_storage_commit_in_shipment_sized_batches_on_the_pool_minimum()
    {
        var root = Directory.CreateTempSubdirectory("melange-commit-threads-").FullName;
        var shipper = new LatencyShipper { LatencyMs = ShipLatencyMs };
        var options = new MelangeDbOptions
        {
            HotStore = { Path = Path.Combine(root, "hot") },
            CommitLog = { Path = Path.Combine(root, "log"), AsyncCommit = true },
            Telemetry = { Enabled = false },
        };
        var engine = new MelangeEngine(
            options, EngineHarness.GeneratedRegistry(typeof(Player)), null, null, null, 0, null, warmStartSource: null,
            shardStore: new MemoryShardStore(root, shipper));
        var next = 0;
        var host = TestReducerHost.Create(
            engine,
            options,
            TestReducerHost.Reducer("Join", ctx =>
            {
                var id = Interlocked.Increment(ref next);
                ctx.Db.Insert(new Player { Id = Identity.Hash($"player-{id}"), Name = "P", RoomId = 1 });
            }));

        ThreadPool.GetMinThreads(out var minWorkers, out var minIo);
        ThreadPool.SetMinThreads(Environment.ProcessorCount, minIo);
        using var sampling = new CancellationTokenSource();
        var peakThreads = 0;
        try
        {
            // Warm: first-use costs (the JIT, the loop's first shipment) are not what is measured.
            await host.CallAsync("Join", EngineHarness.Caller, ConnectionId.None, ReadOnlyMemory<byte>.Empty);
            var startThreads = ThreadPool.ThreadCount;
            var sampler = new Thread(() =>
            {
                while (!sampling.IsCancellationRequested)
                {
                    peakThreads = Math.Max(peakThreads, ThreadPool.ThreadCount);
                    Thread.Sleep(2);
                }
            }) { IsBackground = true };
            sampler.Start();
            var shipsBefore = shipper.Ships;
            var stopwatch = Stopwatch.StartNew();

            var callers = Enumerable.Range(0, Callers).Select(_ => Task.Run(async () =>
            {
                for (var i = 0; i < CallsEach; i++)
                    await host.CallAsync("Join", EngineHarness.Caller, ConnectionId.None, ReadOnlyMemory<byte>.Empty);
            })).ToArray();

            // Waited for without awaiting: resuming an await would itself want a pool thread.
            var all = Task.WhenAll(callers);
            var bound = TimeSpan.FromSeconds(30 * TimeScale);
            Assert.True(
                ((IAsyncResult)all).AsyncWaitHandle.WaitOne(bound),
                $"{callers.Count(static c => c.IsCompleted)} of {Callers} callers finished in {bound.TotalSeconds:F0} s; " +
                $"{shipper.Ships - shipsBefore} shipments, {ThreadPool.ThreadCount} pool threads, {ThreadPool.PendingWorkItemCount} queued");
            stopwatch.Stop();
            sampling.Cancel();
            sampler.Join();
            await all;

            var calls = Callers * CallsEach;
            var ships = shipper.Ships - shipsBefore;
            TestContext.Current.SendDiagnosticMessage(
                $"{calls} calls in {stopwatch.ElapsedMilliseconds} ms ({calls / stopwatch.Elapsed.TotalSeconds:F0}/s), " +
                $"{ships} shipments, pool {startThreads} -> peak {peakThreads} (minimum {Environment.ProcessorCount})");

            // Everything committed, durably, once.
            Assert.Equal((ulong)calls + 1, engine.Log.DurableLsn);
            Assert.Equal(calls + 1, engine.CommittedView.Count<Player>());

            // Batches the size of the callers, not of the pool: each caller has one call in flight,
            // so a round of 300 calls takes a shipment or two. Callers that each held a thread
            // through the shipment would batch only as many as the pool has threads.
            Assert.True(ships <= CallsEach * 4, $"{ships} shipments for {calls} calls from {Callers} callers");

            // And the pool did not have to grow far past its minimum to get there. It creates threads
            // up to the minimum on demand, at once; past it, only by injection, which is the stall.
            // Some injection is expected: 300 callers contend for the engine's write lock, a monitor
            // the pool counts as blocking, and on a 4-core CI runner that alone grew it by 9. A
            // caller holding its thread through the shipment grows it by tens (32 to 104 measured),
            // and the shipment count above already fails that case on its own.
            var ceiling = Math.Max(startThreads, Environment.ProcessorCount);
            Assert.True(
                peakThreads - ceiling <= Math.Max(16, Environment.ProcessorCount),
                $"the pool grew from {startThreads} to {peakThreads} threads (minimum {Environment.ProcessorCount})");
        }
        finally
        {
            sampling.Cancel();
            ThreadPool.SetMinThreads(minWorkers, minIo);
            engine.Dispose();
            try
            {
                Directory.Delete(root, recursive: true);
            }
            catch (IOException)
            {
            }
        }
    }
}
