using BenchmarkDotNet.Attributes;
using MelangeDB.Core;
using Microsoft.Extensions.Logging.Abstractions;

namespace MelangeDB.Benchmarks;

/// <summary>
/// The group-commit measurement (road-to-0.2 phase 17): sustained durable commits under
/// concurrent callers, per-commit fsync. Contention is the parameter, because contention is what
/// group commit converts into batches — while one caller's fsync is in flight the others run
/// their bodies, append buffered, and park, and the next flush covers them all. One caller is the
/// control: a lone committer pays exactly the old inline latency, so its row should match the
/// pre-phase-17 commit path. The interesting number is per-commit mean time falling as callers
/// rise while every commit remains individually durable before its Invoke returns.
/// <para>
/// The engine-level hotspot measurement (HotspotMeasurementTests, published in
/// docs/CLUSTERING.md) is the end-to-end version of this on a real shard node; this row isolates
/// the engine commit path with no cluster machinery around it.
/// </para>
/// <para>
/// Road-to-0.7 phase 41's cost gate adds two things. <see cref="AsyncCommit"/> runs every row both
/// ways round the commit path, forced on this local log (<c>CommitLogOptions.CommitPath</c>, internal):
/// sync, callers block in <c>Invoke</c> as today; async, they await <c>InvokeAsync</c>. And a 256-caller row whose callers are pool
/// work items rather than threads of their own, as a server's connections are: there a blocked
/// caller holds a pool thread, which is the cost the phase exists to remove.
/// </para>
/// </summary>
[MemoryDiagnoser]
public class GroupCommitBenchmarks : IDisposable
{
    private const int CommitsPerCaller = 32;

    /// <summary>From this many callers up, each caller is a pool work item, not a thread of its own.</summary>
    private const int PoolCallers = 256;

    private string _root = string.Empty;
    private MelangeEngine _engine = null!;
    private Identity _caller;
    private long _next;

    /// <summary>
    /// Concurrent committers. One is the uncontended control; the rest form batches; 256 are pool
    /// work items (<see cref="PoolCallers"/>).
    /// </summary>
    [Params(1, 4, 16, PoolCallers)]
    public int Callers { get; set; }

    /// <summary>Phase 41's switch: off, callers block in <c>Invoke</c>; on, they await <c>InvokeAsync</c>.</summary>
    [ParamsSource(typeof(GateArms), nameof(GateArms.AsyncCommit))]
    public bool AsyncCommit { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        _root = Directory.CreateTempSubdirectory("melange-bench-group-").FullName;
        var options = new MelangeDbOptions
        {
            HotStore = { Path = Path.Combine(_root, "hot"), MemoryBudgetBytes = 64 * 1024 * 1024 },
            CommitLog = { Path = Path.Combine(_root, "log"), FsyncPolicy = FsyncPolicy.OnCommit, CommitPath = AsyncCommit ? CommitPath.Async : CommitPath.Sync },
            Snapshots = { Enabled = false },
        };
        Directory.CreateDirectory(options.HotStore.Path);
        _engine = new MelangeEngine(options, BenchSchema.For(nameof(CommitRow)), NullLoggerFactory.Instance);
        _caller = Identity.Hash("bench");
    }

    [Benchmark(Description = "durable commits under contention", OperationsPerInvoke = 16 * CommitsPerCaller)]
    public void DurableCommits()
    {
        // Every invocation commits the same total regardless of Callers, so per-op numbers
        // compare across rows: 16 × 32 commits split over however many callers are contending.
        var perCaller = 16 * CommitsPerCaller / Callers;
        if (Callers >= PoolCallers)
        {
            var callers = new Task[Callers];
            for (var c = 0; c < callers.Length; c++)
                callers[c] = AsyncCommit ? Task.Run(() => CommitAsync(perCaller)) : Task.Run(() => Commit(perCaller));
            Task.WaitAll(callers);
            return;
        }

        var threads = Enumerable.Range(0, Callers).Select(_ => new Thread(() =>
        {
            if (AsyncCommit)
                CommitAsync(perCaller).GetAwaiter().GetResult();
            else
                Commit(perCaller);
        })).ToArray();
        foreach (var thread in threads)
            thread.Start();
        foreach (var thread in threads)
            thread.Join();
    }

    private void Commit(int count)
    {
        for (var i = 0; i < count; i++)
        {
            var id = (ulong)Interlocked.Increment(ref _next);
            _engine.Invoke("bench", _caller, ctx => ctx.Db.Insert(new CommitRow { Id = id, Payload = [] }));
        }
    }

    private async Task CommitAsync(int count)
    {
        for (var i = 0; i < count; i++)
        {
            var id = (ulong)Interlocked.Increment(ref _next);
            await _engine.InvokeAsync("bench", _caller, ctx => ctx.Db.Insert(new CommitRow { Id = id, Payload = [] })).ConfigureAwait(false);
        }
    }

    [GlobalCleanup]
    public void Cleanup() => Dispose();

    public void Dispose()
    {
        _engine?.Dispose();
        GC.SuppressFinalize(this);
        try
        {
            if (_root.Length > 0)
                Directory.Delete(_root, recursive: true);
        }
        catch (IOException)
        {
            // A store handle Windows has not released yet; the temp reaper gets it.
        }
    }
}
