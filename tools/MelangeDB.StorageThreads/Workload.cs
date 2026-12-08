using System.Diagnostics;
using System.Globalization;
using MelangeDB.Core;
using MelangeDB.Storage.Azure;
using MelangeDB.Storage.Azure.Tests;

namespace MelangeDB.StorageThreads;

[Table]
public partial struct Move
{
    [PrimaryKey]
    [AutoInc]
    public ulong Id;

    public ulong Caller;

    public long At;
}

/// <summary>
/// A shard node's storage work, several nodes in one process as the load tool's <c>all</c> runs them:
/// shards opened on the driver, callers committing from pool threads one call at a time each (a
/// connection's receive loop, as a shard node runs reducers), saved files rewritten often (the
/// cluster's cursors), and a warm replica of each shard on the next node, refreshed as a shard node's
/// follower refreshes it.
/// </summary>
internal sealed class Workload
{
    private static readonly SchemaRegistry Schema = new(new MelangeDB.Generated.MelangeModel().Tables());
    private readonly Settings _settings;
    private readonly string _root;
    private readonly CountingLoggers _loggers;
    private readonly List<IShardStorage> _storages = [];
    private readonly List<Shard> _shards = [];
    private readonly List<Task> _loops = [];
    private readonly CancellationTokenSource _stop = new();
    private Thread? _follower;
    private long _failures;
    private string? _firstFailure;
    private long _refreshes;
    private long _refreshFailures;
    private string? _firstRefreshFailure;

    public Workload(Settings settings, string root, CountingLoggers loggers)
    {
        _settings = settings;
        _root = root;
        _loggers = loggers;
    }

    public Histogram Calls { get; } = new();

    public Histogram Staleness { get; } = new();

    public long Failures => Interlocked.Read(ref _failures);

    public string? FirstFailure => Volatile.Read(ref _firstFailure);

    public long Refreshes => Interlocked.Read(ref _refreshes);

    public long RefreshFailures => Interlocked.Read(ref _refreshFailures);

    public string? FirstRefreshFailure => Volatile.Read(ref _firstRefreshFailure);

    public void AddStorage(IShardStorage storage) => _storages.Add(storage);

    private string ShardDataPath(int node) => Path.Combine(_root, $"node-{node}", "shards");

    /// <summary>Opens every shard on its node, and its replica on the next node.</summary>
    public void Open()
    {
        for (var i = 0; i < _settings.Shards; i++)
        {
            var node = i % _storages.Count;
            var shardKey = (ulong)(i + 1);
            var options = new MelangeDbOptions
            {
                HotStore = { Path = Path.Combine(_root, "hot", $"shard-{shardKey}") },
                CommitLog = { FsyncPolicy = FsyncPolicy.OnCommit, CommitPath = _settings.AsyncCommit switch { true => CommitPath.Async, false => CommitPath.Sync, null => CommitPath.Auto } },
                Resume = { RetentionWindowSeconds = 0 },
                Telemetry = { Enabled = false },
                Cluster = { ShardDataPath = ShardDataPath(node) },
            };
            var store = _storages[node].Open(new ShardStoreRequest { Shard = shardKey, Term = 1, Options = options, LoggerFactory = _loggers });
            options.CommitLog.Path = Path.Combine(store.Directory, "log");
            options.CommitLog.Term = 1;
            options.Events.DeadLetterPath = Path.Combine(store.Directory, "deadletter");
            Directory.CreateDirectory(options.CommitLog.Path);
            var engine = new MelangeEngine(options, Schema, _loggers, null, null, 0, null, null, store);
            var mirror = _settings.Replicas ? _storages[(node + 1) % _storages.Count].Follow(shardKey, ShardDataPath((node + 1) % _storages.Count)) : null;
            _shards.Add(new Shard(shardKey, engine, store, mirror));
        }
    }

    /// <summary>Starts the callers, the saved files and the replicas' follower.</summary>
    public void Start()
    {
        var perShard = _settings.Connections / _settings.Shards;
        var period = TimeSpan.FromSeconds((double)_settings.Connections / _settings.Rate);
        for (var c = 0; c < _settings.Connections; c++)
        {
            var shard = _shards[c % _shards.Count];
            var caller = Identity.Hash($"caller-{c}");
            var id = (ulong)c;
            if (_settings.CallersOnThreads)
            {
                var done = new TaskCompletionSource();
                new Thread(() =>
                {
                    CallLoop(shard, caller, id, period, _stop.Token, onThread: true).GetAwaiter().GetResult();
                    done.SetResult();
                }) { IsBackground = true, Name = $"caller {c}" }.Start();
                _loops.Add(done.Task);
            }
            else
            {
                _loops.Add(Task.Run(() => CallLoop(shard, caller, id, period, _stop.Token, onThread: false)));
            }
        }

        if (_settings.Cursors > 0)
        {
            foreach (var shard in _shards)
                _loops.Add(Task.Run(() => CursorLoop(shard, _stop.Token)));
        }

        if (_settings.Replicas)
        {
            _follower = new Thread(Follow) { IsBackground = true, Name = "replica follower" };
            _follower.Start();
        }
    }

    /// <summary>One connection: a call, its reply, the next call at its time, from a pool thread each time (or from a thread of its own).</summary>
    private async Task CallLoop(Shard shard, Identity caller, ulong id, TimeSpan period, CancellationToken ct, bool onThread)
    {
        var next = Stopwatch.GetTimestamp() + (long)(Random.Shared.NextDouble() * period.TotalSeconds * Stopwatch.Frequency);
        var step = (long)(period.TotalSeconds * Stopwatch.Frequency);
        while (!ct.IsCancellationRequested)
        {
            var wait = Stopwatch.GetElapsedTime(Stopwatch.GetTimestamp(), next);
            if (onThread)
            {
                if (ct.WaitHandle.WaitOne(wait > TimeSpan.Zero ? wait : TimeSpan.Zero))
                    return;
            }
            else
            {
                try
                {
                    if (wait > TimeSpan.Zero)
                        await Task.Delay(wait, ct).ConfigureAwait(false);
                    else
                        await Task.Yield();
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }

            if (wait < TimeSpan.FromSeconds(-1))
                next = Stopwatch.GetTimestamp(); // Far behind: a client waits for its reply, it does not queue calls.
            next += step;

            var started = Stopwatch.GetTimestamp();
            try
            {
                // Road-to-0.7 phase 41's two paths, as the engine's log decides: on the async one the caller
                // awaits its commit and gives its thread back while the log ships; on the sync one the
                // thread waits the shipment out.
                if (shard.Engine.AsyncCommit)
                    await shard.Engine.InvokeAsync("move", caller, ctx => ctx.Db.Move.Insert(new Move { Caller = id, At = started })).ConfigureAwait(false);
                else
                    shard.Engine.Invoke("move", caller, ctx => ctx.Db.Move.Insert(new Move { Caller = id, At = started }));
                Calls.Record(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }
            catch (Exception exception)
            {
                Interlocked.Increment(ref _failures);
                Interlocked.CompareExchange(ref _firstFailure, $"shard {shard.Key}: {exception.GetType().Name}: {exception.Message}", null);
            }
        }
    }

    /// <summary>The cluster's cursors: a shard's saved files, one rewritten every few milliseconds and announced.</summary>
    private async Task CursorLoop(Shard shard, CancellationToken ct)
    {
        var directory = Path.Combine(shard.Store.Directory, "cursors");
        Directory.CreateDirectory(directory);
        var padding = new string('x', 200);
        for (var n = 0; !ct.IsCancellationRequested; n++)
        {
            try
            {
                await Task.Delay(_settings.CursorMs, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            var path = Path.Combine(directory, $"c{n % _settings.Cursors}.cursor");
            try
            {
                File.WriteAllText(path, string.Create(CultureInfo.InvariantCulture, $"{shard.Engine.Log.HeadLsn} {padding}"));
                shard.Engine.NotifyFileSaved(path);
            }
            catch (IOException)
            {
                // Being read for an upload: the next rewrite carries it.
            }
        }
    }

    /// <summary>
    /// A shard node's replica follower: every 50 ms, each replica whose last refresh finished at
    /// least 500 ms ago starts another, off this thread, as the node starts it.
    /// </summary>
    private void Follow()
    {
        var interval = TimeSpan.FromMilliseconds(500);
        while (!_stop.IsCancellationRequested)
        {
            var now = Stopwatch.GetTimestamp();
            foreach (var shard in _shards)
            {
                if (shard.Mirror is not { } mirror)
                    continue;
                shard.History.Enqueue((now, shard.Engine.Log.DurableLsn));
                if (shard.Refreshing is { } running)
                {
                    if (running.IsCompleted)
                    {
                        shard.Refreshing = null;
                        if (running.Exception is { } failure)
                        {
                            Interlocked.Increment(ref _refreshFailures);
                            Interlocked.CompareExchange(ref _firstRefreshFailure, $"shard {shard.Key}: {failure.GetBaseException().Message}", null);
                        }
                        else
                        {
                            Interlocked.Increment(ref _refreshes);
                            shard.MirrorHead = mirror.HeadLsn;
                        }
                    }
                }

                // How long ago the owner's stored log first passed what the copy holds.
                while (shard.History.TryPeek(out var oldest) && oldest.Lsn <= shard.MirrorHead)
                    shard.History.Dequeue();
                Staleness.Record(shard.History.TryPeek(out var first) ? Stopwatch.GetElapsedTime(first.At, now).TotalMilliseconds : 0);

                if (shard.Refreshing is null && (shard.Started == 0 || Stopwatch.GetElapsedTime(shard.Started) >= interval))
                {
                    shard.Started = now;
                    shard.Refreshing = Refresh(mirror);
                }
            }

            Thread.Sleep(50);
        }
    }

    /// <summary>How a shard node starts a replica's refresh (<c>ShardNodeRuntime.AdvanceMirror</c>).</summary>
    private static Task Refresh(IShardMirror mirror) => mirror.RefreshAsync();

    /// <summary>Stops everything and closes every shard, as a node shutting down does. Returns how long the shards took to close.</summary>
    public async Task<TimeSpan> StopAsync()
    {
        _stop.Cancel();
        var loops = Task.WhenAll(_loops);
        if (await Task.WhenAny(loops, Task.Delay(TimeSpan.FromSeconds(60))).ConfigureAwait(false) != loops)
            Console.WriteLine("  (callers still inside a call after 60 s; closing anyway)");
        _follower?.Join(TimeSpan.FromSeconds(10));

        var started = Stopwatch.GetTimestamp();
        foreach (var shard in _shards)
        {
            if (shard.Refreshing is { } refreshing)
                await Task.WhenAny(refreshing, Task.Delay(TimeSpan.FromSeconds(30))).ConfigureAwait(false);
            shard.Mirror?.Dispose();
            shard.Engine.Dispose();
        }

        return Stopwatch.GetElapsedTime(started);
    }

    private sealed class Shard(ulong key, MelangeEngine engine, IShardStore store, IShardMirror? mirror)
    {
        public ulong Key { get; } = key;

        public MelangeEngine Engine { get; } = engine;

        public IShardStore Store { get; } = store;

        public IShardMirror? Mirror { get; } = mirror;

        public Task? Refreshing { get; set; }

        public long Started { get; set; }

        public ulong MirrorHead { get; set; }

        public Queue<(long At, ulong Lsn)> History { get; } = new();
    }
}
