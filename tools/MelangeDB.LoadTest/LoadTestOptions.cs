using System.Globalization;

namespace MelangeDB.LoadTest;

/// <summary>
/// Every knob the tool takes, with the defaults a first local run wants. One options type serves
/// all three subcommands; <c>serve</c> reads the world/cluster half, <c>drive</c> reads the
/// workload half, and <c>all</c> passes both through. The tool's flags are documented in
/// docs/LOAD-TESTING.md (they are the tool's, not MelangeDB option keys).
/// </summary>
public sealed class LoadTestOptions
{
    /// <summary>The range <c>Cluster:AzureFiles:SegmentBytes</c> takes, refused here before a cluster starts.</summary>
    private const long MinSegmentBytes = 1L << 20, MaxSegmentBytes = 1L << 30;

    // ---- serve: cluster and world shape ----

    /// <summary>Shard node count. Shards are assigned least-loaded-first across them.</summary>
    public int Nodes { get; set; } = 4;

    /// <summary>World width, in blocks (one block = one shard).</summary>
    public int WorldBlocksX { get; set; } = 2;

    /// <summary>World height, in blocks.</summary>
    public int WorldBlocksY { get; set; } = 2;

    /// <summary>Block width, in chunks.</summary>
    public int BlockChunksX { get; set; } = 8;

    /// <summary>Block height, in chunks.</summary>
    public int BlockChunksY { get; set; } = 8;

    /// <summary>
    /// Border band depth in chunks (Cluster:BorderBandChunks). 3 rather than the library default
    /// of 2, applying the documented derivation to this workload's walk speed: walkers step one
    /// chunk per step, so the band must cover margin + the chunks stepped during one handoff
    /// window with slack for a rate-limited retrigger.
    /// </summary>
    public int BandChunks { get; set; } = 3;

    /// <summary>Hysteresis margin in chunks (Cluster:HandoffMarginChunks).</summary>
    public int MarginChunks { get; set; } = 1;

    /// <summary>Per-entity transfer rate limit (Cluster:HandoffMinIntervalMs).</summary>
    public int HandoffMinIntervalMs { get; set; } = 2000;

    /// <summary>CommitLog:FsyncPolicy for every node: "interval" or "commit". Interval is the
    /// capacity-run default; per-commit measures the disk's fsync ceiling instead.</summary>
    public string Fsync { get; set; } = "interval";

    /// <summary>CommitLog:FsyncIntervalMs when <see cref="Fsync"/> is "interval".</summary>
    public int FsyncIntervalMs { get; set; } = 50;

    /// <summary>The hub's HTTP port (gateway + stats). 0 binds an ephemeral port and prints it.</summary>
    public int Port { get; set; }

    /// <summary>The address the hub binds. Use 0.0.0.0 to accept a remote driver.</summary>
    public string Listen { get; set; } = "127.0.0.1";

    /// <summary>Data root for logs and hot stores. Defaults to a fresh temp directory, deleted on exit.</summary>
    public string? DataPath { get; set; }

    /// <summary>serve only: exit after this many seconds. 0 means run until Ctrl+C.</summary>
    public int ServeSeconds { get; set; }

    /// <summary>
    /// Cluster:HeartbeatIntervalMs for every node. Null means the subcommand's own default: serve
    /// keeps the 250 ms it has always run with; failover uses the library default, because the
    /// window it measures is the one a deployment on defaults gets.
    /// </summary>
    public int? HeartbeatMs { get; set; }

    /// <summary>Cluster:FailureTimeoutMs for every node. Null means the subcommand's default (see <see cref="HeartbeatMs"/>).</summary>
    public int? FailureTimeoutMs { get; set; }

    /// <summary>
    /// serve: trace every reducer and sum its write-lock split — locked time and the post-commit
    /// part of it, where subscription fan-out runs — into the stats endpoint. Sets
    /// Telemetry:SlowReducerMs to 0, because the split rides the slow-reducer event; tracing every
    /// transaction costs a little, so it is off unless a run asks for the split.
    /// </summary>
    public bool LockSplit { get; set; }

    /// <summary>
    /// <c>--fast-failover</c>: sets <c>Cluster:FastFailoverOnLinkLoss</c>, so a killed node is declared
    /// dead when its link drops rather than at the failure timeout. The harness kills a process on
    /// one machine, which is exactly the case the option is for.
    /// </summary>
    public bool FastFailover { get; set; }

    /// <summary>
    /// HotStore:Engine for every node: "inmemory" or "paged". The flag's "faster", the paged store's
    /// name before 0.6, is read as "paged", so recorded command lines still run.
    /// </summary>
    public string HotStore { get; set; } = "inmemory";

    /// <summary>HotStore:MemoryBudgetBytes for every node, in MiB; null keeps the library's 128 MiB.</summary>
    public int? BudgetMb { get; set; }

    // ---- failover: the reassignment-window measurement ----

    /// <summary>Ballast rows on the measured shard, one run per entry — the shard-heat sweep.</summary>
    public IReadOnlyList<int> FailoverRows { get; set; } = [10_000, 100_000, 1_000_000];

    /// <summary>Payload bytes per ballast row.</summary>
    public int RowBytes { get; set; } = 256;

    // ---- serve/all: a paged working set larger than the memory budget, rewritten throughout ----

    /// <summary><c>--ballast-rows</c>: ballast rows seeded across every block at serve start; 0 seeds none.</summary>
    public int BallastRows { get; set; }

    /// <summary><c>--ballast-churn</c>: ballast rows rewritten per second while serving, so a paged log accrues garbage to compact.</summary>
    public int BallastChurnPerSecond { get; set; }

    /// <summary>
    /// <c>--azure-blob</c>: <c>failover</c>, <c>serve</c> and <c>all</c> keep the shards in Azure Blob
    /// storage. <c>env:NAME</c> reads a connection string from that environment variable (an emulator,
    /// or an account); anything else is an account's blob endpoint, used with
    /// <c>DefaultAzureCredential</c>. Null, the default, keeps them in the shared directory.
    /// </summary>
    public string? AzureBlob { get; set; }

    /// <summary>
    /// <c>--azure-files</c>: the same on an Azure Files share (<c>Cluster:ShardStorage = AzureFiles</c>).
    /// <c>env:NAME</c> reads a connection string; anything else is an account's file endpoint, used with
    /// <c>DefaultAzureCredential</c> and the backup intent, as <c>UseAzureFilesShardStorage()</c> does.
    /// </summary>
    public string? AzureFiles { get; set; }

    /// <summary><c>--azure-share</c>: <c>Cluster:AzureFiles:Share</c>, a share that exists; null leaves the library default.</summary>
    public string? AzureShare { get; set; }

    /// <summary><c>--azure-files-segment-bytes</c>: <c>Cluster:AzureFiles:SegmentBytes</c>; null leaves the library default.</summary>
    public long? AzureFilesSegmentBytes { get; set; }

    /// <summary>
    /// <c>--azure-min-append-ms</c>: <c>Cluster:AzureBlob:MinAppendIntervalMs</c> or
    /// <c>Cluster:AzureFiles:MinAppendIntervalMs</c>, whichever storage is named; null leaves the library default.
    /// </summary>
    public int? AzureMinAppendMs { get; set; }

    /// <summary>
    /// <c>--azure-container</c>: the blob container a run works in. Empty, the default, makes one of
    /// the run's own and removes it at the end; one named is kept. <c>failover</c> always makes its own.
    /// </summary>
    public string AzureContainer { get; set; } = "";

    /// <summary>
    /// <c>--azure-prefix</c>: the directory in the share a run works in (<c>Cluster:AzureFiles:Prefix</c>),
    /// as <see cref="AzureContainer"/> is for blobs.
    /// </summary>
    public string AzurePrefix { get; set; } = "";

    /// <summary>Where the shards are kept, as a run's summary names it: <c>filesystem</c>, <c>azure-blob</c> or <c>azure-files</c>.</summary>
    public string ShardStorage => AzureBlob is not null ? "azure-blob" : AzureFiles is not null ? "azure-files" : "filesystem";

    /// <summary>
    /// <c>--replicas 0|1</c>: <c>Cluster:ShardReplicas</c> for the failover measurement. With 1 (the
    /// library default) the survivor keeps a warm replica and promotes it; 0 measures the cold
    /// reopen the replica replaces.
    /// </summary>
    public int Replicas { get; set; } = 1;

    /// <summary>The <c>--replicas</c> values <c>failover</c> measures in turn: <c>0,1</c> times each size cold and warm.</summary>
    public IReadOnlyList<int> FailoverReplicas { get; set; } = [1];

    /// <summary>Records committed after the snapshot and before the kill: the log tail recovery replays.</summary>
    public int TailRecords { get; set; } = 10_000;

    /// <summary>Kills per sweep entry; the window is reported as a distribution over them.</summary>
    public int Repeat { get; set; } = 3;

    /// <summary>Gateway clients on the measured shard, each calling Move at <see cref="TickHz"/>.</summary>
    public int Clients { get; set; } = 20;

    // ---- drive: workload ----

    /// <summary>The gateway address to drive, e.g. ws://127.0.0.1:5000/gateway.</summary>
    public Uri? Address { get; set; }

    /// <summary>Concurrent simulated players, each a real websocket client.</summary>
    public int Players { get; set; } = 200;

    /// <summary>
    /// drive: only the first this-many players move; the rest connect, subscribe, and receive.
    /// Null means everyone moves. Holds the commit rate fixed across a subscriber sweep.
    /// </summary>
    public int? Movers { get; set; }

    /// <summary>
    /// drive: subscribe to an area of interest, the chunks within this many chunks of the player
    /// (a square of side 2R+1), rescoped on every chunk step, instead of everything the server
    /// scopes to the player's shard and band. Null keeps the shard-wide subscriptions.
    /// </summary>
    public int? AoiRadius { get; set; }

    /// <summary>
    /// drive: every player roams inside the block it spawned in and never crosses into another
    /// shard, so a run has no handoffs while everything else (steps, re-scopes, commits) carries on.
    /// Seam walkers are off with it. Separates handoff cost from the rest of the game's shape.
    /// </summary>
    public bool StayInBlock { get; set; }

    /// <summary>
    /// serve (and all): mark the game shape's position table, <c>PlayerPos</c>, conflated
    /// (road-to-0.6 phase 37), as if it declared <c>[Table(Conflate = true)]</c>. The A/B switch:
    /// one build, run with and without it.
    /// </summary>
    public bool ConflatePositions { get; set; }

    /// <summary>
    /// all: start the serve process with workstation GC (DOTNET_gcServer=0) instead of the Server GC
    /// the tool is built with, which is what a Web SDK host runs. Reproduces the measurements
    /// taken before phase 31.
    /// </summary>
    public bool WorkstationGc { get; set; }

    /// <summary>Movement reducer calls per player per second.</summary>
    public double TickHz { get; set; } = 15;

    /// <summary>A walker steps one chunk every this many ticks; other ticks re-commit in place.
    /// 30 at 15 Hz is a chunk step every 2 s — roughly the reference workload's sprint.</summary>
    public int ChunkEveryTicks { get; set; } = 30;

    /// <summary>Fraction of players that are seam walkers, oscillating across a shard boundary so
    /// handoff and border traffic is continuously exercised.</summary>
    public double SeamFraction { get; set; } = 0.25;

    /// <summary>The measured window, in seconds (excludes warm-up).</summary>
    public int DurationSeconds { get; set; } = 120;

    /// <summary>Warm-up seconds excluded from every reported statistic.</summary>
    public int WarmupSeconds { get; set; } = 10;

    /// <summary>Optional time-series output file; .json writes JSON, anything else CSV.</summary>
    public string? OutPath { get; set; }

    /// <summary>Poll the serve side's /loadtest/stats endpoint (derived from the address).</summary>
    public bool PollServerStats { get; set; } = true;

    /// <summary>Seconds between periodic progress/stats samples.</summary>
    public int SampleSeconds { get; set; } = 10;

    // ---- all ----

    /// <summary>all only: host the serve side on a background task in this process instead of a
    /// separate one. For the smoke test and debugging; contaminates measurement, and says so.</summary>
    public bool InProcessServer { get; set; }

    public string World => $"{WorldBlocksX}x{WorldBlocksY} blocks of {BlockChunksX}x{BlockChunksY} chunks";

    public int WorldChunksX => WorldBlocksX * BlockChunksX;

    public int WorldChunksY => WorldBlocksY * BlockChunksY;

    /// <summary>The small-and-fast preset: a two-node world, a handful of players, under 30 s.</summary>
    public void ApplySmoke()
    {
        Nodes = 2;
        WorldBlocksX = 2;
        WorldBlocksY = 1;
        BlockChunksX = 4;
        BlockChunksY = 4;
        Players = 8;
        TickHz = 10;
        ChunkEveryTicks = 4;
        SeamFraction = 1.0;
        DurationSeconds = 12;
        WarmupSeconds = 3;
        HandoffMinIntervalMs = 500;
        SampleSeconds = 5;
    }

    /// <summary>The leak-watching preset: long window, so the memory series shows a trend.</summary>
    public void ApplySoak()
    {
        DurationSeconds = 300;
        WarmupSeconds = 15;
    }

    /// <summary>Parses argv after the subcommand. Returns null (having printed why) on bad input.</summary>
    public static LoadTestOptions? Parse(string[] args, int from, TextWriter error)
    {
        var options = new LoadTestOptions();
        for (var i = from; i < args.Length; i++)
        {
            var flag = args[i];
            switch (flag)
            {
                case "--smoke":
                    options.ApplySmoke();
                    continue;
                case "--soak":
                    options.ApplySoak();
                    continue;
                case "--no-stats":
                    options.PollServerStats = false;
                    continue;
                case "--in-process-server":
                    options.InProcessServer = true;
                    continue;
                case "--lock-split":
                    options.LockSplit = true;
                    continue;
                case "--fast-failover":
                    options.FastFailover = true;
                    continue;
                case "--workstation-gc":
                    options.WorkstationGc = true;
                    continue;
                case "--stay-in-block":
                    options.StayInBlock = true;
                    continue;
                case "--conflate-positions":
                    options.ConflatePositions = true;
                    continue;
            }

            if (i + 1 >= args.Length)
            {
                error.WriteLine($"Flag {flag} needs a value.");
                return null;
            }

            var value = args[++i];
            try
            {
                switch (flag)
                {
                    case "--nodes": options.Nodes = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--world-blocks": (options.WorldBlocksX, options.WorldBlocksY) = ParsePair(value); break;
                    case "--block-chunks": (options.BlockChunksX, options.BlockChunksY) = ParsePair(value); break;
                    case "--band": options.BandChunks = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--margin": options.MarginChunks = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--handoff-min-ms": options.HandoffMinIntervalMs = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--fsync":
                        if (value is not ("interval" or "commit"))
                        {
                            error.WriteLine($"--fsync takes 'interval' or 'commit', not '{value}'.");
                            return null;
                        }

                        options.Fsync = value;
                        break;
                    case "--fsync-interval-ms": options.FsyncIntervalMs = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--port": options.Port = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--listen": options.Listen = value; break;
                    case "--data": options.DataPath = value; break;
                    case "--serve-seconds": options.ServeSeconds = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--heartbeat-ms": options.HeartbeatMs = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--failure-timeout-ms": options.FailureTimeoutMs = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--hot-store":
                        if (value is not ("inmemory" or "paged" or "faster"))
                        {
                            error.WriteLine($"--hot-store takes 'inmemory' or 'paged', not '{value}'.");
                            return null;
                        }

                        options.HotStore = value == "faster" ? "paged" : value;
                        break;
                    case "--paged-engine":
                        // HotStore:PagedEngine's flag. MelangeLog is the only engine since 0.6, so
                        // naming it changes nothing, and naming FASTER is refused as the setting is.
                        if (value != "melangelog")
                        {
                            error.WriteLine($"--paged-engine '{value}' is not an engine: FASTER was removed in 0.6 and MelangeLog is the only one. Drop the flag.");
                            return null;
                        }

                        break;
                    case "--budget-mb": options.BudgetMb = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--rows":
                        options.FailoverRows = value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                            .Select(static v => int.Parse(v, CultureInfo.InvariantCulture)).ToArray();
                        break;
                    case "--row-bytes": options.RowBytes = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--ballast-rows": options.BallastRows = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--ballast-churn": options.BallastChurnPerSecond = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--tail": options.TailRecords = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--replicas":
                        options.FailoverReplicas = value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                            .Select(static v => int.Parse(v, CultureInfo.InvariantCulture)).ToArray();
                        options.Replicas = options.FailoverReplicas[0];
                        break;
                    case "--azure-blob": options.AzureBlob = value; break;
                    case "--azure-files": options.AzureFiles = value; break;
                    case "--azure-share": options.AzureShare = value; break;
                    case "--azure-files-segment-bytes": options.AzureFilesSegmentBytes = long.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--azure-container": options.AzureContainer = value; break;
                    case "--azure-prefix": options.AzurePrefix = value; break;
                    case "--azure-min-append-ms": options.AzureMinAppendMs = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--repeat": options.Repeat = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--clients": options.Clients = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--address": options.Address = new Uri(value); break;
                    case "--players": options.Players = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--movers": options.Movers = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--aoi":
                        options.AoiRadius = int.Parse(value, CultureInfo.InvariantCulture);
                        if (options.AoiRadius < 1)
                        {
                            error.WriteLine("--aoi takes a radius of at least 1 chunk: a walker's next step must stay in view.");
                            return null;
                        }

                        break;
                    case "--tick-hz": options.TickHz = double.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--chunk-every": options.ChunkEveryTicks = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--seam-fraction": options.SeamFraction = double.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--duration-seconds": options.DurationSeconds = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--warmup-seconds": options.WarmupSeconds = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--sample-seconds": options.SampleSeconds = int.Parse(value, CultureInfo.InvariantCulture); break;
                    case "--out": options.OutPath = value; break;
                    default:
                        error.WriteLine($"Unknown flag {flag}. See docs/LOAD-TESTING.md.");
                        return null;
                }
            }
            catch (Exception exception) when (exception is FormatException or OverflowException)
            {
                error.WriteLine($"Flag {flag} could not parse '{value}'.");
                return null;
            }
        }

        if (ShardStorageRefusal(options) is { } refusal)
        {
            error.WriteLine(refusal);
            return null;
        }

        return options;

        // The shard storage flags: one storage, and each of its own flags only with it.
        static string? ShardStorageRefusal(LoadTestOptions options)
        {
            if (options.AzureBlob is not null && options.AzureFiles is not null)
                return "--azure-blob and --azure-files name two shard storages: name one.";
            if (options.AzureFiles is null && (options.AzureShare is not null || options.AzureFilesSegmentBytes is not null || options.AzurePrefix.Length > 0))
                return "--azure-share, --azure-files-segment-bytes and --azure-prefix apply only with --azure-files.";
            if (options.AzureBlob is null && options.AzureContainer.Length > 0)
                return "--azure-container applies only with --azure-blob.";
            if (options.AzureMinAppendMs is { } interval && (interval < 0 || (options.AzureBlob is null && options.AzureFiles is null)))
                return "--azure-min-append-ms takes 0 or more milliseconds, with --azure-blob or --azure-files.";
            if (options.AzureShare is { Length: 0 })
                return "--azure-share names a share: it cannot be empty.";
            if (options.AzureFilesSegmentBytes is { } bytes && bytes is < MinSegmentBytes or > MaxSegmentBytes)
                return $"--azure-files-segment-bytes takes {MinSegmentBytes} (1 MiB) to {MaxSegmentBytes} (1 GiB), as Cluster:AzureFiles:SegmentBytes does; not {bytes}.";
            return null;
        }

        static (int, int) ParsePair(string value)
        {
            var parts = value.Split('x', 2);
            return (int.Parse(parts[0], CultureInfo.InvariantCulture), int.Parse(parts[1], CultureInfo.InvariantCulture));
        }
    }
}
