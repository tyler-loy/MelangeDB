using System.Globalization;

namespace MelangeDB.StorageThreads;

/// <summary>A run's settings, from the command line.</summary>
internal sealed class Settings
{
    public string Driver { get; private set; } = "files";

    public int Shards { get; private set; } = 16;

    public int Nodes { get; private set; } = 4;

    public int Rate { get; private set; } = 3000;

    public int Connections { get; private set; } = 384;

    public int DurationSeconds { get; private set; } = 60;

    public double LatencyMs { get; private set; } = 8;

    public double TailMs { get; private set; } = 250;

    public double TailPercent { get; private set; } = 1;

    public int MinAppendMs { get; private set; }

    public int MinThreads { get; private set; }

    public int Cursors { get; private set; } = 4;

    public int CursorMs { get; private set; } = 50;

    public bool Replicas { get; private set; } = true;

    public int FailureTimeoutMs { get; private set; } = 5000;

    public long SegmentBytes { get; private set; } = 1 << 20;

    public int WindowSeconds { get; private set; } = 10;

    public int ConnectMs { get; private set; } = 20;

    public bool CallersOnThreads { get; private set; }

    /// <summary>Null: the log decides (a shipped log, which every shard here is, takes the async path).</summary>
    public bool? AsyncCommit { get; private set; }

    public string? BlobConnectionString { get; private set; }

    public string? BlobUri { get; private set; }

    public string? FilesConnectionString { get; private set; }

    public string? FilesUri { get; private set; }

    public string Share { get; private set; } = "melange-shards";

    /// <summary>Whether the run is against a real account, whose latency needs no injecting.</summary>
    public bool OnAccount => BlobConnectionString is not null || BlobUri is not null || FilesConnectionString is not null || FilesUri is not null;

    public static string Usage =>
        """
        melange storage threads: many shards whose logs ship to slow storage, without Azure, or on an
        account.

          --driver files|blob|memory the Azure Files driver on an in-memory share (default), the blob
                                     driver on Azurite in Docker, or an in-memory store with no driver
          --async-commit true|false  force road-to-0.7 phase 41's commit path: true, callers await the
                                     commit; false, they hold their thread through it, as before the
                                     phase (default: the log decides, and a shipped log is async)
          --blob-connection-string S the blob driver against this account or emulator, not Docker
          --blob-uri U               the blob driver against this account's blob endpoint, signed
                                     in with DefaultAzureCredential (a VM's managed identity)
          --files-connection-string S
          --files-uri U              the Files driver against a real share, by connection string or by
                                     the account's file endpoint and DefaultAzureCredential
          --share NAME               that share, which must exist (melange-shards)
                                     On an account each run works in a container or directory of its
                                     own and deletes it when it ends; pass --latency-ms 0, since the
                                     account brings its own
          --shards N                 shards, spread over the nodes (16)
          --nodes N                  storage instances, one per node, in this process (4)
          --rate N                   reducer calls a second, all shards together (3000)
          --connections N            callers, each one call at a time from a pool thread (384)
          --duration-seconds N       (60)
          --latency-ms X             each storage request's latency (8)
          --tail-ms X --tail-percent P
                                     P% of requests take about X instead (250, 1)
          --min-append-ms N          Cluster:Azure*:MinAppendIntervalMs, or the memory store's own (0)
          --min-threads N            ThreadPool.SetMinThreads(N, N) first; 0 leaves the default (0)
          --cursors N --cursor-ms N  saved files per shard, one rewritten every N ms (4, 50)
          --replicas true|false      a warm replica of each shard on the next node (true; the memory
                                     driver has none)
          --failure-timeout-ms N     Cluster:FailureTimeoutMs, the storage deadline (5000)
          --segment-bytes N          Cluster:AzureFiles:SegmentBytes (1048576)
          --window-seconds N         the timeline's step (10)
          --connect-ms N             a new connection's setup, made on the thread pool as the SDK
                                     makes one; 0 for none (20; Azure Files only, Azurite has its own)
          --callers pool|threads     where the callers run: pool threads, as a shard node runs
                                     reducers (default), or a thread each, which leaves the pool to
                                     the storage alone
        """;

    public static Settings Parse(string[] args)
    {
        var settings = new Settings();
        bool? replicas = null;
        for (var i = 0; i < args.Length; i++)
        {
            var name = args[i];
            if (name is "-h" or "--help")
                throw new ArgumentException(Usage);
            if (i + 1 >= args.Length)
                throw new ArgumentException($"{name} needs a value.\n\n{Usage}");
            var value = args[++i];
            switch (name)
            {
                case "--driver":
                    settings.Driver = value is "files" or "blob" or "memory" ? value : throw new ArgumentException("--driver is files, blob or memory.");
                    break;
                case "--shards": settings.Shards = Int(value); break;
                case "--nodes": settings.Nodes = Int(value); break;
                case "--rate": settings.Rate = Int(value); break;
                case "--connections": settings.Connections = Int(value); break;
                case "--duration-seconds": settings.DurationSeconds = Int(value); break;
                case "--latency-ms": settings.LatencyMs = Double(value); break;
                case "--tail-ms": settings.TailMs = Double(value); break;
                case "--tail-percent": settings.TailPercent = Double(value); break;
                case "--min-append-ms": settings.MinAppendMs = Int(value); break;
                case "--min-threads": settings.MinThreads = Int(value); break;
                case "--cursors": settings.Cursors = Int(value); break;
                case "--cursor-ms": settings.CursorMs = Int(value); break;
                case "--replicas": replicas = bool.Parse(value); break;
                case "--failure-timeout-ms": settings.FailureTimeoutMs = Int(value); break;
                case "--segment-bytes": settings.SegmentBytes = long.Parse(value, CultureInfo.InvariantCulture); break;
                case "--window-seconds": settings.WindowSeconds = Int(value); break;
                case "--connect-ms": settings.ConnectMs = Int(value); break;
                case "--async-commit": settings.AsyncCommit = bool.Parse(value); break;
                case "--blob-connection-string": settings.BlobConnectionString = value; break;
                case "--blob-uri": settings.BlobUri = value; break;
                case "--files-connection-string": settings.FilesConnectionString = value; break;
                case "--files-uri": settings.FilesUri = value; break;
                case "--share": settings.Share = value; break;
                case "--callers":
                    settings.CallersOnThreads = value switch
                    {
                        "pool" => false,
                        "threads" => true,
                        _ => throw new ArgumentException("--callers is pool or threads."),
                    };
                    break;
                default:
                    throw new ArgumentException($"Unknown option {name}.\n\n{Usage}");
            }
        }

        if (settings.BlobUri is not null && settings.BlobConnectionString is not null)
            throw new ArgumentException("--blob-uri or --blob-connection-string, not both.");
        if (settings.FilesUri is not null && settings.FilesConnectionString is not null)
            throw new ArgumentException("--files-uri or --files-connection-string, not both.");
        if ((settings.BlobUri ?? settings.BlobConnectionString) is not null && settings.Driver != "blob")
            throw new ArgumentException("--blob-uri and --blob-connection-string go with --driver blob.");
        if ((settings.FilesUri ?? settings.FilesConnectionString) is not null && settings.Driver != "files")
            throw new ArgumentException("--files-uri and --files-connection-string go with --driver files.");
        if (replicas == true && settings.Driver == "memory")
            throw new ArgumentException("The memory driver keeps nothing for a replica to follow: --replicas false, or another driver.");
        settings.Replicas = replicas ?? settings.Driver != "memory";
        if (settings.Nodes < 1 || settings.Shards < 1 || settings.Connections < settings.Shards || settings.Rate < 1)
            throw new ArgumentException("--nodes and --shards must be at least 1, --connections at least --shards, --rate at least 1.");
        if (settings.Replicas && settings.Nodes < 2)
            throw new ArgumentException("A replica needs a second node: --nodes 2 or more, or --replicas false.");
        return settings;
    }

    private static int Int(string value) => int.Parse(value, CultureInfo.InvariantCulture);

    private static double Double(string value) => double.Parse(value, CultureInfo.InvariantCulture);

    public override string ToString() => string.Create(
        CultureInfo.InvariantCulture,
        $"driver {Driver}, {Shards} shards on {Nodes} nodes, {Rate} calls/s from {Connections} callers, {DurationSeconds}s; " +
        $"callers on {(CallersOnThreads ? "threads of their own" : "pool threads")}; " +
        $"commit {AsyncCommit switch { true => "async (forced)", false => "sync (forced)", null => "as the log decides" }}; {(OnAccount ? "on an account; " : "")}storage latency {LatencyMs} ms ({TailPercent}% at ~{TailMs} ms), new connection {ConnectMs} ms, min append {MinAppendMs} ms, deadline {FailureTimeoutMs} ms; " +
        $"{Cursors} saved files/shard every {CursorMs} ms; replicas {(Replicas ? "on" : "off")}; " +
        $"min threads {(MinThreads > 0 ? MinThreads.ToString(CultureInfo.InvariantCulture) : "default")}");
}
