using System.Globalization;

namespace MelangeDB.Core;

/// <summary>
/// A stopped filesystem shard directory (<c>{Cluster:ShardDataPath}/shard-{k}</c>), read as the parts a
/// shard storage keeps: the inverse of <see cref="ShardLogMaterializer"/>, for moving a shard into a
/// storage whose system of record is not a directory (the Azure Blob driver's push). <b>Unstable before
/// 1.0.</b>
/// <para>
/// The log is read as recovery would read it, and nothing is written: each sealed segment up to its
/// cut (what a fenced former owner wrote past it is left out), the live one to its last whole record
/// (a torn tail is left out), and every record must follow the one before it. What it hands back are
/// byte ranges of the segment files, each a run of whole frames without the file header: the form a
/// <see cref="IShardLogShipper"/> is given, which the materializer reads back.
/// </para>
/// <para>
/// It holds the log's <c>melange.lock</c> until it is disposed, so a running engine refuses to start on
/// the directory meanwhile, and one already running makes the open fail.
/// </para>
/// </summary>
public sealed class ShardDirectoryReader : IDisposable
{
    /// <summary>
    /// The rarely written files a shard publishes (<see cref="IShardStore.PublishFile"/>), relative to
    /// the shard's directory: the epoch, its lineage, the shape history and the originator record.
    /// </summary>
    public static IReadOnlyList<string> PublishedFiles => PublishedPaths;

    /// <summary>The same files, by their name in the log directory.</summary>
    internal static readonly string[] PublishedLogFiles =
        [FileCommitLog.EpochFileName, EpochLineage.FileName, ShapeHistory.FileName, OriginatorRecord.FileName];

    private static readonly string[] PublishedPaths = [.. PublishedLogFiles.Select(static name => "log/" + name)];

    private const string BaseFileName = "melange.base";
    private const string AppendedDirectory = "deadletter";
    private FileStream? _lock;

    private ShardDirectoryReader(string directory, FileStream? lockFile)
    {
        Directory = directory;
        _lock = lockFile;
    }

    /// <summary>The shard's directory, as a full path.</summary>
    public string Directory { get; }

    /// <summary>The term of the live log segment: the last owner's. Zero for a log that never opened under one (a restored shard's).</summary>
    public long Term { get; private set; }

    /// <summary>The highest LSN truncation has removed (<c>melange.base</c>), or 0.</summary>
    public ulong BaseLsn { get; private set; }

    /// <summary>The last LSN of the log: <see cref="BaseLsn"/> when it holds no record above it.</summary>
    public ulong HeadLsn { get; private set; }

    /// <summary>The snapshot, or null when there is none.</summary>
    public ShardSnapshotFile? Snapshot { get; private set; }

    /// <summary>The log's records, in log order, as runs of whole frames. Never empty runs.</summary>
    public IReadOnlyList<ShardLogRun> Log { get; private set; } = [];

    /// <summary>The <see cref="PublishedFiles"/> the directory holds, relative to it with <c>/</c>.</summary>
    public IReadOnlyList<string> Published { get; private set; } = [];

    /// <summary>The often-written files (cursors, sidecars, event checkpoints), relative to the directory with <c>/</c>.</summary>
    public IReadOnlyList<string> Saved { get; private set; } = [];

    /// <summary>The files that only grow (dead letters), relative to the directory with <c>/</c>.</summary>
    public IReadOnlyList<string> Appended { get; private set; } = [];

    /// <summary>The recorded AutoInc originator (<c>log/melange.originator</c>), or null when none is recorded.</summary>
    public ushort? Originator { get; private set; }

    /// <summary>
    /// Reads a shard directory, taking its lock first.
    /// </summary>
    /// <param name="shardDirectory">The shard's directory: the one holding <c>log/</c>.</param>
    /// <param name="maxRunBytes">The most bytes one <see cref="ShardLogRun"/> spans, unless it is one record: a longer segment is split between records.</param>
    /// <exception cref="DirectoryNotFoundException">The directory, or its log, does not exist.</exception>
    /// <exception cref="InvalidOperationException">A running engine holds the directory, or it is a storage's working copy rather than a shard directory.</exception>
    /// <exception cref="InvalidDataException">The log would not recover: damaged, with a gap, or short of its snapshot.</exception>
    public static ShardDirectoryReader Open(string shardDirectory, long maxRunBytes)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardDirectory);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxRunBytes);
        var directory = Path.GetFullPath(shardDirectory);
        var logDirectory = Path.Combine(directory, "log");
        if (File.Exists(Path.Combine(directory, ShardStoreRequest.WorkingCopyMarker)))
        {
            throw new InvalidOperationException(
                $"'{directory}' is a node's working copy of shard storage that is not a filesystem (it holds " +
                $"{ShardStoreRequest.WorkingCopyMarker}), not a shard directory. Read the shard from that storage instead.");
        }

        if (!LogSegments.IsLogDirectory(logDirectory))
            throw new DirectoryNotFoundException($"'{directory}' holds no shard log (log/{LogSegments.LegacyFileName} or log/{LogSegments.FileName}).");

        var reader = new ShardDirectoryReader(directory, TakeLock(logDirectory));
        try
        {
            reader.Read(logDirectory, maxRunBytes);
            return reader;
        }
        catch
        {
            reader.Dispose();
            throw;
        }
    }

    /// <summary>The log's lock, as a live engine holds it; null on read-only media, which no engine writes.</summary>
    private static FileStream? TakeLock(string logDirectory)
    {
        try
        {
            return new FileStream(
                Path.Combine(logDirectory, FileCommitLog.LockFileName), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
        }
        catch (UnauthorizedAccessException)
        {
            return null;
        }
        catch (IOException exception)
        {
            throw new InvalidOperationException(
                $"'{logDirectory}' is open by a running engine. Stop every node of the cluster before moving its shards: " +
                "what a running owner writes meanwhile would be left behind.",
                exception);
        }
    }

    private void Read(string logDirectory, long maxRunBytes)
    {
        BaseLsn = ReadBase(Path.Combine(logDirectory, BaseFileName));
        var manifest = LogSegments.Load(logDirectory);
        Term = manifest.ActiveSegment.Term;

        var runs = new List<ShardLogRun>();
        var last = 0UL;
        foreach (var (term, file, cut) in manifest.SealedSegments.Select(static s => (s.Term, s.File, (ulong?)s.Cut))
                     .Append((manifest.ActiveSegment.Term, manifest.ActiveSegment.File, null)))
        {
            var path = Path.Combine(logDirectory, file);
            if (!File.Exists(path))
            {
                // Truncation removes a sealed segment once all of it is below the base; a live one
                // that was never written to has no file yet.
                if (cut is null || cut <= BaseLsn)
                    continue;
                throw new InvalidDataException($"'{path}' is missing, and the log needs it: it holds records up to LSN {cut}, above the base {BaseLsn}.");
            }

            using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read);
            long from = -1, to = -1;
            ulong runLast = 0;
            foreach (var record in LogFileFormat.WalkRecords(stream, path))
            {
                if (cut is { } sealedAt && record.Lsn > sealedAt)
                    break; // A former owner's, written after it was fenced.
                var follows = last == 0 ? record.Lsn <= BaseLsn + 1 : record.Lsn == last + 1;
                if (!follows)
                {
                    throw new InvalidDataException(
                        $"The log in '{logDirectory}' jumps from LSN {(last == 0 ? BaseLsn : last)} to {record.Lsn} in '{file}': committed history is missing.");
                }

                var end = record.Offset + FileCommitLog.FrameSize + record.Payload.Length;
                if (from >= 0 && end - from > maxRunBytes)
                {
                    runs.Add(new ShardLogRun(term, path, from, to, runLast));
                    from = -1;
                }

                if (from < 0)
                    from = record.Offset;
                to = end;
                runLast = record.Lsn;
                last = record.Lsn;
            }

            if (from >= 0)
                runs.Add(new ShardLogRun(term, path, from, to, runLast));
        }

        Log = runs;
        HeadLsn = Math.Max(BaseLsn, last);

        var snapshotPath = Path.Combine(logDirectory, SnapshotFile.FileName);
        if (File.Exists(snapshotPath))
        {
            ulong lsn;
            using (var snapshot = new SnapshotReader(snapshotPath))
                lsn = snapshot.Header.Lsn;
            if (HeadLsn < lsn)
            {
                throw new InvalidDataException(
                    $"The log in '{logDirectory}' ends at LSN {HeadLsn}, but its snapshot at LSN {lsn} proves records up to it were durable.");
            }

            Snapshot = new ShardSnapshotFile(snapshotPath, lsn);
        }

        var published = new List<string>();
        var saved = new List<string>();
        var appended = new List<string>();
        foreach (var path in System.IO.Directory.EnumerateFiles(Directory, "*", SearchOption.AllDirectories))
        {
            var relative = Path.GetRelativePath(Directory, path).Replace('\\', '/');
            var name = Path.GetFileName(relative);
            if (name.EndsWith(".tmp", StringComparison.Ordinal))
                continue; // A write that never finished.
            if (PublishedFiles.Contains(relative, StringComparer.Ordinal))
                published.Add(relative);
            else if (relative.StartsWith(AppendedDirectory + "/", StringComparison.Ordinal))
                appended.Add(relative);
            else if (!(relative.StartsWith("log/", StringComparison.Ordinal) && IsLogMachinery(name)))
                saved.Add(relative);
        }

        Published = [.. published.Order(StringComparer.Ordinal)];
        Saved = [.. saved.Order(StringComparer.Ordinal)];
        Appended = [.. appended.Order(StringComparer.Ordinal)];
        Originator = OriginatorRecord.Read(logDirectory);
    }

    /// <summary>The files a shard storage holds in another form, or not at all: segments, their manifest, the base, the snapshot, the lock.</summary>
    private static bool IsLogMachinery(string name) =>
        name is LogSegments.LegacyFileName or LogSegments.FileName or BaseFileName or SnapshotFile.FileName or FileCommitLog.LockFileName
        || (name.StartsWith(LogSegments.LegacyFileName + ".", StringComparison.Ordinal)
            && long.TryParse(name.AsSpan(LogSegments.LegacyFileName.Length + 1), NumberStyles.None, CultureInfo.InvariantCulture, out _));

    private static ulong ReadBase(string path)
    {
        if (!File.Exists(path))
            return 0;
        var bytes = File.ReadAllBytes(path);
        return bytes.Length == sizeof(ulong)
            ? System.Buffers.Binary.BinaryPrimitives.ReadUInt64LittleEndian(bytes)
            : throw new InvalidDataException($"'{path}' does not hold an LSN.");
    }

    /// <summary>Releases the directory's lock.</summary>
    public void Dispose()
    {
        _lock?.Dispose();
        _lock = null;
    }
}

/// <summary>
/// Whole frames of one log segment file, bytes <c>[From, To)</c>, written under <see cref="Term"/>;
/// the last is <see cref="LastLsn"/>. <b>Unstable before 1.0.</b>
/// </summary>
public sealed record ShardLogRun(long Term, string Path, long From, long To, ulong LastLsn);

/// <summary>A shard's snapshot file and the LSN it captures. <b>Unstable before 1.0.</b></summary>
public sealed record ShardSnapshotFile(string Path, ulong Lsn);
