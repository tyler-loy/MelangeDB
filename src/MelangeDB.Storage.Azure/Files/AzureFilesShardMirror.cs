using MelangeDB.Core;

namespace MelangeDB.Storage.Azure;

/// <summary>
/// A local copy of a shard another node owns, from Azure Files: what a warm replica follows, and what
/// its promotion keeps. It reads the share and changes nothing there.
/// <para>
/// The copy's log holds only whole records read from the share, in order, from the snapshot it
/// started at. Each <see cref="Refresh"/> reads the manifest and reads each segment it names from
/// where the copy left it to the end of what is written. Segments are read last first, then added
/// in order: the owner writes to a segment only once it has finished the one before, so one that
/// holds anything proves the earlier ones complete by the time they are read, and no gap is left.
/// It starts again from the current snapshot when truncation has passed it, when the log is
/// another epoch's, or when it has grown past <see cref="AzureFilesTuning.MirrorRestartBytes"/>.
/// </para>
/// </summary>
internal sealed class AzureFilesShardMirror : IShardMirror
{
    private const string EpochFile = "log/melange.epoch";

    private readonly ShardShare _share;
    private readonly string _manifestPath;

    // Bytes of whole records taken from each segment, its last LSN, and the segments that are
    // finished: a later one held something, so they can hold nothing more.
    private readonly Dictionary<string, long> _taken = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ulong> _lastLsns = new(StringComparer.Ordinal);
    private readonly HashSet<string> _finished = new(StringComparer.Ordinal);

    private ShardLogMaterializer? _materializer;
    private ulong _baseLsn;
    private byte[]? _epoch;
    private int _damaged;
    private bool _adopted;
    private bool _disposed;

    public AzureFilesShardMirror(AzureFilesShardStorage storage, ShardShare share, ulong shard, string manifestPath, string directory)
    {
        Storage = storage;
        _share = share;
        Shard = shard;
        _manifestPath = manifestPath;
        Directory = directory;
    }

    public AzureFilesShardStorage Storage { get; }

    public ulong Shard { get; }

    public string Directory { get; }

    public ulong HeadLsn => _materializer?.HeadLsn ?? 0;

    /// <summary>Test hook: times the copy has been started from the share's snapshot.</summary>
    internal int Starts { get; private set; }

    /// <summary>Test hook: refreshes that read something that did not parse and read it again.</summary>
    internal int DamagedReads { get; private set; }

    private string LogDirectory => Path.Combine(Directory, "log");

    public bool Refresh()
    {
        ObjectDisposedException.ThrowIf(_disposed || _adopted, this);
        try
        {
            return RefreshCore();
        }
        catch (Exception exception) when (StorageRequests.IsRefusal(exception))
        {
            throw new ShardStorageUnavailableException(_share.Refused($"Azure Files refused this node while it followed shard {Shard}", exception), exception);
        }
    }

    /// <summary>A refresh on the storage's own threads, in their refresh lane: never the thread pool's.</summary>
    public Task<bool> RefreshAsync() => _share.Workers.Run(Refresh, _share.Workers.Refresh);

    private bool RefreshCore()
    {
        Storage.Prepare();
        for (var attempt = 1; attempt <= 20; attempt++)
        {
            if (_share.TryReadManifest(_manifestPath, stable: false) is not { } read)
                return false;
            var manifest = read.Manifest;
            if (manifest.Deleted || !manifest.Files.TryGetValue(EpochFile, out var stored))
            {
                Restart();
                return false;
            }

            var epoch = Convert.FromBase64String(stored);
            if (_materializer is not null && (!CanCarryOn(manifest, epoch) || DueToRestart(manifest)))
                Restart();
            if (_materializer is null && !Start(manifest, epoch))
                continue;
            WriteFiles(manifest);
            if (!TryPull(manifest))
                continue;
            _materializer!.Publish();
            return true;
        }

        throw new ShardStorageUnavailableException($"Shard {Shard} could not be followed: it kept changing while it was read.");
    }

    /// <summary>What a promotion made of the copy; <see cref="Complete"/> false to read the manifest again.</summary>
    internal sealed record Promoted(bool Complete, List<ShardManifest.Segment> Segments, ulong HeadLsn);

    /// <summary>
    /// Turns the copy into the working copy of a new owner under <paramref name="term"/>, called once
    /// the takeover holds the lease of every segment of <paramref name="manifest"/> that a former
    /// owner may write: reads what is left, which is now final. Null when the copy cannot be carried
    /// on from, and the shard has to be read whole.
    /// </summary>
    internal Promoted? Promote(ShardManifest manifest, long term)
    {
        if (_disposed || _materializer is null || !manifest.Files.TryGetValue(EpochFile, out var stored))
            return null;
        if (!CanCarryOn(manifest, Convert.FromBase64String(stored)))
            return null;

        try
        {
            WriteFiles(manifest);
            _materializer.OpenUnder(term);
            _finished.Clear();
            if (!TryPull(manifest, strict: true)) // Nothing is written now: what does not read is damage.
                return new Promoted(Complete: false, [], 0);
            _materializer.Complete(manifest.Snapshot?.Lsn ?? 0);
        }
        catch (InvalidDataException)
        {
            return null; // Not the history the copy holds: read the shard whole.
        }

        var segments = manifest.Segments
            .Where(segment => _lastLsns.ContainsKey(segment.Name))
            .Select(segment => segment with { Sealed = true, LastLsn = _lastLsns[segment.Name] })
            .ToList();
        _adopted = true;
        return new Promoted(Complete: true, segments, _materializer.HeadLsn);
    }

    private bool CanCarryOn(ShardManifest manifest, byte[] epoch) =>
        epoch.AsSpan().SequenceEqual(_epoch) && manifest.BaseLsn <= _materializer!.HeadLsn;

    private bool DueToRestart(ShardManifest manifest) =>
        manifest.BaseLsn > _baseLsn && _materializer!.FrameBytes > Storage.Tuning.MirrorRestartBytes;

    private bool Start(ShardManifest manifest, byte[] epoch)
    {
        System.IO.Directory.CreateDirectory(LogDirectory);
        if (manifest.Snapshot is { } snapshot
            && !(_share.TryGetSize(snapshot.Name) is { } size && _share.TryDownload(snapshot.Name, 0, size, Path.Combine(LogDirectory, "melange.snapshot"))))
        {
            return false;
        }

        _epoch = epoch;
        _baseLsn = manifest.BaseLsn;
        _materializer = ShardLogMaterializer.Following(LogDirectory, manifest.BaseLsn);
        Starts++;
        return true;
    }

    private void WriteFiles(ShardManifest manifest)
    {
        foreach (var (file, content) in manifest.Files)
        {
            var bytes = Convert.FromBase64String(content);
            var path = Path.Combine(Directory, file);
            if (File.Exists(path) && File.ReadAllBytes(path).AsSpan().SequenceEqual(bytes))
                continue;
            WorkingCopies.WriteLocal(Directory, file, bytes);
        }
    }

    /// <summary>
    /// Adds what the manifest's segments hold beyond the copy. False when a segment it names is gone,
    /// or what was read does not follow what is here, which starts the copy again; or when a read met
    /// a write and is tried again.
    /// </summary>
    private bool TryPull(ShardManifest manifest, bool strict = false)
    {
        var segments = manifest.Segments;
        var temps = new string?[segments.Count];
        var ends = new long[segments.Count];
        var lastHolding = -1;
        try
        {
            for (var i = segments.Count - 1; i >= 0; i--)
            {
                var segment = segments[i];
                if (_finished.Contains(segment.Name))
                    continue;
                var taken = _taken.GetValueOrDefault(segment.Name);
                if ((segment.Size ?? _share.TryGetSize(segment.Name)) is not { } size)
                    return false;
                var temp = Path.Combine(LogDirectory, $"segment-{i}.download");
                if (_share.TryReadSegment(segment.Name, taken, size, temp, Storage.Tuning.MirrorWindowBytes) is not { } end)
                    return false;
                temps[i] = temp;
                ends[i] = end;
                if (end > 0 && lastHolding < 0)
                    lastHolding = i;
            }

            for (var i = 0; i < segments.Count; i++)
            {
                if (temps[i] is not { } temp)
                    continue;
                var segment = segments[i];
                var taken = _taken.GetValueOrDefault(segment.Name);
                if (ends[i] <= taken)
                    continue;
                var before = _materializer!.FrameBytes;
                try
                {
                    using var stream = new FileStream(temp, FileMode.Open, FileAccess.Read);
                    if (_materializer.AddSegment(segment.Term, stream, zeroTail: true) is { } last)
                        _lastLsns[segment.Name] = last;
                }
                catch (InvalidDataException) when (!strict)
                {
                    _taken[segment.Name] = taken + (_materializer.FrameBytes - before);
                    DamagedReads++;
                    if (++_damaged < 3)
                        return false; // A range read while it was written, perhaps: read again.
                    Restart();
                    return false;
                }

                _taken[segment.Name] = taken + (_materializer.FrameBytes - before);
            }
        }
        finally
        {
            foreach (var temp in temps)
            {
                if (temp is not null)
                    File.Delete(temp);
            }
        }

        _damaged = 0;
        for (var i = 0; i < lastHolding; i++)
            _finished.Add(segments[i].Name);
        return true;
    }

    private void Restart()
    {
        _materializer?.Dispose();
        _materializer = null;
        _taken.Clear();
        _lastLsns.Clear();
        _finished.Clear();
        _epoch = null;
        _baseLsn = 0;
        _damaged = 0;
        WorkingCopies.TryRemove(Directory);
    }

    public void Dispose()
    {
        if (_disposed)
            return;
        _disposed = true;
        _materializer?.Dispose();
        if (!_adopted)
            WorkingCopies.TryRemove(Directory);
    }
}
