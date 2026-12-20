using System.Buffers.Binary;
using MelangeDB.Core;

namespace MelangeDB.Storage.Azure;

/// <summary>
/// A local copy of a shard another node owns: what a warm replica follows, and what its promotion
/// keeps. It reads the account and changes nothing there.
/// <para>
/// The copy's log holds only whole records read from the account, in order, from the snapshot it
/// started at. Each <see cref="Refresh"/> reads the manifest and fetches what the segments it names
/// hold beyond the copy. It starts again from the current snapshot when truncation has passed it,
/// when the log is another epoch's, or when it has grown past
/// <see cref="AzureBlobTuning.MirrorRestartBytes"/> and there is something to leave behind.
/// </para>
/// </summary>
internal sealed class AzureBlobShardMirror : IShardMirror
{
    private const string EpochFile = "log/melange.epoch";

    private readonly ShardBlobs _blobs;
    private readonly string _manifestName;

    // Bytes of whole records taken from each segment, its last LSN, and the segments that are
    // finished: a later one held something, so they can hold nothing more.
    private readonly Dictionary<string, long> _taken = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ulong> _lastLsns = new(StringComparer.Ordinal);
    private readonly HashSet<string> _finished = new(StringComparer.Ordinal);

    private ShardLogMaterializer? _materializer;
    private ulong _baseLsn;
    private byte[]? _epoch;
    private bool _adopted;
    private bool _disposed;

    public AzureBlobShardMirror(AzureBlobShardStorage storage, ShardBlobs blobs, ulong shard, string manifestName, string directory)
    {
        Storage = storage;
        _blobs = blobs;
        Shard = shard;
        _manifestName = manifestName;
        Directory = directory;
    }

    public AzureBlobShardStorage Storage { get; }

    public ulong Shard { get; }

    public string Directory { get; }

    public ulong HeadLsn => _materializer?.HeadLsn ?? 0;

    /// <summary>Test hook: times the copy has been started from the account's snapshot.</summary>
    internal int Starts { get; private set; }

    private string LogDirectory => Path.Combine(Directory, "log");

    /// <summary>A refresh on the storage's own threads, in their refresh lane: never the thread pool's.</summary>
    public Task<bool> RefreshAsync() => _blobs.Workers.Run(Refresh, _blobs.Workers.Refresh);

    public bool Refresh()
    {
        ObjectDisposedException.ThrowIf(_disposed || _adopted, this);
        Storage.Prepare();
        for (var attempt = 1; attempt <= 20; attempt++)
        {
            if (_blobs.TryRead(_manifestName) is not { } read)
                return false;
            var manifest = ShardManifest.Parse(read.Content, _manifestName);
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
    /// Turns the copy into the working copy of a new owner under <paramref name="term"/>, called with
    /// every segment of <paramref name="manifest"/> sealed: fetches what is left, which is now final.
    /// Null when the copy cannot be carried on from, and the shard has to be fetched whole.
    /// </summary>
    internal Promoted? Promote(ShardManifest manifest, long term)
    {
        if (_disposed || _materializer is null || !manifest.Files.TryGetValue(EpochFile, out var stored))
            return null;
        if (!CanCarryOn(manifest, Convert.FromBase64String(stored)))
            return null;

        try
        {
            // No newer snapshot is fetched, however far truncation has gone in the account: the
            // copy's snapshot and log are whole from where the copy started, and that is what the
            // new owner recovers from.
            WriteFiles(manifest);
            _materializer.OpenUnder(term);
            _finished.Clear();
            if (!TryPull(manifest))
                return new Promoted(Complete: false, [], 0);
            _materializer.Complete(manifest.Snapshot?.Lsn ?? 0);
        }
        catch (InvalidDataException)
        {
            return null; // Not the history the copy holds: fetch the shard whole.
        }

        // An empty sealed segment will never hold anything: forget it.
        var segments = manifest.Segments
            .Where(segment => _lastLsns.ContainsKey(segment.Name))
            .Select(segment => segment with { Sealed = true, LastLsn = _lastLsns[segment.Name] })
            .ToList();
        _adopted = true;
        return new Promoted(Complete: true, segments, _materializer.HeadLsn);
    }

    /// <summary>Whether the copy's records are still on the way to what the manifest describes.</summary>
    private bool CanCarryOn(ShardManifest manifest, byte[] epoch) =>
        epoch.AsSpan().SequenceEqual(_epoch) && manifest.BaseLsn <= _materializer!.HeadLsn;

    private bool DueToRestart(ShardManifest manifest) =>
        manifest.BaseLsn > _baseLsn && _materializer!.FrameBytes > Storage.Tuning.MirrorRestartBytes;

    private bool Start(ShardManifest manifest, byte[] epoch)
    {
        System.IO.Directory.CreateDirectory(LogDirectory);
        if (manifest.Snapshot is { } snapshot && !_blobs.TryDownload(snapshot.Name, Path.Combine(LogDirectory, "melange.snapshot")))
            return false;

        _epoch = epoch;
        _baseLsn = manifest.BaseLsn;
        _materializer = ShardLogMaterializer.Following(LogDirectory, manifest.BaseLsn);
        Starts++;
        return true;
    }

    /// <summary>The rarely written files. Only what changed is rewritten: a follower watches the shape file's write time.</summary>
    private void WriteFiles(ShardManifest manifest)
    {
        foreach (var (file, content) in manifest.Files)
        {
            var bytes = Convert.FromBase64String(content);
            var path = Path.Combine(Directory, file);
            if (File.Exists(path) && File.ReadAllBytes(path).AsSpan().SequenceEqual(bytes))
                continue;
            AzureBlobShardStorage.WriteLocal(Directory, file, bytes);
        }
    }

    /// <summary>
    /// Adds what the manifest's segments hold beyond the copy. False when a segment it names is
    /// gone, or what was read does not follow what is here, which starts the copy again.
    /// </summary>
    private bool TryPull(ShardManifest manifest)
    {
        // The last first: the owner appends to a segment only once it has finished with the one
        // before it, so a segment that holds anything proves the earlier ones complete as measured.
        var lengths = new long[manifest.Segments.Count];
        var lastHolding = -1;
        for (var i = manifest.Segments.Count - 1; i >= 0; i--)
        {
            if (_finished.Contains(manifest.Segments[i].Name))
                continue;
            if (_blobs.TryLength(manifest.Segments[i].Name) is not { } length)
                return false;
            lengths[i] = length;
            if (length > 0 && lastHolding < 0)
                lastHolding = i;
        }

        var temp = Path.Combine(LogDirectory, "segment.download");
        for (var i = 0; i < manifest.Segments.Count; i++)
        {
            var segment = manifest.Segments[i];
            var taken = _taken.GetValueOrDefault(segment.Name);
            if (lengths[i] <= taken)
                continue;
            if (!_blobs.TryDownloadRange(segment.Name, taken, lengths[i], temp))
                return false;
            var before = _materializer!.FrameBytes;
            try
            {
                using var stream = new FileStream(temp, FileMode.Open, FileAccess.Read);
                if (_materializer.AddSegment(segment.Term, stream) is { } last)
                    _lastLsns[segment.Name] = last;
            }
            catch (InvalidDataException)
            {
                Restart();
                return false;
            }

            _taken[segment.Name] = taken + (_materializer.FrameBytes - before);
            File.Delete(temp);
        }

        for (var i = 0; i < lastHolding; i++)
            _finished.Add(manifest.Segments[i].Name);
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
        AzureBlobShardStorage.TryRemove(Directory);
    }

    public void Dispose()
    {
        if (_disposed)
            return;
        _disposed = true;
        _materializer?.Dispose();

        // A store that kept the copy owns the directory now.
        if (!_adopted)
            AzureBlobShardStorage.TryRemove(Directory);
    }
}
