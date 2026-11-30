using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using Azure;
using MelangeDB.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Win32.SafeHandles;

namespace MelangeDB.Storage.Azure;

/// <summary>Sizes and schedules the tests shrink; none is configuration.</summary>
internal sealed class AzureFilesTuning
{
    /// <summary>
    /// The log a replica's copy takes before it starts again from the current snapshot, so that
    /// what truncation has removed from the share is removed from its disk too.
    /// </summary>
    public long MirrorRestartBytes { get; set; } = 512 * 1024 * 1024;

    /// <summary>Batches a segment takes before the next one is used. The service has no such limit; tests roll with it.</summary>
    public int MaxAppendsPerSegment { get; set; } = int.MaxValue;

    /// <summary>
    /// A segment's size, set when it is created: a file's size does not grow by writing. A batch
    /// larger than this gets a segment of its own size. The share's used capacity counts the whole
    /// size of every segment, written or not. Set from <c>Cluster:AzureFiles:SegmentBytes</c>.
    /// </summary>
    public long MaxSegmentBytes { get; set; } = 16 * 1024 * 1024;

    /// <summary>The most one write range carries: the service's limit.</summary>
    public int MaxWriteBytes { get; set; } = ShardShare.RangeBytes;

    /// <summary>The shortest time between two uploads of one often-written file.</summary>
    public TimeSpan FileUploadInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>The first read of a segment at a takeover or a backup; each further read doubles.</summary>
    public long ReadWindowBytes { get; set; } = 1024 * 1024;

    /// <summary>The first read of a segment at a replica's refresh, which usually finds little.</summary>
    public long MirrorWindowBytes { get; set; } = 256 * 1024;
}

/// <summary>A segment or appended file this owner writes: where its next write goes, inside its size.</summary>
internal sealed class WritableFile(string name, long sequence, long size)
{
    public string Name { get; } = name;

    public long Sequence { get; } = sequence;

    public long Size { get; } = size;

    public long Length { get; set; }

    public int Appends { get; set; }
}

/// <summary>
/// One shard on Azure Files, open for one incarnation of its owner (road-to-0.6 phase 40).
/// <list type="bullet">
/// <item><b>The log</b> is written into segment files of a fixed size, at increasing offsets, under
/// this incarnation's lease on each, so a takeover that takes the lease refuses every later write.
/// A batch is written as whole records; a record larger than one write range is written last piece
/// first, so that until all of it is there its frame header reads as zero, the end of the data.</item>
/// <item><b>The manifest</b> is a leased file of two slots, replaced by writing the older slot under
/// the lease (<see cref="ManifestSlots"/>). A refused write finds out whether another owner has the
/// shard (fenced) or only broke the lease without taking the shard (handed back).</item>
/// <item><b>Often-written files</b> go to a directory only this incarnation writes, each version a
/// new file, at most every few seconds, never ahead of the log they refer to.</item>
/// </list>
/// </summary>
internal sealed partial class AzureFilesShardStore : IShardStore, IShardLogShipper
{
    private readonly ShardShare _share;
    private readonly string _root;
    private readonly string _manifestPath;
    private readonly ulong _shard;
    private readonly long _term;
    private readonly string _owner;
    private readonly string _leaseId;
    private readonly CommitLogOptions _logOptions;
    private readonly TimeSpan _minAppendInterval;
    private readonly AzureFilesTuning _tuning;
    private readonly ILogger _logger;

    // The manifest this owner last wrote, its version and slot. Every change goes through UpdateManifest.
    private readonly Lock _manifestLock = new();
    private ShardManifest _manifest;
    private long _sequence;
    private int _slot;

    // The live segment, written by the log's one shipping thread, and the next one, prepared on one
    // of the storage's threads so that a roll does not stall commits.
    private volatile WritableFile _current;
    private volatile WritableFile? _next;
    private readonly Lock _prepareLock = new();
    private Task? _preparing;
    private volatile bool _rollRequested;
    private long _lastAppendStarted;

    private readonly ConcurrentDictionary<string, ulong> _lastLsns = new(StringComparer.Ordinal);
    private ulong _shippedLsn;
    private volatile bool _fenced;
    private volatile bool _handedBack;
    private volatile bool _disposed;

    // Set once a write was given up on: closing then waits for the storage no further.
    private volatile bool _unreachable;

    // Often-written files: the newest version not yet uploaded, and the one waiting for the log.
    private readonly Lock _pendingLock = new();
    private readonly Dictionary<string, PendingFile> _latest = new(StringComparer.Ordinal);
    private readonly Dictionary<string, PendingFile> _waiting = new(StringComparer.Ordinal);
    private readonly Dictionary<string, MemoryStream> _appends = new(StringComparer.Ordinal);

    // Serializes uploads of files and appended files; guards the maps below.
    private readonly Lock _uploadLock = new();
    private readonly Dictionary<string, string> _storedVersions;
    private readonly Dictionary<string, long> _versions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte[]> _stored;
    private readonly Dictionary<string, long> _uploadedAt = new(StringComparer.Ordinal);
    private readonly Dictionary<string, WritableFile> _appendFiles = new(StringComparer.Ordinal);
    private int _appendFileCount;
    private readonly StorageWorkers.Periodic _uploads;
    private int _uploadActive;

    /// <summary>The longest a close waits for an upload or a preparation in flight.</summary>
    internal static readonly TimeSpan CloseBound = TimeSpan.FromSeconds(30);

    public AzureFilesShardStore(Opened opened)
    {
        _share = opened.Share;
        _root = opened.Root;
        _manifestPath = opened.Root + AzureFilesShardStorage.ManifestName;
        _shard = opened.Shard;
        _term = opened.Term;
        _owner = opened.Owner;
        _leaseId = AzureFilesShardStorage.LeaseIdOf(opened.Owner);
        _logOptions = opened.LogOptions;
        _minAppendInterval = opened.MinAppendInterval;
        _tuning = opened.Tuning;
        _logger = opened.Logger;
        _manifest = opened.Manifest;
        _sequence = opened.Sequence;
        _slot = opened.Slot;
        _current = opened.Segment;
        _shippedLsn = opened.HeadLsn;
        _storedVersions = opened.StoredVersions;
        foreach (var file in _storedVersions.Keys)
            _versions[file] = 1;
        _stored = new(opened.StoredFiles, StringComparer.Ordinal);
        Directory = opened.Directory;
        // Ticks well inside the interval, which the per-file check holds each file to, on the
        // storage's threads: never the thread pool's.
        _uploads = _share.Workers.Every(_tuning.FileUploadInterval / 5, UploadTick);
    }

    /// <summary>What a takeover leaves the store to start from.</summary>
    internal sealed record Opened(
        ShardShare Share,
        string Root,
        ulong Shard,
        long Term,
        string Owner,
        string Directory,
        CommitLogOptions LogOptions,
        TimeSpan MinAppendInterval,
        AzureFilesTuning Tuning,
        ILogger Logger,
        ShardManifest Manifest,
        long Sequence,
        int Slot,
        WritableFile Segment,
        ulong HeadLsn,
        Dictionary<string, string> StoredVersions,
        Dictionary<string, byte[]> StoredFiles);

    public string Directory { get; }

    public IShardLogShipper? LogShipper => this;

    /// <summary>
    /// Test hook: runs before each step of this owner's own writes, named, so a test can take the
    /// shard over at that point and let the owner carry on.
    /// </summary>
    internal Action<string>? BeforeStep { get; set; }

    /// <summary>Test hook: the manifest as this owner last wrote it.</summary>
    internal ShardManifest Manifest
    {
        get
        {
            lock (_manifestLock)
            {
                return _manifest;
            }
        }
    }

    /// <summary>The lease this incarnation writes under.</summary>
    internal string LeaseId => _leaseId;

    /// <summary>Waits for a segment preparation in flight, whatever it came to, up to <paramref name="bound"/>; true when none is left running.</summary>
    internal bool AwaitPreparation(TimeSpan? bound = null)
    {
        Task? preparing;
        lock (_prepareLock)
        {
            preparing = _preparing;
        }

        return preparing is null || ((IAsyncResult)preparing).AsyncWaitHandle.WaitOne(bound ?? Timeout.InfiniteTimeSpan);
    }

    internal bool Fenced => _fenced;

    /// <summary>Whether this owner found its manifest lease broken with no new owner named, and gave the shard up.</summary>
    internal bool HandedBack => _handedBack;

    /// <summary>Whether the next segment is created and named. For tests.</summary>
    internal bool NextSegmentReady => _next is not null;

    private ulong ShippedLsn => Volatile.Read(ref _shippedLsn);

    public void Pace()
    {
        if (_logOptions.FsyncPolicy != FsyncPolicy.OnCommit || _lastAppendStarted == 0)
            return;
        var wait = _minAppendInterval - Stopwatch.GetElapsedTime(_lastAppendStarted);
        if (wait > TimeSpan.Zero)
            Thread.Sleep(wait);
    }

    public void Ship(SafeFileHandle file, long from, long to, ulong lastLsn)
    {
        ThrowIfFenced();
        var length = to - from;
        SwitchSegmentIfDue(length);
        var segment = _current;
        var buffer = ArrayPool<byte>.Shared.Rent((int)Math.Min(length, _tuning.MaxWriteBytes));
        try
        {
            foreach (var (offset, count) in Pieces(file, from, to))
            {
                ReadExactly(file, buffer.AsSpan(0, count), offset);
                BeforeStep?.Invoke("append");
                _lastAppendStarted = Stopwatch.GetTimestamp();
                Write(segment, segment.Length + (offset - from), buffer, count, "append to the commit log");
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        segment.Length += length;
        segment.Appends++;
        _lastLsns[segment.Name] = lastLsn;
        Volatile.Write(ref _shippedLsn, lastLsn);
        PrepareSegmentIfDue();
    }

    /// <summary>
    /// The writes a batch of whole records is made of, in the order they are made: runs of whole
    /// records of at most one write range each, and a record larger than that in pieces, its last
    /// first, so that its frame header is written last. At every moment the segment holds whole
    /// records and then a frame header of zeros.
    /// </summary>
    private IEnumerable<(long Offset, int Count)> Pieces(SafeFileHandle file, long from, long to)
    {
        var limit = _tuning.MaxWriteBytes;
        var header = new byte[8];
        var runStart = from;
        var position = from;
        while (position < to)
        {
            ReadExactly(file, header, position);
            var next = position + 8 + BinaryPrimitives.ReadUInt32LittleEndian(header);
            if (next > to)
                throw new InvalidDataException($"A batch of the commit log ends inside a record at {position}.");
            if (next - runStart <= limit)
            {
                position = next;
                continue;
            }

            if (position > runStart)
                yield return (runStart, (int)(position - runStart));
            if (next - position <= limit)
            {
                runStart = position;
                position = next;
                continue;
            }

            // One record larger than a write: its pieces from the last to the first.
            var pieces = (int)((next - position + limit - 1) / limit);
            for (var piece = pieces - 1; piece >= 0; piece--)
            {
                var offset = position + ((long)piece * limit);
                yield return (offset, (int)Math.Min(limit, next - offset));
            }

            runStart = position = next;
        }

        if (position > runStart)
            yield return (runStart, (int)(position - runStart));
    }

    private static void ReadExactly(SafeFileHandle file, Span<byte> buffer, long offset)
    {
        while (!buffer.IsEmpty)
        {
            var read = RandomAccess.Read(file, buffer, offset);
            if (read <= 0)
                throw new EndOfStreamException("The commit log ended before the records being shipped.");
            buffer = buffer[read..];
            offset += read;
        }
    }

    /// <summary>
    /// One write range under this incarnation's lease, retried until the deadline: the same bytes at
    /// the same offset again are harmless, so a retry whose first try arrived changes nothing. A
    /// refusal for the lease is a takeover.
    /// </summary>
    private void Write(WritableFile target, long position, byte[] buffer, int count, string operation)
    {
        var started = Stopwatch.GetTimestamp();
        var data = new ReadOnlyMemory<byte>(buffer, 0, count);
        try
        {
            _share.Run(operation, ct => _share.Files.Write(target.Name, position, data, _leaseId, ct));
        }
        catch (RequestFailedException failed) when (ShardShare.IsLeaseLost(failed) || failed.Status == 404)
        {
            throw Fence($"'{target.Name}' {(failed.Status == 404 ? "is gone" : "is leased by another owner")}: another owner has taken the shard");
        }
        catch (ShardStorageUnavailableException)
        {
            _unreachable = true;
            throw;
        }
        catch (Exception exception) when (StorageRequests.IsRefusal(exception))
        {
            throw Refusal($"Azure Files refused a write to '{target.Name}'", exception);
        }

        AzureStorageMetrics.Appended(_shard, count, Stopwatch.GetElapsedTime(started));
    }

    /// <summary>
    /// Moves to the prepared segment when the live one cannot take the batch, or after a snapshot so
    /// that the next truncation has a whole one to remove. Between batches only, so no record spans two.
    /// </summary>
    private void SwitchSegmentIfDue(long bytes)
    {
        var current = _current;
        var full = current.Length + bytes > current.Size
            || (current.Appends > 0 && current.Appends >= _tuning.MaxAppendsPerSegment);
        if (!full && !_rollRequested)
            return;
        var next = _next;
        if (next is null && !full)
        {
            // A roll after a snapshot waits for its segment rather than stall a commit.
            PrepareSegmentIfDue();
            return;
        }

        if (next is null)
        {
            StartPreparation().GetAwaiter().GetResult();
            next = _next ?? throw Fence("the next log segment could not be prepared");
        }

        if (next.Size < bytes)
        {
            // A batch larger than a segment gets one of its own size. The one prepared stays named
            // and empty, which every reader passes over.
            next = PrepareSegment(Math.Max(next.Sequence, current.Sequence) + 1, bytes);
        }

        BeforeStep?.Invoke("switch");
        _current = next;
        _next = null;
        _rollRequested = false;
        LogRolled(_logger, _shard, next.Name, current.Appends, current.Length);
    }

    private void PrepareSegmentIfDue()
    {
        var current = _current;
        var due = (_rollRequested && current.Appends > 0)
            || (_tuning.MaxAppendsPerSegment < int.MaxValue && current.Appends >= _tuning.MaxAppendsPerSegment / 4 * 3)
            || current.Length >= current.Size / 4 * 3;
        if (!due || _fenced || _handedBack || _disposed || _next is not null)
            return;

        _ = StartPreparation().ContinueWith(
            task => LogRollFailed(_logger, _shard, task.Exception!.GetBaseException().Message),
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>
    /// The preparation in flight, or a new one, on the storage's threads in the lane a commit may
    /// wait for. One at a time, so segments are named in the order they are used.
    /// </summary>
    private Task StartPreparation()
    {
        lock (_prepareLock)
        {
            return _preparing is { IsCompleted: false } ? _preparing : _preparing = _share.Workers.Run(Prepare, _share.Workers.Urgent);
        }
    }

    private void Prepare()
    {
        if (_next is not null)
            return;
        _next = PrepareSegment(_current.Sequence + 1, _tuning.MaxSegmentBytes);
    }

    /// <summary>
    /// Creates a segment of at least <paramref name="minimum"/> bytes, takes its lease, and commits a
    /// manifest naming it: nothing is written to it before that.
    /// </summary>
    private WritableFile PrepareSegment(long sequence, long minimum)
    {
        var size = Math.Max(_tuning.MaxSegmentBytes, minimum);
        var segment = new WritableFile(SegmentName(_root, _term, sequence, _owner), sequence, size);
        Create(segment.Name, size);
        BeforeStep?.Invoke("roll");
        UpdateManifest(manifest => manifest.Segments.Any(s => s.Name == segment.Name)
            ? manifest
            : manifest with
            {
                Segments = [.. WithLastLsns(manifest.Segments), new(segment.Name, _term, Sealed: false, LastLsn: null) { Size = size }],
            });
        return segment;
    }

    /// <summary>A file of this incarnation's own, created only if absent and leased before anything is written to it.</summary>
    private void Create(string name, long size)
    {
        try
        {
            if (!_share.CreateExclusive(name, size))
                throw new IOException($"'{name}' exists, and only this incarnation names files so.");
            if (_share.TakeLease(name, _leaseId) != LeaseTaken.Taken)
                throw new IOException($"'{name}' could not be leased.");
        }
        catch (ShardStorageUnavailableException)
        {
            _unreachable = true;
            throw;
        }
        catch (Exception exception) when (StorageRequests.IsRefusal(exception))
        {
            // A full share refuses here first: a segment's writes go into space it already has.
            throw Refusal($"Azure Files refused to create '{name}'", exception);
        }
    }

    /// <summary>
    /// The storage turning this owner down for a reason retrying will not change: a credential, a
    /// permission, a full share. As far as the cluster is concerned the same as not reaching it, so
    /// the node hands the shard back; the message says what the service said.
    /// </summary>
    private ShardStorageUnavailableException Refusal(string what, Exception refusal)
    {
        _unreachable = true;
        return new ShardStorageUnavailableException(_share.Refused(what, refusal), refusal);
    }

    /// <summary>A segment's file name: unique to one incarnation, so no other ever writes to it.</summary>
    internal static string SegmentName(string root, long term, long sequence, string owner) =>
        $"{root}log/{term:D20}-{sequence:D10}-{owner}";

    private IEnumerable<ShardManifest.Segment> WithLastLsns(IEnumerable<ShardManifest.Segment> segments) =>
        segments.Select(s => _lastLsns.TryGetValue(s.Name, out var last) ? s with { LastLsn = last } : s);

    public void Truncate(ulong baseLsn)
    {
        ThrowIfFenced();
        var removed = new HashSet<string>(StringComparer.Ordinal);
        BeforeStep?.Invoke("truncate");
        UpdateManifest(manifest =>
        {
            var limit = Math.Min(baseLsn, manifest.Snapshot?.Lsn ?? 0);
            if (limit <= manifest.BaseLsn)
                return manifest;
            var segments = WithLastLsns(manifest.Segments).ToList();
            var live = _current.Name;
            var drop = 0;
            while (drop < segments.Count - 1 && segments[drop].Name != live && (segments[drop].LastLsn is not { } last || last <= limit))
                drop++;
            removed.UnionWith(segments.Take(drop).Select(static s => s.Name));
            return manifest with { BaseLsn = limit, Segments = [.. segments.Skip(drop)] };
        });

        // Out of the manifest first: an owner that cannot change it never deletes.
        removed.ExceptWith(Manifest.Segments.Select(static s => s.Name));
        BeforeStep?.Invoke("delete-truncated");
        foreach (var name in removed)
        {
            _lastLsns.TryRemove(name, out _);
            _share.DeleteLeased(name, _leaseId);
        }
    }

    public void PublishSnapshot(ulong lsn)
    {
        ThrowIfFenced();
        var name = $"{_root}snapshot/{_term:D20}-{lsn:D20}-{_owner}";
        var local = Path.Combine(Directory, "log", "melange.snapshot");
        BeforeStep?.Invoke("snapshot-upload");
        UploadSnapshot(name, local);
        BeforeStep?.Invoke("snapshot-commit");
        string? previous = null;
        UpdateManifest(manifest =>
        {
            if (manifest.Snapshot is { } stored && (stored.Lsn > lsn || stored.Name == name))
                return manifest;
            previous = manifest.Snapshot?.Name;
            return manifest with { Snapshot = new(name, lsn) };
        });
        if (previous is not null && previous != Manifest.Snapshot?.Name)
        {
            BeforeStep?.Invoke("delete-snapshot");
            _share.DeleteLeased(previous, _leaseId);
        }

        _rollRequested = true;
        PrepareSegmentIfDue();
    }

    /// <summary>
    /// A snapshot file of this incarnation's own: created at its size, leased, and written range by
    /// range, side by side, on the calling thread and the storage's own. Found already there, it is an
    /// earlier attempt of this same publish, which is written again whole.
    /// </summary>
    private void UploadSnapshot(string name, string local)
    {
        using var file = File.OpenHandle(local, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        var size = RandomAccess.GetLength(file);
        try
        {
            _share.CreateExclusive(name, size);
            if (_share.TakeLease(name, _leaseId) != LeaseTaken.Taken)
                throw new IOException($"'{name}' could not be leased.");
            var ranges = (int)((size + _tuning.MaxWriteBytes - 1) / _tuning.MaxWriteBytes);
            _share.Workers.ForEach(ranges, ShardShare.Concurrency, index =>
            {
                var offset = (long)index * _tuning.MaxWriteBytes;
                var count = (int)Math.Min(_tuning.MaxWriteBytes, size - offset);
                var buffer = ArrayPool<byte>.Shared.Rent(count);
                try
                {
                    ReadExactly(file, buffer.AsSpan(0, count), offset);
                    var data = new ReadOnlyMemory<byte>(buffer, 0, count);
                    _share.Run($"upload '{name}'", ct => _share.Files.Write(name, offset, data, _leaseId, ct));
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(buffer);
                }
            });
        }
        catch (AggregateException failed)
        {
            var first = failed.InnerExceptions.FirstOrDefault(static e => e is ShardStorageUnavailableException) ?? failed.InnerExceptions[0];
            throw StorageRequests.IsRefusal(first) ? Unpublished(name, first) : first;
        }
        catch (Exception exception) when (StorageRequests.IsRefusal(exception))
        {
            throw Unpublished(name, exception);
        }
    }

    /// <summary>A snapshot the storage refused, saying why. The log is not poisoned: the snapshot is tried again later.</summary>
    private ShardStorageUnavailableException Unpublished(string name, Exception refusal) =>
        new(_share.Refused($"Azure Files refused the snapshot '{name}'", refusal), refusal);

    public void PublishFile(string relativePath)
    {
        ThrowIfFenced();
        var content = Convert.ToBase64String(ReadLocal(relativePath));
        UpdateManifest(manifest =>
            manifest.Files.TryGetValue(relativePath, out var stored) && stored == content
                ? manifest
                : manifest with { Files = new(manifest.Files, StringComparer.Ordinal) { [relativePath] = content } });
    }

    public void SaveFile(string relativePath, ulong requiredLsn)
    {
        if (_fenced || _handedBack || _disposed)
            return;
        byte[] content;
        try
        {
            content = ReadLocal(relativePath);
        }
        catch (IOException exception)
        {
            LogUploadFailed(_logger, _shard, relativePath, exception.Message);
            return;
        }

        lock (_pendingLock)
        {
            _latest[relativePath] = new PendingFile(content, requiredLsn);
        }
    }

    public byte[]? ReadStoredFile(string relativePath) =>
        Volatile.Read(ref _manifest).Files.TryGetValue(relativePath, out var published)
            ? Convert.FromBase64String(published)
            : _stored.GetValueOrDefault(relativePath);

    public void AppendToFile(string relativePath, ReadOnlyMemory<byte> appended)
    {
        if (_fenced || _handedBack || _disposed)
            return;
        lock (_pendingLock)
        {
            if (!_appends.TryGetValue(relativePath, out var buffer))
                _appends[relativePath] = buffer = new MemoryStream();
            buffer.Write(appended.Span);
        }
    }

    public void Flush() => Upload(force: true);

    private byte[] ReadLocal(string relativePath)
    {
        using var stream = new FileStream(
            Path.Combine(Directory, relativePath), FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        var bytes = new byte[stream.Length];
        stream.ReadExactly(bytes);
        return bytes;
    }

    private void UploadTick()
    {
        if (Interlocked.Exchange(ref _uploadActive, 1) == 1)
            return;
        try
        {
            if (!_disposed)
                Upload(force: false);
        }
        catch (Exception exception) when (exception is RequestFailedException or IOException or InvalidOperationException)
        {
            LogUploadFailed(_logger, _shard, "the shard's files", exception.Message);
        }
        finally
        {
            Volatile.Write(ref _uploadActive, 0);
        }
    }

    /// <summary>
    /// Uploads what is due: the appended files first, so that no stored checkpoint passes an event
    /// whose dead letter is not stored, then each often-written file whose version the stored log
    /// reaches. A failure is logged and tried again on a later pass.
    /// </summary>
    private void Upload(bool force)
    {
        lock (_uploadLock)
        {
            if (_fenced || _handedBack || !UploadAppends())
                return;
            string[] files;
            lock (_pendingLock)
            {
                files = [.. _latest.Keys.Union(_waiting.Keys)];
            }

            foreach (var file in files)
            {
                if (!force && _uploadedAt.TryGetValue(file, out var at) && Stopwatch.GetElapsedTime(at) < _tuning.FileUploadInterval)
                    continue;
                if (Due(file, force) is not { } version)
                    continue;

                try
                {
                    BeforeStep?.Invoke("upload-file");
                    UploadFile(file, version.Content);
                }
                catch (Exception exception) when (exception is RequestFailedException or IOException)
                {
                    LogUploadFailed(_logger, _shard, file, exception.Message);
                    lock (_pendingLock)
                    {
                        _waiting[file] = version;
                    }

                    if (exception is ShardStorageUnavailableException)
                        return;
                }
            }
        }
    }

    private PendingFile? Due(string file, bool force)
    {
        lock (_pendingLock)
        {
            var shipped = ShippedLsn;
            if (force && _latest.TryGetValue(file, out var newest) && newest.RequiredLsn <= shipped)
            {
                _latest.Remove(file);
                _waiting.Remove(file);
                return newest;
            }

            if (!_waiting.ContainsKey(file) && _latest.Remove(file, out var latest))
                _waiting[file] = latest;
            if (!_waiting.TryGetValue(file, out var version) || version.RequiredLsn > shipped)
                return null;
            _waiting.Remove(file);
            return version;
        }
    }

    /// <summary>
    /// A new version of a saved file, in this incarnation's directory: a file of its own, complete
    /// before it has its name, so a reader finds either the version before or this one whole. The
    /// version before is then removed.
    /// </summary>
    private void UploadFile(string file, byte[] content)
    {
        var version = _versions.GetValueOrDefault(file) + 1;
        var name = AzureFilesShardStorage.StateFileName(_manifest.State, file, version);
        try
        {
            if (!_share.CreateExclusive(name, content.Length, content))
                throw new IOException($"'{name}' exists, and only this incarnation names files so.");
        }
        catch (ShardStorageUnavailableException)
        {
            _unreachable = true;
            throw;
        }
        catch (Exception exception) when (StorageRequests.IsRefusal(exception))
        {
            // Logged and tried again on a later pass; the message says why.
            throw new ShardStorageUnavailableException(_share.Refused($"Azure Files refused '{name}'", exception), exception);
        }

        _versions[file] = version;
        if (_storedVersions.TryGetValue(file, out var previous))
            _share.DeleteUnleased(previous);
        _storedVersions[file] = name;
        _stored[file] = content;
        _uploadedAt[file] = Stopwatch.GetTimestamp();
    }

    private bool UploadAppends()
    {
        (string File, byte[] Content)[] pending;
        lock (_pendingLock)
        {
            pending = [.. _appends.Where(static a => a.Value.Length > 0).Select(static a => (a.Key, a.Value.ToArray()))];
        }

        foreach (var (file, content) in pending)
        {
            try
            {
                AppendFile(file, content);
            }
            catch (Exception exception) when (exception is RequestFailedException or IOException or InvalidOperationException)
            {
                LogUploadFailed(_logger, _shard, file, exception.Message);
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Appends to a file that only grows, such as the dead letters: a file of this incarnation's own,
    /// named in the manifest before anything is written to it, grown under its lease and then
    /// written. A write that fails leaves zeros at its end, which a reader drops, and the next
    /// append goes to a new file: at worst with these lines twice.
    /// </summary>
    private void AppendFile(string file, byte[] content)
    {
        BeforeStep?.Invoke("append-file");
        if (!_appendFiles.TryGetValue(file, out var target) || target.Appends >= _tuning.MaxAppendsPerSegment)
        {
            var name = $"{_root}deadletter/{_term:D20}-{_owner}-{++_appendFileCount:D6}";
            Create(name, 0);
            UpdateManifest(manifest => manifest.Appended.Any(a => a.Name == name)
                ? manifest
                : manifest with { Appended = [.. manifest.Appended, new(name, file)] });
            _appendFiles[file] = target = new WritableFile(name, _appendFileCount, long.MaxValue);
        }

        var offset = 0;
        while (offset < content.Length)
        {
            var count = Math.Min(content.Length - offset, _tuning.MaxWriteBytes);
            var piece = content[offset..(offset + count)];
            try
            {
                var size = target.Length + count;
                try
                {
                    _share.Run($"grow '{target.Name}'", ct => _share.Files.Resize(target.Name, size, _leaseId, ct));
                }
                catch (RequestFailedException failed) when (ShardShare.IsLeaseLost(failed) || failed.Status == 404)
                {
                    throw Fence($"'{target.Name}' is leased by another owner");
                }
                catch (Exception exception) when (StorageRequests.IsRefusal(exception))
                {
                    throw new ShardStorageUnavailableException(_share.Refused($"Azure Files refused to grow '{target.Name}'", exception), exception);
                }

                Write(target, target.Length, piece, count, $"append to '{target.Name}'");
            }
            catch (IOException)
            {
                _appendFiles.Remove(file);
                throw;
            }

            target.Length += count;
            target.Appends++;
            offset += count;

            // Only what was accepted leaves the buffer.
            lock (_pendingLock)
            {
                var held = _appends[file].ToArray();
                var rest = new MemoryStream();
                rest.Write(held.AsSpan(count));
                _appends[file] = rest;
            }
        }
    }

    /// <summary>
    /// Replaces the manifest with <paramref name="change"/> applied: one write of the slot that does
    /// not hold the newest version, under this incarnation's lease. A lost answer is retried with the
    /// same bytes, which is harmless. Refused for the lease, the shard is either another owner's
    /// (fenced) or had its lease broken by a takeover that did not take it (handed back).
    /// </summary>
    private void UpdateManifest(Func<ShardManifest, ShardManifest> change)
    {
        lock (_manifestLock)
        {
            ThrowIfFenced();
            var next = change(_manifest);
            if (ReferenceEquals(next, _manifest))
                return;
            var slot = 1 - _slot;
            var sequence = _sequence + 1;
            var encoded = ManifestSlots.Encode(sequence, next.Serialize());
            try
            {
                _share.WriteManifest(_manifestPath, slot, encoded, _leaseId);
            }
            catch (RequestFailedException failed) when (ShardShare.IsLeaseLost(failed) || failed.Status == 404)
            {
                throw LeaseLost();
            }
            catch (ShardStorageUnavailableException)
            {
                _unreachable = true;
                throw;
            }
            catch (Exception exception) when (StorageRequests.IsRefusal(exception))
            {
                throw Refusal($"Azure Files refused a write to '{_manifestPath}'", exception);
            }

            _manifest = next;
            _slot = slot;
            _sequence = sequence;
        }
    }

    /// <summary>
    /// What a refused manifest write means. Another owner named in the manifest, or claiming it, has
    /// the shard: fenced. Otherwise the lease was broken by a takeover that found a later term and
    /// stood down, or by one that has not yet claimed the shard; either way this owner can no longer
    /// change the manifest, and gives the shard back to the hub as one whose storage it cannot use.
    /// </summary>
    private Exception LeaseLost()
    {
        var stored = _share.TryReadManifest(_manifestPath, stable: false);
        if (stored is null)
            return Fence("the shard's manifest is gone");
        var manifest = stored.Manifest;
        if (manifest.Owner != _owner || manifest.Deleted)
            return Fence($"the manifest now names an owner of term {manifest.Term}");
        if (manifest.Taking is { } claim && claim.Owner != _owner)
            return Fence($"a takeover under term {claim.Term} has claimed the manifest");

        if (!_handedBack)
        {
            _handedBack = true;
            LogHandedBack(_logger, _shard, _term);
        }

        return HandedBackException();
    }

    private ShardStorageUnavailableException HandedBackException() => new(
        $"Shard {_shard} (term {_term}): the lease on its manifest in Azure Files was broken by a takeover that did not take " +
        "the shard, so this owner can no longer change it. The shard is handed back to be opened again under a new term.");

    private ShardStorageFencedException Fence(string reason)
    {
        if (!_fenced)
        {
            _fenced = true;
            LogFenced(_logger, _shard, _term, reason);
        }

        return new ShardStorageFencedException($"Shard {_shard} (term {_term}) has a new owner: {reason}.");
    }

    private void ThrowIfFenced()
    {
        if (_fenced)
            throw new ShardStorageFencedException($"Shard {_shard} (term {_term}) has a new owner.");
        if (_handedBack)
            throw HandedBackException();
    }

    public void Dispose()
    {
        if (_disposed)
            return;

        // No tick starts from here; one that is running is waited for, unless the storage stopped
        // answering, when it may be waiting out the deadline. Each wait is bounded: a close never
        // waits on storage work without end.
        _uploads.Stop(_unreachable ? TimeSpan.Zero : CloseBound);

        try
        {
            if (!_fenced && !_handedBack && !_unreachable)
            {
                Upload(force: true);
                if (!AwaitPreparation(CloseBound))
                    LogCloseGaveUp(_logger, _shard, CloseBound.TotalSeconds);
            }
        }
        catch (Exception exception) when (exception is RequestFailedException or IOException or InvalidOperationException or AggregateException)
        {
            LogUploadFailed(_logger, _shard, "the shard's files", exception.Message);
        }

        _disposed = true;
    }

    /// <summary>Test-only: abandons the store as a process that died would, uploading nothing.</summary>
    internal void Abandon()
    {
        _disposed = true;
        _uploads.Stop(TimeSpan.Zero);
    }

    private sealed record PendingFile(byte[] Content, ulong RequiredLsn);

    [LoggerMessage(EventId = 1902, EventName = "ShardStorageFenced", Level = LogLevel.Warning,
        Message = "Shard {Shard} (term {Term}) has a new owner, and this one writes no more: {Reason}.")]
    private static partial void LogFenced(ILogger logger, ulong shard, long term, string reason);

    [LoggerMessage(EventId = 1904, EventName = "ShardStorageUploadFailed", Level = LogLevel.Warning,
        Message = "Shard {Shard}: '{File}' could not be stored; it is tried again. A new owner would read the older version: {Reason}")]
    private static partial void LogUploadFailed(ILogger logger, ulong shard, string file, string reason);

    [LoggerMessage(EventId = 1906, EventName = "ShardStorageSegmentRolled", Level = LogLevel.Debug,
        Message = "Shard {Shard} rolled its log to '{Segment}' after {Appends} append(s), {Bytes} byte(s).")]
    private static partial void LogRolled(ILogger logger, ulong shard, string segment, int appends, long bytes);

    [LoggerMessage(EventId = 1907, EventName = "ShardStorageRollFailed", Level = LogLevel.Warning,
        Message = "Shard {Shard} could not prepare or seal a log segment; it is tried again: {Reason}")]
    private static partial void LogRollFailed(ILogger logger, ulong shard, string reason);

    [LoggerMessage(EventId = 1909, EventName = "ShardStorageCloseGaveUp", Level = LogLevel.Warning,
        Message = "Shard {Shard} closed without waiting further for a log segment being prepared, after {Seconds:F0}s. " +
            "It finishes or fails on its own; a later owner takes the shard from the manifest either way.")]
    private static partial void LogCloseGaveUp(ILogger logger, ulong shard, double seconds);

    [LoggerMessage(EventId = 1908, EventName = "ShardStorageLeaseBroken", Level = LogLevel.Warning,
        Message = "Shard {Shard} (term {Term}): the lease on its manifest in Azure Files was broken, and no other owner has the shard. " +
            "This owner writes no more and hands the shard back, to be opened again under a new term.")]
    private static partial void LogHandedBack(ILogger logger, ulong shard, long term);
}
