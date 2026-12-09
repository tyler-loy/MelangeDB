using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;
using MelangeDB.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Win32.SafeHandles;

namespace MelangeDB.Storage.Azure;

/// <summary>Sizes and schedules the tests shrink; none is configuration.</summary>
internal sealed class AzureBlobTuning
{
    /// <summary>
    /// The log a replica's copy takes before it starts again from the current snapshot, so that
    /// what truncation has removed from the account is removed from its disk too.
    /// </summary>
    public long MirrorRestartBytes { get; set; } = 512 * 1024 * 1024;

    /// <summary>Appends a segment takes before the next one is used: well under the service's 50,000.</summary>
    public int MaxAppendsPerSegment { get; set; } = 40_000;

    /// <summary>Bytes a segment takes before the next one is used.</summary>
    public long MaxSegmentBytes { get; set; } = 128 * 1024 * 1024;

    /// <summary>The most one Append Block carries: the service's limit.</summary>
    public int MaxAppendBytes { get; set; } = 4 * 1024 * 1024;

    /// <summary>The shortest time between two uploads of one often-written file.</summary>
    public TimeSpan FileUploadInterval { get; set; } = TimeSpan.FromSeconds(5);
}

/// <summary>A log or appended blob this owner writes: where its next append goes.</summary>
internal sealed class WritableBlob(string name, long sequence)
{
    public string Name { get; } = name;

    public long Sequence { get; } = sequence;

    public long Length { get; set; }

    public int Appends { get; set; }
}

/// <summary>
/// One shard, open for one incarnation of its owner (road-to-0.6 phase 39).
/// <list type="bullet">
/// <item><b>The log</b> is appended to an append blob, each append conditional on the position it
/// expects, so a retry is safe, and refused once a takeover has sealed the blob.</item>
/// <item><b>The manifest</b> is replaced only with <c>If-Match</c>; a takeover replaces it, so a
/// former owner's next change to it fails and fences that owner.</item>
/// <item><b>Often-written files</b> go to a prefix only this incarnation writes, at most every few
/// seconds, never ahead of the log they refer to.</item>
/// </list>
/// </summary>
internal sealed partial class AzureBlobShardStore : IShardStore, IShardLogShipper
{
    private readonly ShardBlobs _blobs;
    private readonly string _root;
    private readonly ulong _shard;
    private readonly long _term;
    private readonly string _owner;
    private readonly CommitLogOptions _logOptions;
    private readonly TimeSpan _minAppendInterval;
    private readonly AzureBlobTuning _tuning;
    private readonly ILogger _logger;

    // The manifest this owner last wrote, and its ETag. Every change goes through UpdateManifest.
    private readonly Lock _manifestLock = new();
    private ShardManifest _manifest;
    private ETag _etag;

    // The live segment, written by the log's one shipping thread, and the next one, prepared on one
    // of the storage's threads so that a roll does not stall commits.
    private volatile WritableBlob _current;
    private volatile WritableBlob? _next;
    private readonly Lock _prepareLock = new();
    private Task? _preparing;
    private volatile bool _rollRequested;
    private long _lastAppendStarted;

    // What this owner has learned of each segment's last LSN, merged into the manifest when it changes.
    private readonly ConcurrentDictionary<string, ulong> _lastLsns = new(StringComparer.Ordinal);
    private ulong _shippedLsn;
    private volatile bool _fenced;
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
    private readonly Dictionary<string, ETag> _fileTags;
    private readonly ConcurrentDictionary<string, byte[]> _stored;
    private readonly Dictionary<string, long> _uploadedAt = new(StringComparer.Ordinal);
    private readonly Dictionary<string, WritableBlob> _appendBlobs = new(StringComparer.Ordinal);
    private int _appendBlobCount;
    private readonly StorageWorkers.Periodic _uploads;
    private int _uploadActive;

    /// <summary>The longest a close waits for an upload or a preparation in flight.</summary>
    internal static readonly TimeSpan CloseBound = TimeSpan.FromSeconds(30);

    public AzureBlobShardStore(Opened opened)
    {
        _blobs = opened.Blobs;
        _root = opened.Root;
        _shard = opened.Shard;
        _term = opened.Term;
        _owner = opened.Owner;
        _logOptions = opened.LogOptions;
        _minAppendInterval = opened.MinAppendInterval;
        _tuning = opened.Tuning;
        _logger = opened.Logger;
        _manifest = opened.Manifest;
        _etag = opened.ETag;
        _current = opened.Segment;
        _shippedLsn = opened.HeadLsn;
        _fileTags = opened.FileTags;
        _stored = new(opened.StoredFiles, StringComparer.Ordinal);
        Directory = opened.Directory;
        // Ticks well inside the interval, which the per-file check holds each file to; a file waiting
        // for the log goes soon after the log reaches it. On the storage's threads, never the pool's.
        _uploads = _blobs.Workers.Every(_tuning.FileUploadInterval / 5, UploadTick);
    }

    /// <summary>What a takeover leaves the store to start from.</summary>
    internal sealed record Opened(
        ShardBlobs Blobs,
        string Root,
        ulong Shard,
        long Term,
        string Owner,
        string Directory,
        CommitLogOptions LogOptions,
        TimeSpan MinAppendInterval,
        AzureBlobTuning Tuning,
        ILogger Logger,
        ShardManifest Manifest,
        ETag ETag,
        WritableBlob Segment,
        ulong HeadLsn,
        Dictionary<string, ETag> FileTags,
        Dictionary<string, byte[]> StoredFiles);

    public string Directory { get; }

    public IShardLogShipper? LogShipper => this;

    /// <summary>
    /// Test hook: runs before each step of this owner's own writes, named, so a test can take the
    /// shard over at that point and let the owner carry on.
    /// </summary>
    internal Action<string>? BeforeStep { get; set; }

    /// <summary>Test hook: the manifest as this owner last wrote or read it.</summary>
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

    private ulong ShippedLsn => Volatile.Read(ref _shippedLsn);

    public void Pace()
    {
        // Under Interval the log's timer already paces; an append asked for out of turn, for a
        // handoff marker, goes at once.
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
        var chunks = (int)((length + _tuning.MaxAppendBytes - 1) / _tuning.MaxAppendBytes);
        SwitchSegmentIfDue(chunks, length);
        var segment = _current;
        var buffer = ArrayPool<byte>.Shared.Rent((int)Math.Min(length, _tuning.MaxAppendBytes));
        try
        {
            for (var offset = from; offset < to;)
            {
                var count = (int)Math.Min(to - offset, _tuning.MaxAppendBytes);
                ReadExactly(file, buffer.AsSpan(0, count), offset);
                BeforeStep?.Invoke("append");
                _lastAppendStarted = Stopwatch.GetTimestamp();
                Append(segment, buffer, count);
                offset += count;
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        _lastLsns[segment.Name] = lastLsn;
        Volatile.Write(ref _shippedLsn, lastLsn);
        PrepareSegmentIfDue();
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
    /// One Append Block at the position this owner expects, retried until the deadline. The
    /// condition makes a retry safe: if an earlier try did arrive, the retry is refused, and what is
    /// at that position says so.
    /// </summary>
    private void Append(WritableBlob segment, byte[] buffer, int count)
    {
        var blob = _blobs.Container.GetAppendBlobClient(segment.Name);
        var position = segment.Length;
        var started = Stopwatch.GetTimestamp();
        var backoff = TimeSpan.FromMilliseconds(20);
        while (true)
        {
            using var timeout = new CancellationTokenSource(_blobs.AttemptTimeout(_blobs.Deadline - Stopwatch.GetElapsedTime(started)));
            try
            {
                blob.AppendBlock(
                    new MemoryStream(buffer, 0, count, writable: false),
                    new AppendBlobAppendBlockOptions { Conditions = new AppendBlobRequestConditions { IfAppendPositionEqual = position } },
                    timeout.Token);
                break;
            }
            catch (RequestFailedException failed) when (failed.ErrorCode == BlobErrorCode.AppendPositionConditionNotMet)
            {
                if (_blobs.Landed(blob, position, buffer, count))
                    break;
                throw Fence($"'{segment.Name}' holds something else at position {position}");
            }
            catch (RequestFailedException failed) when (failed.ErrorCode == "BlobIsSealed" || failed.Status == 404)
            {
                throw Fence($"'{segment.Name}' {(failed.Status == 404 ? "is gone" : "is sealed")}: another owner has taken the shard");
            }
            catch (Exception exception) when (ShardBlobs.IsTransient(exception))
            {
                try
                {
                    _blobs.Backoff("append to the commit log", exception, started, _blobs.Deadline, ref backoff);
                }
                catch (ShardStorageUnavailableException)
                {
                    _unreachable = true;
                    throw;
                }
            }
            catch (Exception exception) when (ShardBlobs.IsRefusal(exception))
            {
                // Refused for a reason retrying will not change, such as this node's credential.
                _unreachable = true;
                throw new ShardStorageUnavailableException($"Azure Blob storage refused an append to '{segment.Name}'{StorageRequests.Describe(exception)}.", exception);
            }
        }

        segment.Length += count;
        segment.Appends++;
        AzureStorageMetrics.Appended(_shard, count, Stopwatch.GetElapsedTime(started));
    }

    /// <summary>
    /// Moves to the prepared segment when the live one is full, or after a snapshot so that the next
    /// truncation has a whole segment to remove. Between batches only, so no record spans two.
    /// </summary>
    private void SwitchSegmentIfDue(int chunks, long bytes)
    {
        var current = _current;
        var full = current.Appends > 0
            && (current.Appends + chunks > _tuning.MaxAppendsPerSegment || current.Length + bytes > _tuning.MaxSegmentBytes);
        if (!full && !_rollRequested)
            return;
        var next = _next;
        if (next is null)
        {
            if (!full)
            {
                // A roll after a snapshot waits for its segment rather than stall a commit.
                PrepareSegmentIfDue();
                return;
            }

            // The live segment is full and nothing is ready: this batch waits for the next one.
            StartPreparation().GetAwaiter().GetResult();
            next = _next ?? throw Fence("the next log segment could not be prepared");
        }

        BeforeStep?.Invoke("switch");
        _current = next;
        _next = null;
        _rollRequested = false;
        LogRolled(_logger, _shard, next.Name, current.Appends, current.Length);
        var previous = current.Name;
        _ = _blobs.Workers.Run(() => SealPrevious(previous), _blobs.Workers.Background);
    }

    private void SealPrevious(string name)
    {
        try
        {
            _blobs.TrySeal(name);
        }
        catch (Exception exception) when (exception is RequestFailedException or IOException)
        {
            // Only saves the next takeover a request; it seals every segment it has not seen sealed.
            LogRollFailed(_logger, _shard, exception.Message);
        }
    }

    private void PrepareSegmentIfDue()
    {
        var current = _current;
        var due = (_rollRequested && current.Appends > 0)
            || current.Appends >= _tuning.MaxAppendsPerSegment / 4 * 3
            || current.Length >= _tuning.MaxSegmentBytes / 4 * 3;
        if (!due || _fenced || _disposed || _next is not null)
            return;

        // The live segment takes appends meanwhile; a failure is tried again after the next batch.
        _ = StartPreparation().ContinueWith(
            task => LogRollFailed(_logger, _shard, task.Exception!.GetBaseException().Message),
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>Whether the next segment is created and named, so that the next batch moves to it if a roll is due. For tests.</summary>
    internal bool NextSegmentReady => _next is not null;

    /// <summary>
    /// The preparation in flight, or a new one, on the storage's threads in the lane a commit may
    /// wait for. One at a time: two would add two segments to the manifest, and appending to the
    /// earlier after the later would put the log out of order.
    /// </summary>
    private Task StartPreparation()
    {
        lock (_prepareLock)
        {
            return _preparing is { IsCompleted: false } ? _preparing : _preparing = _blobs.Workers.Run(Prepare, _blobs.Workers.Urgent);
        }
    }

    /// <summary>Creates the next segment and commits a manifest naming it: nothing is appended to it before that.</summary>
    private void Prepare()
    {
        if (_next is not null)
            return;
        var sequence = _current.Sequence + 1;
        var next = new WritableBlob(SegmentName(_root, _term, sequence, _owner), sequence);
        _blobs.CreateOwnAppendBlob(next.Name);

        BeforeStep?.Invoke("roll");
        UpdateManifest(manifest => manifest.Segments.Any(s => s.Name == next.Name)
            ? manifest
            : manifest with { Segments = [.. WithLastLsns(manifest.Segments), new(next.Name, _term, Sealed: false, LastLsn: null)] });
        _next = next;
    }

    /// <summary>
    /// A segment's blob name. Unique to one incarnation, so that a create answered "already exists"
    /// is this incarnation's own earlier attempt, and no other ever writes to it.
    /// </summary>
    internal static string SegmentName(string root, long term, long sequence, string owner) =>
        $"{root}log/{term:D20}/{sequence:D10}-{owner}";

    private IEnumerable<ShardManifest.Segment> WithLastLsns(IEnumerable<ShardManifest.Segment> segments) =>
        segments.Select(s => _lastLsns.TryGetValue(s.Name, out var last) ? s with { LastLsn = last } : s);

    public void Truncate(ulong baseLsn)
    {
        ThrowIfFenced();
        var removed = new HashSet<string>(StringComparer.Ordinal);
        BeforeStep?.Invoke("truncate");
        UpdateManifest(manifest =>
        {
            // The snapshot covers what is removed, or nothing is.
            var limit = Math.Min(baseLsn, manifest.Snapshot?.Lsn ?? 0);
            if (limit <= manifest.BaseLsn)
                return manifest;
            var segments = WithLastLsns(manifest.Segments).ToList();
            var live = _current.Name;

            // A prefix only: removing a later segment and keeping an earlier one would leave a gap.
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
            _blobs.TryDelete(name);
        }
    }

    public void PublishSnapshot(ulong lsn)
    {
        ThrowIfFenced();
        var name = $"{_root}snapshot/{_term:D20}/{lsn:D20}-{_owner}";
        BeforeStep?.Invoke("snapshot-upload");
        _blobs.UploadNew(name, Path.Combine(Directory, "log", "melange.snapshot"));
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
            _blobs.TryDelete(previous);
        }

        // A new segment after the snapshot, so the next truncation has a whole one to remove.
        _rollRequested = true;
        PrepareSegmentIfDue();
    }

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
        if (_fenced || _disposed)
            return;
        byte[] content;
        try
        {
            content = ReadLocal(relativePath);
        }
        catch (IOException exception)
        {
            // Rewritten while being read; the next save carries it.
            LogUploadFailed(_logger, _shard, relativePath, exception.Message);
            return;
        }

        lock (_pendingLock)
        {
            _latest[relativePath] = new PendingFile(content, requiredLsn);
        }
    }

    public byte[]? ReadStoredFile(string relativePath)
    {
        // No lock: truncation floors call this under the engine's write lock, which must not wait
        // for a manifest being written. A manifest is replaced, never changed.
        return Volatile.Read(ref _manifest).Files.TryGetValue(relativePath, out var published)
            ? Convert.FromBase64String(published)
            : _stored.GetValueOrDefault(relativePath);
    }

    public void AppendToFile(string relativePath, ReadOnlyMemory<byte> appended)
    {
        if (_fenced || _disposed)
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
            // Nothing may escape a timer callback: what was not uploaded is still pending.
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
            if (_fenced || !UploadAppends())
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
                        return; // The rest would wait out the deadline one by one.
                }
            }
        }
    }

    /// <summary>
    /// The version of a file to upload now, if the stored log reaches one. A version waiting for the
    /// log is held while newer ones replace each other, so a file saved continuously still gets
    /// stored. A forced pass takes the newest the log reaches.
    /// </summary>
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

    private void UploadFile(string file, byte[] content)
    {
        var name = _manifest.State + file;
        ETag? tag = _fileTags.TryGetValue(file, out var known) ? known : null;
        var written = _blobs.TryWrite(name, content, tag);
        if (written is null)
        {
            // Only this incarnation writes here: the conflict is an earlier upload whose answer was lost.
            var current = _blobs.TryRead(name);
            written = _blobs.TryWrite(name, content, current?.ETag)
                ?? throw new IOException($"'{name}' changed while being replaced.");
        }

        _fileTags[file] = written.Value;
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
                // Kept, and tried again; files saved after it wait behind it.
                LogUploadFailed(_logger, _shard, file, exception.Message);
                return false;
            }
        }

        return true;
    }

    private void AppendFile(string file, byte[] content)
    {
        BeforeStep?.Invoke("append-file");
        if (!_appendBlobs.TryGetValue(file, out var blob) || blob.Appends >= _tuning.MaxAppendsPerSegment)
        {
            var name = $"{_root}deadletter/{_term:D20}-{_owner}-{++_appendBlobCount:D6}";
            _blobs.CreateOwnAppendBlob(name);
            UpdateManifest(manifest => manifest.Appended.Any(a => a.Name == name)
                ? manifest
                : manifest with { Appended = [.. manifest.Appended, new(name, file)] });
            _appendBlobs[file] = blob = new WritableBlob(name, _appendBlobCount);
        }

        var buffer = content;
        var offset = 0;
        while (offset < content.Length)
        {
            var count = Math.Min(content.Length - offset, _tuning.MaxAppendBytes);
            if (offset > 0)
                buffer = content[offset..(offset + count)];
            try
            {
                Append(blob, buffer, count);
            }
            catch (IOException)
            {
                // Whether it arrived is unknown, and the next try carries more: a new blob, at worst
                // with these lines twice.
                _appendBlobs.Remove(file);
                throw;
            }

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
    /// Replaces the manifest with <paramref name="change"/> applied, conditional on no one else
    /// having replaced it. A conflict re-reads: another owner's manifest fences this one; this
    /// owner's own, from an earlier write whose answer was lost, is carried on from. So the change
    /// must be safe to apply to a manifest that already holds it.
    /// </summary>
    private void UpdateManifest(Func<ShardManifest, ShardManifest> change)
    {
        lock (_manifestLock)
        {
            while (true)
            {
                ThrowIfFenced();
                var next = change(_manifest);
                var content = next.Serialize();
                if (ReferenceEquals(next, _manifest))
                    return;
                if (_blobs.TryWrite(_root + "manifest.json", content, _etag) is { } written)
                {
                    _manifest = next;
                    _etag = written;
                    return;
                }

                var stored = _blobs.TryRead(_root + "manifest.json")
                    ?? throw Fence("the shard's manifest is gone");
                var manifest = ShardManifest.Parse(stored.Content, _root + "manifest.json");
                if (manifest.Owner != _owner)
                    throw Fence($"the manifest now names an owner of term {manifest.Term}");
                _manifest = manifest;
                _etag = stored.ETag;
            }
        }
    }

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
    }

    public void Dispose()
    {
        if (_disposed)
            return;

        // No tick starts from here. With the storage not answering, an upload may be waiting out the
        // deadline; it writes where only this incarnation did, so it is left to fail, or to arrive
        // where nobody reads. Otherwise one running is waited for. Each wait is bounded: a close never
        // waits on storage work without end.
        _uploads.Stop(_unreachable ? TimeSpan.Zero : CloseBound);

        try
        {
            // With the storage not answering, what is still held is left: each file would wait out
            // the deadline in turn. What is lost is a cursor's progress, which means redelivery.
            if (!_fenced && !_unreachable)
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

    [LoggerMessage(EventId = 1909, EventName = "ShardStorageCloseGaveUp", Level = LogLevel.Warning,
        Message = "Shard {Shard} closed without waiting further for a log segment being prepared, after {Seconds:F0}s. " +
            "It finishes or fails on its own; a later owner takes the shard from the manifest either way.")]
    private static partial void LogCloseGaveUp(ILogger logger, ulong shard, double seconds);

    [LoggerMessage(EventId = 1907, EventName = "ShardStorageRollFailed", Level = LogLevel.Warning,
        Message = "Shard {Shard} could not prepare or seal a log segment; it is tried again: {Reason}")]
    private static partial void LogRollFailed(ILogger logger, ulong shard, string reason);
}
