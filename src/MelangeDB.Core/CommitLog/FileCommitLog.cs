using System.Buffers.Binary;
using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Win32.SafeHandles;

namespace MelangeDB.Core;

/// <summary>
/// The append-only local commit log: one CRC-guarded, version-tagged record per transaction. On
/// open it scans the file, and a torn tail — everything from the first invalid record to the end,
/// which after a crash may span several records and even hold intact-looking ones, because the OS
/// persists buffered pages in no particular order — is truncated to the last intact LSN rather
/// than being fatal. Corruption of a record the durable floor proves was fsynced is fatal, because
/// it means committed history was damaged. The fsync policy is read per operation, so a changed
/// options value takes effect on the next commit.
/// <para>
/// Under <see cref="FsyncPolicy.OnCommit"/> the commit is split in two — the group-commit design:
/// <see cref="Append"/> writes the record buffered and returns, and <see cref="WaitDurable"/>
/// completes durability, with whoever finds the flusher idle fsyncing everything buffered so far.
/// Batches form from contention itself: a lone caller fsyncs immediately and pays exactly the old
/// inline latency, while concurrent callers park behind the in-flight fsync and are covered
/// together by the next one. A committed transaction is durable when <em>its</em>
/// <see cref="WaitDurable"/> returns — which is why the engine calls it before any commit returns
/// to its caller.
/// </para>
/// <para>
/// A shard whose storage is not this directory (<see cref="IShardStore.LogShipper"/>, road-to-0.6
/// phase 39) works the same way with one substitution: where this log would fsync, it ships the
/// new bytes to the storage and waits for them to be accepted, so "durable" means "the storage has
/// it" and every watermark below means that.
/// </para>
/// </summary>
public sealed class FileCommitLog : ICommitLog
{
    // Shared with the backup archive's read-only walker and restore's materializer, which speak
    // this file format without constructing a FileCommitLog — construction runs recovery, and
    // recovery mutates the file (mints epochs, truncates torn tails), which a backup must never do.
    internal const uint Magic = 0x474F4C4Du; // "MLOG"
    internal const ushort FileFormatVersion = 1;
    internal const int HeaderSize = 8;
    internal const int FrameSize = 8; // u32 payload length + u32 crc
    internal const uint MaxRecordBytes = 256 * 1024 * 1024;

    /// <summary>
    /// How far apart, in file bytes, the LSN→offset index keeps its entries. A read seeks to the
    /// nearest entry at or below the LSN it wants and hops frames from there, so this bounds the
    /// work of reaching any record at one stride of frame headers — and it bounds the index at
    /// sixteen bytes per stride, a few megabytes for a log of many gigabytes.
    /// </summary>
    internal const int IndexStrideBytes = 32 * 1024;

    /// <summary>
    /// The liveness-lock sidecar's file name. Windows enforces <see cref="FileShare"/> natively,
    /// but Unix maps only <see cref="FileShare.None"/> onto an advisory lock — the log's own
    /// Read|Delete handle excludes nothing there. This empty sidecar, held exclusively for the
    /// log's lifetime, is the cross-platform "this directory is live" signal: a second open of the
    /// same directory refuses here, and the offline backup probes the same file so that capturing
    /// a live directory refuses instead of producing a torn archive.
    /// </summary>
    internal const string LockFileName = "melange.lock";

    /// <summary>The epoch sidecar's file name; see <see cref="EpochFilePath"/>.</summary>
    internal const string EpochFileName = "melange.epoch";

    private readonly CommitLogOptions _options;
    private readonly ILogger _logger;
    private readonly EngineTelemetry? _telemetry;
    private readonly ulong _durableFloor;
    private FileStream _stream;

    // The group flusher's own handle to the same file. Measured, not theoretical: on Windows a
    // FlushFileBuffers serializes against writes on the same handle, so fsyncing through the
    // append handle stalls the next append — which holds the engine's write lock — behind the
    // in-flight flush, and batches never form (mean write latency 2.4 ms against 0.1 ms through
    // a second handle, probed on the dev box). The OS flushes the file's dirty pages whichever
    // handle asks, so durability is identical; only the blocking differs.
    private SafeFileHandle _flushHandle;
    private readonly FileStream _lockFile;
    private readonly Lock _lock = new();

    // Serializes fsyncs against each other and against every swap or disposal of _stream, so the
    // group flusher can fsync through the file handle while _lock is free for appends — which is
    // the entire point: the fsync must not be what the next append waits behind. Lock order where
    // both are taken is always _fsyncLock before _lock; nothing holding either takes _flushGate
    // first except FlushBatch's watermark read, and nothing holding _flushGate takes _fsyncLock,
    // so no cycle exists.
    private readonly Lock _fsyncLock = new();

    // Durability waiters park here; guards the durable watermark and the flusher election.
    private readonly object _flushGate = new();
    private ulong _durableLsn;
    private long _durableLength;
    private bool _flusherActive;
    private long _fsyncCount;

    private Timer? _flushTimer;
    private int _intervalFlushActive;
    private ulong _headLsn;
    private ulong _baseLsn;
    private Exception? _failure;
    private bool _disposed;

    // Where records live in the file, sparsely: built by recovery's walk, extended by every
    // append, rebased by truncation. Mutated only under _lock, and consulted under it, so a reader
    // either sees an entry that describes the current file or falls back to scanning from the
    // header — never an offset into a file that has since been compacted.
    private readonly OffsetIndex _index = new();

    // The segments behind the live one (phase 30 step 2b). Replaced, never mutated, under _lock.
    private LogSegments.Manifest _manifest;
    private readonly string _directory;

    // Sealed segments' offset indexes, built on a segment's first read. Nothing at or below a cut
    // ever changes, so an index once built stays true for the segment's life.
    private readonly Dictionary<string, OffsetIndex> _sealedIndexes = new(StringComparer.Ordinal);

    // Serializes truncations against each other without blocking appends: the bulk of a
    // compaction's copy runs outside _lock, and two of them interleaving would each swap the
    // other's work away.
    private readonly Lock _truncateLock = new();
    private long _skippedFrames;
    private long _failedSwaps;

    // Null for every log whose file is the system of record, which is every log that is not a shard
    // on remote storage; nothing then differs. When set, _durableLsn and _durableLength say what the
    // storage has accepted, they move only under _fsyncLock, and a local fsync or rewrite advances
    // neither.
    private readonly IShardLogShipper? _shipper;

    // Phase 41: callers that await durability rather than park in Monitor.Wait. Ordered by LSN and
    // guarded by _flushGate; whoever advances _durableLsn completes the covered ones, and whatever
    // fails the log fails the rest. Empty unless something calls WaitDurableAsync, which the
    // engine and the transports do only where AsyncCommit is true: on a shipped log.
    private readonly PriorityQueue<TaskCompletionSource, ulong> _waiters = new();

    // A shipped log's own shipping thread, where AsyncCommit is true; null otherwise, and then
    // the elected flusher and the Interval timer ship as they always did. Signals are guarded by
    // _flushGate, and the loop sleeps in Monitor.Wait on it.
    private readonly Thread? _shipLoop;
    private bool _shipRequested;
    private bool _shipLoopStopping;
    private bool _shipLoopStopped;

    public FileCommitLog(CommitLogOptions options, ILogger<FileCommitLog>? logger = null)
        : this(options, (ILogger?)logger, null)
    {
    }

    internal FileCommitLog(
        CommitLogOptions options, ILogger? logger, EngineTelemetry? telemetry, ulong durableFloor = 0, IShardLogShipper? shipper = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (shipper is not null)
            ThrowIfUnshippable(options.FsyncPolicy, options.GroupCommit);
        _shipper = shipper;
        _options = options;
        _logger = logger ?? NullLogger.Instance;
        _telemetry = telemetry;
        _durableFloor = durableFloor;
        Directory.CreateDirectory(options.Path);
        _directory = options.Path;
        EpochFilePath = System.IO.Path.Combine(options.Path, EpochFileName);
        BaseFilePath = System.IO.Path.Combine(options.Path, "melange.base");
        try
        {
            _lockFile = new FileStream(
                System.IO.Path.Combine(options.Path, LockFileName),
                FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
        }
        catch (IOException exception)
        {
            throw new InvalidOperationException(
                $"'{options.Path}' is already open — by a live server or an in-progress backup. " +
                "Two processes must never share a data directory; stop the other one and retry.",
                exception);
        }

        try
        {
            // The term fence, before the live segment is touched: a higher term seals the previous
            // owner's segment at its cut, a lower one is refused. See LogSegments.
            _manifest = LogSegments.OpenForTerm(options.Path, options.Term, durableFloor, ReadBaseLsn(), _logger);
        }
        catch
        {
            _lockFile.Dispose();
            throw;
        }

        FilePath = System.IO.Path.Combine(options.Path, _manifest.ActiveSegment.File);
        try
        {
            // FileShare.Delete throughout: log compaction atomically replaces the file, and every
            // open handle must permit that or a concurrent lazy reader would make truncation fail.
            // Write sharing exists solely for the flush handle below — the melange.lock sidecar is
            // what refuses a second writer, and has been since it was introduced; the share mode
            // never guarded against non-melange writers anyway.
            _stream = new FileStream(FilePath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.ReadWrite | FileShare.Delete);
            Recover();
            _flushHandle = OpenFlushHandle();

            // Everything that survived recovery is durable: the file's intact prefix is what the
            // disk actually held, and recovery fsyncs its own truncations. A shipped log's file is
            // a working copy its store has just written from the storage, so the same holds.
            _durableLsn = _headLsn;
            _durableLength = _stream.Length;
        }
        catch
        {
            _flushHandle?.Dispose();
            _stream?.Dispose();
            _lockFile.Dispose();
            throw;
        }

        AsyncCommit = options.CommitPath switch
        {
            CommitPath.Sync => false,
            CommitPath.Async => true,
            _ => shipper is not null,
        };
        if (shipper is not null && AsyncCommit)
        {
            _shipLoop = new Thread(ShipLoop) { IsBackground = true, Name = "MelangeDB log shipper" };
            _shipLoop.Start();
        }
    }

    private SafeFileHandle OpenFlushHandle() =>
        File.OpenHandle(FilePath, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite | FileShare.Delete);

    /// <summary>The full path of the live segment: the file appends go to.</summary>
    public string FilePath { get; }

    /// <summary>The ownership term the log is open under: the live segment's.</summary>
    internal long Term => Segments.ActiveSegment.Term;

    /// <summary>Whether durability is a shard store's, rather than this file's fsync.</summary>
    internal bool IsShipped => _shipper is not null;

    /// <summary>
    /// Whether this log's callers await durability rather than block a thread on it (road-to-0.7
    /// phase 41, kept for shipped logs only by the owner on 2026-12-08): true for a shipped log, whose
    /// durable wait is a network round trip, and false for a local one, which keeps the synchronous
    /// path unchanged. Only <see cref="CommitLogOptions.CommitPath"/>, for tests, changes it.
    /// </summary>
    internal bool AsyncCommit { get; }

    /// <summary>
    /// The newest LSN that may be told to anything that keeps it and can outlive this process: a
    /// replica's ceiling, events forwarded to another node, rows copied to a neighbour. It is
    /// <see cref="DurableLsn"/> for a local log. A shipped log holds it to what the storage has
    /// accepted, under every policy: under <see cref="FsyncPolicy.Interval"/> a mere process crash
    /// loses what was not shipped, and none of it may survive elsewhere.
    /// </summary>
    internal ulong EgressLsn => _shipper is null ? DurableLsn : FsyncedLsn;

    /// <summary>The segment manifest as it stands: sealed segments, then the live one.</summary>
    internal LogSegments.Manifest Segments
    {
        get
        {
            lock (_lock)
            {
                return _manifest;
            }
        }
    }

    /// <summary>
    /// The full path of the epoch sidecar. The epoch lives beside the log rather than in its
    /// header so phase-01 logs stay readable with no header version bump: initializing a fresh log
    /// file mints a new epoch, and an existing log without a sidecar is adopted under a freshly
    /// minted one exactly once.
    /// </summary>
    public string EpochFilePath { get; }

    public Guid EpochId { get; private set; }

    /// <summary>
    /// The full path of the truncation-base sidecar: the highest LSN compaction has removed, so a
    /// truncated log recovers its head even when every surviving record was truncated away. Zero
    /// (or an absent file) means the log has never been truncated.
    /// </summary>
    public string BaseFilePath { get; }

    /// <summary>
    /// The highest LSN removed by truncation; records exist only above it. Recovery of anything at
    /// or below this LSN must come from a snapshot.
    /// </summary>
    public ulong BaseLsn
    {
        get
        {
            lock (_lock)
            {
                return _baseLsn;
            }
        }
    }

    /// <summary>
    /// The newest LSN the configured fsync policy promises will survive a crash. Under
    /// <see cref="FsyncPolicy.OnCommit"/> this is the fsynced watermark the group flusher advances;
    /// under <see cref="FsyncPolicy.Interval"/> and <see cref="FsyncPolicy.OsBuffered"/> it is
    /// <see cref="HeadLsn"/>, because those policies promise nothing beyond the OS's own writeback
    /// and gating a reader on a promise never made would only add the timer's latency. This is the
    /// ceiling anything that leaves the process — a subscription delta, a replica stream, a
    /// relational-backplane apply — must stay under: an LSN served beyond it could be untold by a crash.
    /// </summary>
    public ulong DurableLsn => _options.FsyncPolicy == FsyncPolicy.OnCommit ? FsyncedLsn : HeadLsn;

    /// <summary>
    /// The raw fsynced watermark, whatever the policy — what the snapshot path checks before it
    /// writes a file whose LSN would otherwise be a durability claim the log has not yet made.
    /// </summary>
    internal ulong FsyncedLsn
    {
        get
        {
            lock (_flushGate)
            {
                return _durableLsn;
            }
        }
    }

    /// <summary>Fsyncs performed over this log's lifetime — the group-commit tests' observable.</summary>
    internal long FsyncCount => Interlocked.Read(ref _fsyncCount);

    /// <summary>
    /// The log file's current size on disk. Records are the unit truncation reasons in, but bytes
    /// are the unit the operator fears, so every truncation decision reports both.
    /// </summary>
    internal long FileLengthBytes
    {
        get
        {
            lock (_lock)
            {
                // A failed compaction swap can leave the log poisoned with its file closed.
                return _stream.CanSeek ? _stream.Length : 0;
            }
        }
    }

    /// <summary>
    /// The egress gate, without the engine's cost attribution: same wait, discarded measurement.
    /// Only meaningful under <see cref="FsyncPolicy.OnCommit"/> — the internal overload documents
    /// why the other policies return immediately.
    /// </summary>
    void ICommitLog.WaitDurable(ulong lsn) => WaitDurable(lsn);

    /// <summary>
    /// Test-only fault injection, invoked after a record's bytes are written but before the flush —
    /// the window where a real disk-full failure lands.
    /// </summary>
    internal Action<FileStream>? AppendFaultInjection { get; set; }

    /// <summary>
    /// Frames a read passed over to reach the record it was asked for, over this log's lifetime —
    /// the observable that separates seeking from scanning, since both return the same records.
    /// Counts frame-header hops after the indexed seek and, on the fallback path, records decoded
    /// and discarded.
    /// </summary>
    internal long SkippedFrames => Interlocked.Read(ref _skippedFrames);

    /// <summary>
    /// Test-only hook, invoked by a truncation after it has copied the survivors and before it
    /// takes the locks for the swap — the window in which appends land on the old file and must be
    /// carried across.
    /// </summary>
    internal Action? BetweenCompactionPhases { get; set; }

    /// <summary>
    /// Test-only fault injection, invoked by a truncation immediately before it renames the
    /// compacted file over the log. The log's file is closed at that point, and a throw here stands
    /// in for a rename the OS refuses.
    /// </summary>
    internal Action? SwapFaultInjection { get; set; }

    /// <summary>
    /// Compactions whose rename failed and that kept the old file, over this log's lifetime.
    /// </summary>
    internal long FailedSwaps => Interlocked.Read(ref _failedSwaps);

    /// <summary>
    /// Test-only fault injection, invoked by the group flusher and the interval flusher immediately
    /// before the fsync — the window where a batch-wide durability failure lands, and (as a blocking
    /// delegate) the hook that holds a flush hostage so a test can force a batch to form behind it,
    /// or prove an append is not waiting behind it.
    /// </summary>
    internal Action? FlushFaultInjection { get; set; }

    /// <summary>
    /// The failure that poisoned the log, or null while it is writable. A poisoned log rejects
    /// every append until restart — the unhealthy signal for the <c>melange-log</c> health check.
    /// </summary>
    internal Exception? Failure
    {
        get
        {
            lock (_lock)
            {
                return _failure;
            }
        }
    }

    /// <summary>
    /// Forces buffered appends to stable storage regardless of the fsync policy. A failed or
    /// closed log is left as it is, without throwing.
    /// </summary>
    public void FlushToDisk()
    {
        if (_shipper is not null)
        {
            ShipTail();
            return;
        }

        ulong head;
        long length;
        lock (_fsyncLock)
        {
            lock (_lock)
            {
                if (_disposed || _failure is not null)
                    return;
                _stream.Flush(flushToDisk: true);
                head = _headLsn;
                length = _stream.Length;
            }
        }

        AdvanceDurable(head, length);
    }

    /// <summary>
    /// Applies a live change to <c>CommitLog:FsyncPolicy</c> / <c>CommitLog:GroupCommit</c>, which
    /// is a <b>durability boundary</b>: everything appended under the outgoing policy is made
    /// durable before the new one takes effect, so a policy that answers
    /// <see cref="DurableLsn"/> with the head can never do so over a buffered record.
    /// <para>
    /// The new policy is published under both locks, so no append can land between the flush and
    /// the change and be covered by an answer it was not written under.
    /// </para>
    /// </summary>
    internal void ApplyDurabilityPolicy(FsyncPolicy policy, bool groupCommit)
    {
        if (_shipper is not null)
        {
            ThrowIfUnshippable(policy, groupCommit);
            ShipTail();
            lock (_fsyncLock)
            {
                lock (_lock)
                {
                    _options.FsyncPolicy = policy;
                    _options.GroupCommit = groupCommit;
                }
            }

            return;
        }

        lock (_fsyncLock)
        {
            ulong head;
            long length;
            lock (_lock)
            {
                if (_options.FsyncPolicy == policy && _options.GroupCommit == groupCommit)
                    return;
                if (_disposed || _failure is not null)
                {
                    // A poisoned or closed log promises nothing and accepts no appends; the policy
                    // is bookkeeping at that point, and forcing a flush would only throw over it.
                    _options.FsyncPolicy = policy;
                    _options.GroupCommit = groupCommit;
                    return;
                }

                _stream.Flush(flushToDisk: true);
                Interlocked.Increment(ref _fsyncCount);
                head = _headLsn;
                length = _stream.Length;
                _options.FsyncPolicy = policy;
                _options.GroupCommit = groupCommit;
            }

            AdvanceDurable(head, length);
        }
    }

    public ulong HeadLsn
    {
        get
        {
            lock (_lock)
            {
                return _headLsn;
            }
        }
    }

    /// <summary>
    /// Appends one committed transaction and assigns the next LSN. Under
    /// <see cref="FsyncPolicy.OnCommit"/> the record is buffered to the OS and durability is
    /// completed by <see cref="WaitDurable"/> — the group-commit split; a caller for whom the
    /// commit point matters must call it before acting on the returned record.
    /// </summary>
    public CommitRecord Append(in CommitRequest request)
    {
        ArgumentException.ThrowIfNullOrEmpty(request.ReducerName);
        ArgumentNullException.ThrowIfNull(request.WriteSet);
        lock (_lock)
        {
            if (_failure is not null)
            {
                if (_failure is ShardStorageFencedException)
                {
                    throw new TransientRejectionException(
                        $"This shard has a new owner, so '{request.ReducerName}' was not committed. Retry: the call is " +
                        "routed to wherever the shard is now.",
                        _failure);
                }

                if (_shipper is not null)
                {
                    throw new InvalidOperationException(
                        $"'{request.ReducerName}' was not committed: this shard's commit log stopped accepting appends " +
                        "when the shard storage did not confirm earlier records. The shard has to be opened again " +
                        "from the storage, which a cluster node does by handing it back. See the inner exception " +
                        "for the storage's failure.",
                        _failure);
                }

                throw new InvalidOperationException(
                    "The commit log is in a failed state after an earlier failure (a batch fsync that failed, " +
                    "a partially written record that could not be rolled back, or a compaction that could not " +
                    "reopen the log's file), so further appends could corrupt the log or go unrecorded. Restart " +
                    "the process; recovery truncates any torn tail. See the inner exception for the original failure.",
                    _failure);
            }

            var lsn = _headLsn + 1;

            // The payload buffer comes from the pool and goes back below. CRC and the write both
            // take a span, so nothing here needs it to be a right-sized array — which is what the
            // old ToArray copy was paying for.
            var length = LogRecordCodec.WritePayload(lsn, request, out var buffer);
            try
            {
                var payload = buffer.AsSpan(0, length);
                Span<byte> frame = stackalloc byte[FrameSize];
                BinaryPrimitives.WriteUInt32LittleEndian(frame, (uint)length);
                BinaryPrimitives.WriteUInt32LittleEndian(frame[4..], Crc32.Compute(payload));

                // The append is atomic or it is nothing: if the write fails (disk full being the
                // realistic case), the written bytes are rolled back so a later append can neither
                // land after an orphaned record of an aborted transaction nor re-mint its LSN.
                var previousLength = _stream.Length;
                try
                {
                    _stream.Seek(0, SeekOrigin.End);
                    _stream.Write(frame);
                    _stream.Write(payload);
                    AppendFaultInjection?.Invoke(_stream);

                    // Buffer to the OS unconditionally: a lazy reader must see every appended
                    // byte, and the group flusher's fsync covers only what the stream has handed
                    // over. Durability itself is the policy's business — OnCommit completes it in
                    // WaitDurable, Interval on the timer, OsBuffered never.
                    _stream.Flush();
                    if (_options.FsyncPolicy == FsyncPolicy.Interval)
                    {
                        // A ship loop is its own timer.
                        if (_shipLoop is null)
                            EnsureFlushTimer();
                    }
                    else if (_options.FsyncPolicy == FsyncPolicy.OnCommit && !_options.GroupCommit)
                    {
                        // CommitLog:GroupCommit = false restores the phase-01 inline fsync:
                        // durability completes here, under the append lock, and WaitDurable finds
                        // the watermark already advanced. A failure takes the rollback path below —
                        // the single-append contract, exactly as before the split.
                        //
                        // This advances the watermark without holding _fsyncLock, which is safe
                        // only because no group flush can exist while GroupCommit is false: every
                        // append advances the watermark itself, so no waiter ever parks and none
                        // becomes a flusher. ApplyDurabilityPolicy is what makes the transition
                        // into and out of that state hold the invariant, by flushing under both
                        // locks before the flag changes.
                        using var fsync = _telemetry?.StartFsync();
                        var fsyncStarted = Stopwatch.GetTimestamp();
                        _stream.Flush(flushToDisk: true);
                        _telemetry?.RecordFsyncDuration(Stopwatch.GetElapsedTime(fsyncStarted).TotalMilliseconds);
                        Interlocked.Increment(ref _fsyncCount);
                        AdvanceDurable(lsn, _stream.Length);
                    }
                }
                catch
                {
                    RollBackPartialAppend(previousLength);
                    throw;
                }

                _headLsn = lsn;
                _index.Observe(lsn, previousLength);
            }
            finally
            {
                LogRecordCodec.Release(buffer);
            }

            return new CommitRecord
            {
                Lsn = lsn,
                FormatVersion = LogRecordCodec.RecordFormatVersion,
                Timestamp = request.Timestamp,
                Caller = request.Caller,
                ReducerName = request.ReducerName,
                Arguments = request.Arguments,
                WriteSet = request.WriteSet,
                Events = request.Events ?? [],
                SerializedLength = FrameSize + length,
            };
        }
    }

    /// <summary>
    /// Blocks until the record at <paramref name="lsn"/> is durable, returning the milliseconds
    /// this caller actually waited — the honest per-commit durability cost under a shared fsync —
    /// or null immediately when the policy makes no on-commit promise
    /// (<see cref="FsyncPolicy.Interval"/> flushes on its timer, <see cref="FsyncPolicy.OsBuffered"/>
    /// never explicitly), so under either there is no durability cost to charge and the honest
    /// answer is "none" rather than "zero".
    /// <para>
    /// Sync piggybacking: if no flush is in flight the caller performs one itself, covering
    /// everything buffered so far; otherwise it parks, and the flush that just finished elects the
    /// next flusher from whoever is still uncovered. A failed fsync fails every commit in the
    /// covered range — each waiter throws, with the original failure inner — and poisons the log;
    /// see <see cref="FlushBatch"/>.
    /// </para>
    /// </summary>
    internal double? WaitDurable(ulong lsn)
    {
        if (_options.FsyncPolicy != FsyncPolicy.OnCommit)
            return null;

        // A wait for an unwritten LSN would elect no-op flushers forever; only appended records
        // have a durability to wait for.
        ArgumentOutOfRangeException.ThrowIfGreaterThan(lsn, HeadLsn);
        var started = Stopwatch.GetTimestamp();
        WaitForWatermark(lsn);
        return Stopwatch.GetElapsedTime(started).TotalMilliseconds;
    }

    /// <summary>
    /// For a shipped log, waits until the storage has accepted <paramref name="lsn"/>, shipping now
    /// rather than on the interval timer: what a commit that another party is about to act on needs
    /// under <see cref="FsyncPolicy.Interval"/> too, such as a handoff marker. Does nothing for a
    /// local log, whose policy stands.
    /// </summary>
    internal void ShipThrough(ulong lsn)
    {
        if (_shipper is null)
            return;
        ArgumentOutOfRangeException.ThrowIfGreaterThan(lsn, HeadLsn);
        WaitForWatermark(lsn);
    }

    /// <summary>
    /// <see cref="WaitDurable(ulong)"/> without holding a thread while a flush or a shipment that
    /// covers <paramref name="lsn"/> is in flight (road-to-0.7 phase 41). Completes synchronously
    /// when the record is already durable or the policy makes no on-commit promise. On a local log
    /// a caller that finds no flush in flight fsyncs inline, as a sync caller does, so a lone
    /// caller pays no thread hop; one that finds a flush in flight registers and is completed by
    /// whoever advances the watermark. On a shipped log with a ship loop, no caller ships.
    /// </summary>
    public ValueTask WaitDurableAsync(ulong lsn, CancellationToken cancellationToken = default)
    {
        if (_options.FsyncPolicy != FsyncPolicy.OnCommit)
            return default;
        ArgumentOutOfRangeException.ThrowIfGreaterThan(lsn, HeadLsn);
        return WaitForWatermarkAsync(lsn, cancellationToken);
    }

    /// <summary>
    /// <see cref="WaitDurableAsync"/> measured as <see cref="WaitDurable(ulong)"/> measures: the
    /// milliseconds this caller waited, or null when the policy makes no on-commit promise. Allocates
    /// nothing when the record is already durable.
    /// </summary>
    internal ValueTask<double?> WaitDurableTimedAsync(ulong lsn)
    {
        if (_options.FsyncPolicy != FsyncPolicy.OnCommit)
            return new ValueTask<double?>((double?)null);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(lsn, HeadLsn);
        var started = Stopwatch.GetTimestamp();
        var wait = WaitForWatermarkAsync(lsn, CancellationToken.None);
        return wait.IsCompletedSuccessfully
            ? new ValueTask<double?>(Stopwatch.GetElapsedTime(started).TotalMilliseconds)
            : Timed(wait, started);

        static async ValueTask<double?> Timed(ValueTask wait, long started)
        {
            await wait.ConfigureAwait(false);
            return Stopwatch.GetElapsedTime(started).TotalMilliseconds;
        }
    }

    /// <summary><see cref="ShipThrough"/> without holding a thread; see <see cref="WaitDurableAsync"/>.</summary>
    internal ValueTask ShipThroughAsync(ulong lsn, CancellationToken cancellationToken = default)
    {
        if (_shipper is null)
            return default;
        ArgumentOutOfRangeException.ThrowIfGreaterThan(lsn, HeadLsn);
        return WaitForWatermarkAsync(lsn, cancellationToken, shipNow: true);
    }

    /// <summary>The ship loop's thread, for the tests that prove no continuation runs on it.</summary>
    internal Thread? ShipLoopThread => _shipLoop;

    private ValueTask WaitForWatermarkAsync(ulong lsn, CancellationToken cancellationToken, bool shipNow = false)
    {
        while (true)
        {
            TaskCompletionSource? waiter = null;
            var elected = false;
            var closed = false;
            lock (_flushGate)
            {
                if (_durableLsn >= lsn)
                    return default;
                if (_shipLoopStopped)
                {
                    // Closed: nothing will ship this. The unwritable check below says why.
                    closed = true;
                }
                else if (_shipLoop is not null || _flusherActive)
                {
                    waiter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _waiters.Enqueue(waiter, lsn);
                    if (shipNow)
                        _shipRequested = true;
                    if (_shipLoop is not null)
                        Monitor.PulseAll(_flushGate);
                }
                else
                {
                    _flusherActive = true;
                    elected = true;
                }
            }

            if (waiter is not null)
            {
                return cancellationToken.CanBeCanceled
                    ? new ValueTask(waiter.Task.WaitAsync(cancellationToken))
                    : new ValueTask(waiter.Task);
            }

            // The elected flusher, inline (a local log, or a shipped one with no loop): exactly the
            // sync path's flush, after which this record is covered or the log has failed.
            if (elected)
                FlushBatch();
            if (UnwritableError() is { } error)
                return ValueTask.FromException(error);
            if (closed)
                return ValueTask.FromException(new ObjectDisposedException(GetType().FullName));
        }
    }

    private void WaitForWatermark(ulong lsn)
    {
        if (_shipLoop is not null)
        {
            WaitForShipLoop(lsn);
            return;
        }

        while (true)
        {
            var flush = false;
            lock (_flushGate)
            {
                if (_durableLsn >= lsn)
                    return;
                if (_flusherActive)
                    Monitor.Wait(_flushGate);
                else
                {
                    _flusherActive = true;
                    flush = true;
                }
            }

            if (flush)
                FlushBatch();

            // Woken (or just flushed): either the watermark now covers this record and the next
            // pass returns, or the batch failed and this throw is how every covered commit fails.
            ThrowIfUnwritable();
        }
    }

    /// <summary>
    /// The sync wait on a log with a ship loop: ask the loop to ship now and park until it has, as
    /// a sync waiter parks behind an elected flusher. The loop is a running thread, never a pool
    /// work item, so this is not sync-over-async.
    /// </summary>
    private void WaitForShipLoop(ulong lsn)
    {
        while (true)
        {
            var closed = false;
            lock (_flushGate)
            {
                if (_durableLsn >= lsn)
                    return;
                if (_shipLoopStopped)
                {
                    closed = true;
                }
                else
                {
                    _shipRequested = true;
                    Monitor.PulseAll(_flushGate);
                    Monitor.Wait(_flushGate);
                }
            }

            ThrowIfUnwritable();
            if (closed)
                throw new ObjectDisposedException(GetType().FullName);
        }
    }

    /// <summary>
    /// The ship loop (road-to-0.7 phase 41): sleeps until something above the watermark is wanted,
    /// by a waiter, by <see cref="ShipThrough"/>, or by the interval elapsing under
    /// <see cref="FsyncPolicy.Interval"/>, then runs the same <see cref="ShipBatch"/> an elected
    /// flusher runs. One ship in flight per log, and what is appended meanwhile goes in the next.
    /// </summary>
    private void ShipLoop()
    {
        var lastShip = Stopwatch.GetTimestamp();
        while (true)
        {
            lock (_flushGate)
            {
                while (true)
                {
                    if (_shipLoopStopping)
                    {
                        _shipLoopStopped = true;
                        Monitor.PulseAll(_flushGate);
                        return;
                    }

                    var interval = Math.Max(1, _options.FsyncIntervalMs);
                    var above = Volatile.Read(ref _headLsn) > _durableLsn;
                    var due = _options.FsyncPolicy == FsyncPolicy.Interval
                        && Stopwatch.GetElapsedTime(lastShip).TotalMilliseconds >= interval;
                    if (!_flusherActive && (_waiters.Count > 0 || _shipRequested || (above && due)))
                    {
                        _shipRequested = false;
                        _flusherActive = true;
                        break;
                    }

                    // Bounded, so a policy changed to Interval is noticed without an append's nudge.
                    var remaining = interval - (int)Stopwatch.GetElapsedTime(lastShip).TotalMilliseconds;
                    Monitor.Wait(_flushGate, Math.Clamp(remaining, 1, interval));
                }
            }

            lastShip = Stopwatch.GetTimestamp();
            try
            {
                ShipBatch();
            }
            catch (Exception failure)
            {
                // ShipBatch poisons rather than throws; anything here is a bug, and a loop that
                // died would hang every waiter, so it is logged and the loop carries on.
                LogMessages.ShipFailed(_logger, FilePath, failure);
            }
        }
    }

    /// <summary>Stops the ship loop after the shipment in flight, if there is a loop. Not from the loop's own thread.</summary>
    private void StopShipLoop()
    {
        if (_shipLoop is null)
            return;
        lock (_flushGate)
        {
            _shipLoopStopping = true;
            Monitor.PulseAll(_flushGate);
        }

        _shipLoop.Join();
    }

    /// <summary>
    /// One group flush: capture the buffered head under the append lock, fsync through the file
    /// handle with the append lock <em>free</em> — appends proceeding during the fsync are what
    /// forms the next batch — then advance the watermark and wake every parked waiter. Never
    /// throws: a failure poisons the log (batch-wide, with the file rolled back to the last
    /// durable length) and the waiters' own <see cref="ThrowIfUnwritable"/> checks deliver it.
    /// </summary>
    private void FlushBatch()
    {
        if (_shipper is not null)
        {
            ShipBatch();
            return;
        }

        ulong target = 0;
        long targetLength = 0;
        ulong covered = 0;
        var flushed = false;
        double elapsed = 0;
        try
        {
            lock (_fsyncLock)
            {
                SafeFileHandle? handle = null;
                lock (_lock)
                {
                    if (!_disposed && _failure is null)
                    {
                        target = _headLsn;
                        targetLength = _stream.Length;
                        handle = _flushHandle;
                    }
                }

                if (handle is not null)
                {
                    ulong durableBefore;
                    lock (_flushGate)
                    {
                        durableBefore = _durableLsn;
                    }

                    if (target > durableBefore)
                    {
                        using var fsync = _telemetry?.StartFsync();
                        var fsyncStarted = Stopwatch.GetTimestamp();
                        FlushFaultInjection?.Invoke();
                        RandomAccess.FlushToDisk(handle);
                        elapsed = Stopwatch.GetElapsedTime(fsyncStarted).TotalMilliseconds;
                        covered = target - durableBefore;
                        flushed = true;
                    }
                }
            }
        }
        catch (Exception failure)
        {
            PoisonBatch(failure);
            var error = Unwritable();
            lock (_flushGate)
            {
                ReleaseFlusherLocked(error);
            }

            return;
        }

        if (flushed)
        {
            Interlocked.Increment(ref _fsyncCount);
            _telemetry?.RecordFsyncDuration(elapsed);
            _telemetry?.RecordGroupCommitBatch((long)covered);
        }

        // Nothing flushed: covered already, or the log is failed or closed, which async waiters
        // have to hear from here. Checked only then, so a flush costs no extra lock.
        var unwritable = flushed ? null : Unwritable();
        lock (_flushGate)
        {
            if (flushed && target > _durableLsn)
            {
                _durableLsn = target;
                _durableLength = targetLength;
            }

            ReleaseFlusherLocked(unwritable);
        }
    }

    /// <summary>
    /// <see cref="FlushBatch"/> for a shipped log: ship what was appended since the storage's
    /// watermark. Never throws; a failure poisons the log as a failed fsync does. Call as the
    /// elected flusher (<see cref="_flusherActive"/>), which it releases.
    /// </summary>
    private void ShipBatch()
    {
        try
        {
            // Paced before the batch is chosen, so what is appended while waiting joins it.
            _shipper!.Pace();
            lock (_fsyncLock)
            {
                ShipBuffered();
            }
        }
        catch (Exception failure)
        {
            PoisonBatch(failure);
        }
        finally
        {
            // Checked after every shipment, failed or not: a log failed or closed by something
            // else ships nothing, and its async waiters have to hear it from here. A shipment is
            // a network request, so the lock costs nothing that shows.
            var unwritable = Unwritable();
            lock (_flushGate)
            {
                ReleaseFlusherLocked(unwritable);
            }
        }
    }

    /// <summary>
    /// Ships the records above the watermark. Holding <c>_fsyncLock</c> throughout, because the
    /// bytes shipped and the watermark that says so must move together: a second shipper reading
    /// the old watermark would send the same bytes twice. Appends proceed meanwhile.
    /// </summary>
    private void ShipBuffered()
    {
        ulong target;
        long targetLength;
        SafeFileHandle handle;
        lock (_lock)
        {
            if (_disposed || _failure is not null)
                return;
            target = _headLsn;
            targetLength = _stream.Length;
            handle = _flushHandle;
        }

        ulong shipped;
        long shippedLength;
        lock (_flushGate)
        {
            shipped = _durableLsn;
            shippedLength = _durableLength;
        }

        if (target <= shipped)
            return;
        FlushFaultInjection?.Invoke();
        _shipper!.Ship(handle, shippedLength, targetLength, target);
        Interlocked.Increment(ref _fsyncCount);
        _telemetry?.RecordGroupCommitBatch((long)(target - shipped));
        lock (_flushGate)
        {
            _durableLsn = target;
            _durableLength = targetLength;
            CompleteCoveredWaitersLocked();
            Monitor.PulseAll(_flushGate);
        }
    }

    /// <summary>Ships through the head if the log can, without throwing: the shipped log's flush.</summary>
    private void ShipTail()
    {
        ulong head;
        lock (_lock)
        {
            if (_disposed || _failure is not null)
                return;
            head = _headLsn;
        }

        try
        {
            ShipThrough(head);
        }
        catch (InvalidOperationException)
        {
            // The failure poisoned the log and was logged where it happened.
        }
    }

    private static void ThrowIfUnshippable(FsyncPolicy policy, bool groupCommit)
    {
        if (policy == FsyncPolicy.OsBuffered)
        {
            throw new InvalidOperationException(
                "CommitLog:FsyncPolicy = OsBuffered cannot be used with shard storage that is not a filesystem: there " +
                "is no operating system buffer between this node and the storage. Use OnCommit or Interval.");
        }

        if (!groupCommit)
        {
            throw new InvalidOperationException(
                "CommitLog:GroupCommit = false cannot be used with shard storage that is not a filesystem: an append " +
                "to the storage cannot happen inside the write lock. Remove the setting.");
        }
    }

    /// <summary>
    /// A group fsync failed, so every record above the durable watermark is a commit that will be
    /// reported failed — the bytes must not outlive the report. The file is rolled back to the
    /// last durable length (were they left in place, the OS could persist them later and a
    /// "failed" transaction would materialize at the next boot), and the log poisons so no append
    /// can land after the rollback point until restart.
    /// </summary>
    private void PoisonBatch(Exception failure)
    {
        long durableLength;
        lock (_flushGate)
        {
            durableLength = _durableLength;
        }

        lock (_lock)
        {
            if (_disposed || _failure is not null)
                return;
            try
            {
                _stream.SetLength(durableLength);
                _stream.Flush(flushToDisk: true);
            }
            catch
            {
                // The disk is failing; recovery truncates whatever survives at the next open.
            }

            _failure = failure;
            if (_shipper is null)
                LogMessages.GroupFlushFailed(_logger, FilePath, failure);
            else
                LogMessages.ShipFailed(_logger, FilePath, failure);
        }
    }

    private void ThrowIfUnwritable()
    {
        if (UnwritableError() is { } error)
            throw error;
    }

    /// <summary>The exception <see cref="ThrowIfUnwritable"/> throws, or null while the log is writable.</summary>
    private Exception? UnwritableError() => Unwritable()?.Invoke();

    /// <summary>
    /// Makes the exceptions a failed or closed log answers waiters with, one per waiter (a waiter
    /// that rethrows one shared instance would mangle the others' stack traces); null while the
    /// log is writable. Takes <c>_lock</c>, so never call it holding <c>_flushGate</c>.
    /// </summary>
    private Func<Exception>? Unwritable()
    {
        Exception? failure;
        bool disposed;
        lock (_lock)
        {
            failure = _failure;
            disposed = _disposed;
        }

        if (failure is not null)
        {
            if (_shipper is not null)
            {
                // Part of the batch may have arrived, or all of it with the answer lost.
                return () => new CommitOutcomeUnknownException(
                    "The shard storage did not accept the commit log's records, so whether they are part of the " +
                    "shard's history is unknown, and this log rejects further appends. See the inner exception.",
                    failure);
            }

            return () => new InvalidOperationException(
                "The commit log could not make appended records durable: a batch fsync failed, " +
                "so every commit it covered has been failed and rolled back, and the log rejects " +
                "further appends until restart. See the inner exception for the original failure.",
                failure);
        }

        var name = GetType().FullName;
        return disposed ? () => new ObjectDisposedException(name) : null;
    }

    /// <summary>Under <c>_flushGate</c>: completes every async waiter the watermark covers.</summary>
    private void CompleteCoveredWaitersLocked()
    {
        while (_waiters.TryPeek(out var waiter, out var lsn) && lsn <= _durableLsn)
        {
            _waiters.Dequeue();
            waiter.TrySetResult();
        }
    }

    /// <summary>Under <c>_flushGate</c>: fails every async waiter still queued.</summary>
    private void FailWaitersLocked(Func<Exception> error)
    {
        while (_waiters.TryDequeue(out var waiter, out _))
            waiter.TrySetException(error());
    }

    /// <summary>
    /// Under <c>_flushGate</c>, the end of a flush or a shipment: complete the covered waiters, fail
    /// the rest if the log is unwritable, and release the election and wake parked sync waiters.
    /// Async waiters do not re-elect themselves the way sync ones do, so when some are still above
    /// the watermark and there is no ship loop to serve them, the election is kept and the next
    /// flush runs on the pool, covering them and whatever was appended meanwhile.
    /// </summary>
    private void ReleaseFlusherLocked(Func<Exception>? error)
    {
        CompleteCoveredWaitersLocked();
        if (error is not null)
            FailWaitersLocked(error);
        if (_waiters.Count > 0 && _shipLoop is null)
            ThreadPool.UnsafeQueueUserWorkItem(static log => log.FollowUpFlush(), this, preferLocal: false);
        else
            _flusherActive = false;
        Monitor.PulseAll(_flushGate);
    }

    /// <summary>A flush for async waiters left uncovered by the last one. Holds the election <see cref="ReleaseFlusherLocked"/> kept.</summary>
    private void FollowUpFlush()
    {
        if (Unwritable() is { } error)
        {
            lock (_flushGate)
            {
                ReleaseFlusherLocked(error);
            }

            return;
        }

        FlushBatch();
    }

    /// <summary>Advances the durable watermark (never backwards) and wakes parked waiters.</summary>
    private void AdvanceDurable(ulong lsn, long length)
    {
        lock (_flushGate)
        {
            if (lsn > _durableLsn)
            {
                _durableLsn = lsn;
                _durableLength = length;
            }

            CompleteCoveredWaitersLocked();
            Monitor.PulseAll(_flushGate);
        }
    }

    /// <summary>
    /// Makes buffered appends visible to a reader opening the file directly — what
    /// <see cref="ReadFrom"/> does for its own read handle, exposed for the online backup, which
    /// walks the file bytes itself because it wants verbatim record payloads, not decoded records.
    /// </summary>
    internal void FlushBuffers()
    {
        lock (_lock)
        {
            if (!_disposed && _failure is null)
                _stream.Flush();
        }
    }

    /// <summary>
    /// Reads records in LSN order from <paramref name="firstLsn"/>, up to <see cref="DurableLsn"/>:
    /// a record beyond the policy's durability promise is never served, because every consumer of
    /// this enumeration forwards records somewhere a crash cannot untell them — a lagging applier's
    /// projection, a resume replay, a replica stream. The cap is re-read per record, so an
    /// enumeration racing the flusher simply stops at the promise as of that moment; the next
    /// catch-up pass sees further.
    /// </summary>
    public IEnumerable<CommitRecord> ReadFrom(ulong firstLsn) => Read(firstLsn, capAtDurable: true);

    /// <summary>
    /// Reads records with no durability cap — for in-process projections only, which the applier
    /// pipeline drives under the write lock: a projection rebuilt from the log at boot loses an
    /// un-durable record together with the log, so applying it early is crash-consistent, and
    /// capping here would starve a catching-up applier of the record whose commit is still parked
    /// in <see cref="WaitDurable"/>. Anything whose effects leave the process must use
    /// <see cref="ReadFrom"/>.
    /// </summary>
    internal IEnumerable<CommitRecord> ReadUncapped(ulong firstLsn) => Read(firstLsn, capAtDurable: false);

    private IEnumerable<CommitRecord> Read(ulong firstLsn, bool capAtDurable)
    {
        LogSegments.Manifest manifest;
        lock (_lock)
        {
            // A log whose compaction swap failed closed its file; nothing is buffered in it.
            if (_failure is null || _stream.CanWrite)
                _stream.Flush(); // Make buffered appends visible to the read handle.
            manifest = _manifest;

            // Records at or below the base are truncated even where their bytes are still on
            // disk: a crash between a compaction's two steps, or a rename that failed, leaves
            // them there, and the base is what says they are gone.
            firstLsn = Math.Max(firstLsn, _baseLsn + 1);
        }

        // The sealed segments first, each up to its cut. Every record in them is at or below the
        // head the log recovered with, so the durability cap never binds there.
        foreach (var segment in manifest.SealedSegments)
        {
            if (segment.Cut < firstLsn)
                continue;
            foreach (var record in ReadSealed(segment, firstLsn))
                yield return record;
            firstLsn = segment.Cut + 1;
        }

        using var reader = new FileStream(FilePath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        if (reader.Length < HeaderSize)
            yield break;
        var frame = new byte[FrameSize];

        // Seek, don't scan. This used to start at the header and read, CRC-check and decode every
        // record in the file, discarding the ones below firstLsn — so a reader asking for the
        // record after its cursor paid for the whole retained log to get it, and every incremental
        // consumer (a resume replay, a replica stream, an applier's catch-up, the cluster's event
        // and border pumps) re-read the log from byte zero on every batch. The index puts the
        // start within one stride of the record; Locate hops the rest by frame header alone.
        reader.Seek(Locate(reader, firstLsn, frame), SeekOrigin.Begin);
        while (reader.Position + FrameSize <= reader.Length)
        {
            reader.ReadExactly(frame);
            var length = BinaryPrimitives.ReadUInt32LittleEndian(frame);
            var expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(frame.AsSpan(4));
            if (length == 0 || length > MaxRecordBytes || reader.Position + length > reader.Length)
                yield break; // Torn tail; Recover() already truncated the durable file.
            var payload = new byte[length];
            reader.ReadExactly(payload);
            if (Crc32.Compute(payload) != expectedCrc)
                yield break;
            var record = LogRecordCodec.ReadPayload(payload, (int)(FrameSize + length));
            if (capAtDurable && record.Lsn > DurableLsn)
                yield break;
            if (record.Lsn >= firstLsn)
                yield return record;
            else
                Interlocked.Increment(ref _skippedFrames);
        }
    }

    /// <summary>
    /// The first LSN in <c>[fromLsn, toLsn]</c> whose record was committed at or after
    /// <paramref name="unixTimeMicros"/>, or null when none was. A binary search over the LSN
    /// range, each probe one seek and one record — so the cost is logarithmic in the range where a
    /// walk was linear in it, which matters because the caller is the truncation decision, which
    /// runs under the engine's write lock and asks this of exactly the records it is about to
    /// remove.
    /// <para>
    /// The search assumes commit timestamps do not decrease with LSN, which holds for commits
    /// stamped under one serialized write lock from one clock. A clock stepped backwards can break
    /// it locally; the consequence is a retention floor a few records off around the step, in a
    /// window the design already tolerates being approximate — never a wrong record.
    /// </para>
    /// </summary>
    internal ulong? FirstLsnAtOrAfter(long unixTimeMicros, ulong fromLsn, ulong toLsn)
    {
        if (fromLsn == 0 || fromLsn > toLsn)
            return null;
        LogSegments.Manifest manifest;
        lock (_lock)
        {
            if (_disposed)
                return null;
            if (_failure is null || _stream.CanWrite)
                _stream.Flush();
            manifest = _manifest;
        }

        using var reader = new FileStream(FilePath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        var sealedReaders = new Dictionary<string, FileStream>(StringComparer.Ordinal);
        try
        {
            return BinarySearchTimestamp(unixTimeMicros, fromLsn, toLsn, lsn => SegmentTimestamp(manifest, reader, sealedReaders, lsn));
        }
        finally
        {
            foreach (var sealedReader in sealedReaders.Values)
                sealedReader.Dispose();
        }
    }

    private static ulong? BinarySearchTimestamp(long unixTimeMicros, ulong fromLsn, ulong toLsn, Func<ulong, long?> timestampOf)
    {
        ulong? answer = null;
        var low = fromLsn;
        var high = toLsn;
        while (low <= high)
        {
            var mid = low + (high - low) / 2;
            var timestamp = timestampOf(mid);
            if (timestamp is { } micros && micros >= unixTimeMicros)
            {
                answer = mid;
                if (mid == low)
                    break;
                high = mid - 1;
            }
            else if (timestamp is null && mid == low)
            {
                // Nothing at or above here is readable; the answer, if any, was already found.
                break;
            }
            else if (timestamp is null)
            {
                high = mid - 1;
            }
            else
            {
                low = mid + 1;
            }
        }

        return answer;
    }

    /// <summary>The commit timestamp at <paramref name="lsn"/>, read from whichever segment holds it.</summary>
    private long? SegmentTimestamp(
        LogSegments.Manifest manifest, FileStream activeReader, Dictionary<string, FileStream> sealedReaders, ulong lsn)
    {
        var frame = new byte[FrameSize];
        foreach (var segment in manifest.SealedSegments)
        {
            if (segment.Cut < lsn)
                continue;
            if (!sealedReaders.TryGetValue(segment.File, out var sealedReader))
            {
                try
                {
                    sealedReader = new FileStream(System.IO.Path.Combine(_directory, segment.File), FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
                }
                catch (FileNotFoundException)
                {
                    return null;
                }

                sealedReaders[segment.File] = sealedReader;
            }

            return ReadTimestampAt(sealedReader, LocateSealed(sealedReader, segment, lsn, frame), lsn, frame);
        }

        return ReadTimestampAt(activeReader, Locate(activeReader, lsn, frame), lsn, frame);
    }

    /// <summary>
    /// The file offset of the first record whose LSN is at or after <paramref name="lsn"/> — or
    /// the end of the readable records when there is none. Consults the index for a verified
    /// starting point and hops frame headers from there; when the index cannot vouch for a
    /// position (nothing indexed yet, or a compaction moved the file under the entry) it hops from
    /// the header, which is exactly the old scan minus the decoding.
    /// </summary>
    private long Locate(FileStream reader, ulong lsn, byte[] frame)
    {
        bool indexed;
        ulong entryLsn;
        long entryOffset;
        lock (_lock)
        {
            indexed = _index.TryFloor(lsn, out entryLsn, out entryOffset);
        }

        var start = indexed && VerifyRecordAt(reader, entryOffset, entryLsn, frame) ? entryOffset : HeaderSize;
        return SkipBelow(reader, start, lsn, frame);
    }

    /// <summary><see cref="Locate"/> in a sealed segment, through that segment's own index.</summary>
    private long LocateSealed(FileStream reader, LogSegments.Sealed segment, ulong lsn, byte[] frame)
    {
        var index = SealedIndex(reader, segment, frame);
        var start = index.TryFloor(lsn, out var entryLsn, out var entryOffset) && VerifyRecordAt(reader, entryOffset, entryLsn, frame)
            ? entryOffset
            : HeaderSize;
        return SkipBelow(reader, start, lsn, frame);
    }

    /// <summary>
    /// A sealed segment's index, built by hopping its frame headers up to the cut on first use.
    /// Entries are verified on use (<see cref="VerifyRecordAt"/>), so the hop needs no CRC.
    /// </summary>
    private OffsetIndex SealedIndex(FileStream reader, LogSegments.Sealed segment, byte[] frame)
    {
        lock (_sealedIndexes)
        {
            if (_sealedIndexes.TryGetValue(segment.File, out var built))
                return built;
            var index = new OffsetIndex();
            Span<byte> head = stackalloc byte[LsnOffsetInPayload + sizeof(ulong)];
            var position = (long)HeaderSize;
            var length = reader.Length;
            while (position + FrameSize + head.Length <= length)
            {
                reader.Seek(position, SeekOrigin.Begin);
                reader.ReadExactly(frame);
                var payloadLength = BinaryPrimitives.ReadUInt32LittleEndian(frame);
                if (payloadLength < (uint)head.Length || payloadLength > MaxRecordBytes || position + FrameSize + payloadLength > length)
                    break;
                reader.ReadExactly(head);
                var lsn = BinaryPrimitives.ReadUInt64LittleEndian(head[LsnOffsetInPayload..]);
                if (lsn > segment.Cut)
                    break;
                index.Observe(lsn, position);
                position += FrameSize + payloadLength;
            }

            _sealedIndexes[segment.File] = index;
            return index;
        }
    }

    /// <summary>
    /// A sealed segment's records from <paramref name="firstLsn"/> up to its cut. A segment that a
    /// truncation deleted meanwhile reads as nothing: every record in it was at or below the new
    /// base, which no reader may ask for.
    /// </summary>
    private IEnumerable<CommitRecord> ReadSealed(LogSegments.Sealed segment, ulong firstLsn)
    {
        FileStream reader;
        try
        {
            reader = new FileStream(System.IO.Path.Combine(_directory, segment.File), FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        }
        catch (FileNotFoundException)
        {
            yield break;
        }

        using (reader)
        {
            var frame = new byte[FrameSize];
            reader.Seek(LocateSealed(reader, segment, firstLsn, frame), SeekOrigin.Begin);
            while (reader.Position + FrameSize <= reader.Length)
            {
                reader.ReadExactly(frame);
                var length = BinaryPrimitives.ReadUInt32LittleEndian(frame);
                var expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(frame.AsSpan(4));
                if (length == 0 || length > MaxRecordBytes || reader.Position + length > reader.Length)
                    yield break;
                var payload = new byte[length];
                reader.ReadExactly(payload);
                if (Crc32.Compute(payload) != expectedCrc)
                    yield break;
                var record = LogRecordCodec.ReadPayload(payload, (int)(FrameSize + length));
                if (record.Lsn > segment.Cut)
                    yield break; // Past the cut: a previous owner's unacknowledged writes, if anything.
                if (record.Lsn >= firstLsn)
                    yield return record;
                else
                    Interlocked.Increment(ref _skippedFrames);
            }
        }
    }

    /// <summary>
    /// Whether an intact record carrying <paramref name="lsn"/> begins at <paramref name="offset"/>
    /// of the file behind <paramref name="reader"/>. This is what makes trusting the index safe: an
    /// entry names a position in the file as it was when the entry was made, and a compaction
    /// between the lookup and the seek would leave it naming a position in a different file. A
    /// CRC-valid frame carrying the expected LSN at the expected offset is not something a
    /// different file produces.
    /// </summary>
    private static bool VerifyRecordAt(FileStream reader, long offset, ulong lsn, byte[] frame)
    {
        if (offset < HeaderSize || offset + FrameSize > reader.Length)
            return false;
        reader.Seek(offset, SeekOrigin.Begin);
        reader.ReadExactly(frame);
        var length = BinaryPrimitives.ReadUInt32LittleEndian(frame);
        var expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(frame.AsSpan(4));
        if (length < LsnOffsetInPayload + sizeof(ulong) || length > MaxRecordBytes || reader.Position + length > reader.Length)
            return false;
        var payload = new byte[length];
        reader.ReadExactly(payload);
        return Crc32.Compute(payload) == expectedCrc
            && BinaryPrimitives.ReadUInt64LittleEndian(payload.AsSpan(LsnOffsetInPayload)) == lsn;
    }

    /// <summary>
    /// From a record boundary at <paramref name="start"/>, the offset of the first record whose LSN
    /// is at or after <paramref name="lsn"/>. Reads each frame's length and its payload's LSN and
    /// nothing else — no CRC, no decode, no allocation — because these are records the caller has
    /// already decided it does not want. Stops at anything that is not a well-formed frame; the
    /// caller's own loop applies the torn-tail rules from there.
    /// </summary>
    private long SkipBelow(FileStream reader, long start, ulong lsn, byte[] frame)
    {
        Span<byte> head = stackalloc byte[LsnOffsetInPayload + sizeof(ulong)];
        var position = start;
        var length = reader.Length;
        while (position + FrameSize + head.Length <= length)
        {
            reader.Seek(position, SeekOrigin.Begin);
            reader.ReadExactly(frame);
            var payloadLength = BinaryPrimitives.ReadUInt32LittleEndian(frame);
            if (payloadLength < (uint)head.Length || payloadLength > MaxRecordBytes || position + FrameSize + payloadLength > length)
                return position;
            reader.ReadExactly(head);
            if (BinaryPrimitives.ReadUInt64LittleEndian(head[LsnOffsetInPayload..]) >= lsn)
                return position;
            position += FrameSize + payloadLength;
            Interlocked.Increment(ref _skippedFrames);
        }

        return position;
    }

    /// <summary>
    /// The commit timestamp of the record at <paramref name="lsn"/>, or null when no intact record
    /// with that LSN is readable. One seek and one record.
    /// </summary>
    private static long? ReadTimestampAt(FileStream reader, long offset, ulong lsn, byte[] frame)
    {
        if (offset + FrameSize > reader.Length)
            return null;
        reader.Seek(offset, SeekOrigin.Begin);
        reader.ReadExactly(frame);
        var length = BinaryPrimitives.ReadUInt32LittleEndian(frame);
        var expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(frame.AsSpan(4));
        if (length < TimestampOffsetInPayload + sizeof(long) || length > MaxRecordBytes || reader.Position + length > reader.Length)
            return null;
        var payload = new byte[length];
        reader.ReadExactly(payload);
        if (Crc32.Compute(payload) != expectedCrc)
            return null;
        if (BinaryPrimitives.ReadUInt64LittleEndian(payload.AsSpan(LsnOffsetInPayload)) != lsn)
            return null;
        return BinaryPrimitives.ReadInt64LittleEndian(payload.AsSpan(TimestampOffsetInPayload));
    }

    // The payload's fixed prefix, identical in every record format version: u16 format, u64 LSN,
    // i64 commit timestamp. LogFileFormat.WalkRecords reads the LSN at the same offset.
    private const int LsnOffsetInPayload = sizeof(ushort);
    private const int TimestampOffsetInPayload = LsnOffsetInPayload + sizeof(ulong);

    /// <summary>
    /// The sparse LSN→offset index over the log file. Entries are one stride of file bytes apart,
    /// in LSN order (which is file order: an append assigns the next LSN and writes at the end).
    /// Sparse because a dense index costs sixteen bytes per record for the whole retained log,
    /// and the reach it buys over a stride is one stride of frame-header hops.
    /// </summary>
    private sealed class OffsetIndex
    {
        private readonly List<ulong> _lsns = [];
        private readonly List<long> _offsets = [];
        private long _lastOffset = -1;

        public int Count => _lsns.Count;

        public void Clear()
        {
            _lsns.Clear();
            _offsets.Clear();
            _lastOffset = -1;
        }

        /// <summary>Notes that the record at <paramref name="lsn"/> begins at <paramref name="offset"/>; keeps it if a stride has passed.</summary>
        public void Observe(ulong lsn, long offset)
        {
            if (_lsns.Count != 0 && offset - _lastOffset < IndexStrideBytes)
                return;
            _lsns.Add(lsn);
            _offsets.Add(offset);
            _lastOffset = offset;
        }

        /// <summary>The entry with the greatest LSN at or below <paramref name="lsn"/>, if any.</summary>
        public bool TryFloor(ulong lsn, out ulong entryLsn, out long offset)
        {
            var low = 0;
            var high = _lsns.Count - 1;
            var found = -1;
            while (low <= high)
            {
                var mid = low + (high - low) / 2;
                if (_lsns[mid] <= lsn)
                {
                    found = mid;
                    low = mid + 1;
                }
                else
                {
                    high = mid - 1;
                }
            }

            if (found < 0)
            {
                entryLsn = 0;
                offset = 0;
                return false;
            }

            entryLsn = _lsns[found];
            offset = _offsets[found];
            return true;
        }

        /// <summary>
        /// Reflects a compaction that removed every record at or below <paramref name="removedThrough"/>
        /// and with them <paramref name="removedBytes"/> of file ahead of the survivors.
        /// </summary>
        public void Rebase(ulong removedThrough, long removedBytes)
        {
            var survivors = 0;
            while (survivors < _lsns.Count && _lsns[survivors] <= removedThrough)
                survivors++;
            _lsns.RemoveRange(0, survivors);
            _offsets.RemoveRange(0, survivors);
            for (var i = 0; i < _offsets.Count; i++)
                _offsets[i] -= removedBytes;
            _lastOffset = _offsets.Count == 0 ? -1 : _offsets[^1];
        }
    }

    public void Dispose()
    {
        // A shipped log's tail is shipped while the log is still whole.
        if (_shipper is not null)
            ShipTail();

        // Then the loop stops, after the shipment in flight; a waiter that came in after the tail
        // shipped is failed below with the closed error, as a parked sync waiter is.
        StopShipLoop();

        ulong head = 0;
        long length = 0;
        var flushed = false;
        lock (_fsyncLock)
        {
            lock (_lock)
            {
                if (_disposed)
                    return;
                _disposed = true;
                _flushTimer?.Dispose();
                _flushTimer = null;
                if (_failure is null && _shipper is null)
                {
                    _stream.Flush(flushToDisk: true);
                    head = _headLsn;
                    length = _stream.Length;
                    flushed = true;
                }

                _flushHandle.Dispose();
                _stream.Dispose();
                _lockFile.Dispose();
            }
        }

        if (flushed)
            AdvanceDurable(head, length);

        // A poisoned close still wakes parked waiters, whose unwritable check fails them; async
        // waiters the close did not cover are failed with the same error.
        var unwritable = Unwritable();
        lock (_flushGate)
        {
            if (unwritable is not null)
                FailWaitersLocked(unwritable);
            Monitor.PulseAll(_flushGate);
        }
    }

    private void RollBackPartialAppend(long previousLength)
    {
        try
        {
            _stream.SetLength(previousLength);
            _stream.Flush(flushToDisk: true);
        }
        catch (Exception rollbackFailure)
        {
            // The partial record could not be removed; appending after it would risk making an
            // aborted transaction's record durable. Poison the log so every subsequent append
            // fails loudly; recovery at next open truncates the torn tail. Parked durability
            // waiters need no wake here: waiters only park behind an active flusher, and its
            // completion wakes them into the unwritable check.
            _failure = rollbackFailure;
            LogMessages.AppendRollbackFailed(_logger, FilePath, rollbackFailure);
        }
    }

    private void Recover()
    {
        _index.Clear();
        if (_stream.Length < HeaderSize)
        {
            _stream.SetLength(0);
            Span<byte> header = stackalloc byte[HeaderSize];
            BinaryPrimitives.WriteUInt32LittleEndian(header, Magic);
            BinaryPrimitives.WriteUInt16LittleEndian(header[4..], FileFormatVersion);
            BinaryPrimitives.WriteUInt16LittleEndian(header[6..], 0);
            _stream.Write(header);
            _stream.Flush(flushToDisk: true);

            // A new term's first segment continues the log behind it: same epoch, same base, and
            // LSNs carry on from the last cut.
            if (_manifest.SealedSegments.Count > 0)
            {
                EpochId = ReadOrMintEpoch();
                _baseLsn = ReadBaseLsn();
                _headLsn = Math.Max(_baseLsn, _manifest.LastCut);
                return;
            }

            // A fresh log file is a fresh incarnation: any epoch or truncation base left behind by
            // a deleted log must not survive it, or an old resume cursor would count against the
            // wrong history.
            // The base sidecar goes first so the epoch write's directory fsync also makes the
            // deletion — and the new log file's own directory entry — durable.
            if (File.Exists(BaseFilePath))
                File.Delete(BaseFilePath);
            EpochId = MintEpoch();
            _baseLsn = 0;
            return;
        }

        EpochId = ReadOrMintEpoch();
        _baseLsn = ReadBaseLsn();
        _headLsn = Math.Max(_baseLsn, _manifest.LastCut);

        Span<byte> fileHeader = stackalloc byte[HeaderSize];
        _stream.Seek(0, SeekOrigin.Begin);
        _stream.ReadExactly(fileHeader);
        if (BinaryPrimitives.ReadUInt32LittleEndian(fileHeader) != Magic)
            throw new InvalidDataException($"'{FilePath}' is not a MelangeDB commit log.");
        var version = BinaryPrimitives.ReadUInt16LittleEndian(fileHeader[4..]);
        if (version != FileFormatVersion)
            throw new InvalidDataException($"'{FilePath}' has log format version {version}; this build reads version {FileFormatVersion}.");

        long intactEnd = HeaderSize;
        Span<byte> frame = stackalloc byte[FrameSize];
        var length = _stream.Length;
        while (true)
        {
            var position = intactEnd;
            if (position == length)
                break;
            if (position + FrameSize > length)
            {
                TruncateTornOrThrow(position, "torn frame header");
                break;
            }

            _stream.Seek(position, SeekOrigin.Begin);
            _stream.ReadExactly(frame);
            var payloadLength = BinaryPrimitives.ReadUInt32LittleEndian(frame);
            var expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(frame[4..]);
            if (payloadLength == 0)
            {
                // A record payload is never empty, and a zero-filled torn tail would otherwise
                // pass the CRC check: CRC32 of zero bytes is zero, exactly what the zeroed frame
                // declares.
                TruncateTornOrThrow(position, "zero-length record in torn tail");
                break;
            }

            if (payloadLength > MaxRecordBytes || position + FrameSize + payloadLength > length)
            {
                TruncateTornOrThrow(position, "record extends past end of file");
                break;
            }

            var payload = new byte[payloadLength];
            _stream.ReadExactly(payload);
            if (Crc32.Compute(payload) != expectedCrc)
            {
                TruncateTornOrThrow(position, position + FrameSize + payloadLength == length
                    ? "CRC mismatch on trailing record"
                    : "CRC mismatch inside the unflushed tail");
                break;
            }

            var record = LogRecordCodec.ReadPayload(payload, (int)(FrameSize + payloadLength));

            // Max, not assignment: a crash between writing the base sidecar and swapping the
            // compacted file can leave already-truncated records on disk below the base.
            _headLsn = Math.Max(_headLsn, record.Lsn);
            _index.Observe(record.Lsn, position);
            intactEnd = position + FrameSize + payloadLength;
        }
    }

    /// <summary>
    /// Decides what an invalid record means. Records are sequential, so the record at the tear —
    /// were it intact — is the one after the last intact LSN. If the durable floor (the newest
    /// snapshot's LSN, and a snapshot forces the log durable through its LSN before the file is
    /// written) covers that LSN, the record provably survived an fsync and this is damaged
    /// committed history: fatal, restore from backup. Above the floor it is a torn tail — under
    /// buffered group commit a crash's tail can span several records, and the OS's writeback order
    /// means intact-looking records can sit <em>beyond</em> the tear; every one of them belongs to
    /// a commit whose caller never got an acknowledgment, so truncating them all is the correct
    /// (and loudly logged) recovery. The residual risk is deliberate: damage to a not-yet-floored
    /// record is indistinguishable from a tear and truncates with it — the floor lags by at most
    /// one snapshot interval, and tightening it further would mean fsyncing a watermark on every
    /// flush, which is the cost group commit exists to remove.
    /// </summary>
    private void TruncateTornOrThrow(long position, string reason)
    {
        var tornLsn = Math.Max(_headLsn, _baseLsn) + 1;
        if (tornLsn <= _durableFloor)
        {
            throw new InvalidDataException(
                $"'{FilePath}': {reason} at offset {position}, but LSN {tornLsn} was durable — the " +
                $"snapshot at LSN {_durableFloor} proves it. The log is corrupt beyond a torn tail; " +
                "restore from backup.");
        }

        TruncateTorn(position, reason);
    }

    /// <summary>
    /// Removes every record at or below <paramref name="upToLsn"/> — log compaction's physical
    /// half. The caller (the engine's snapshot path) is responsible for the floors: a snapshot
    /// must cover the removed range, and no applier, live event subscriber, or resume-retention
    /// window may still need it. Atomic against a crash: the compacted file is fully written and
    /// flushed before it replaces the live one, and the base sidecar is written first, so a crash
    /// at any point leaves either the old log or a consistent truncated one. The rewrite is also a
    /// full fsync of every surviving record, so the durable watermark advances to the head behind
    /// it — a compaction can complete parked durability waiters.
    /// </summary>
    internal void TruncateBefore(ulong upToLsn)
    {
        lock (_truncateLock)
        {
            if (_shipper is null)
            {
                CompactThrough(upToLsn);
                return;
            }

            // Never past what the storage holds: a record removed here before it was shipped would
            // be in neither copy.
            CompactThrough(Math.Min(upToLsn, FsyncedLsn));
            try
            {
                _shipper.Truncate(BaseLsn);
            }
            catch (Exception failure) when (failure is IOException or InvalidOperationException)
            {
                // The storage keeps more than it needs; the next truncation drops it.
                LogMessages.ShippedTruncationFailed(_logger, FilePath, BaseLsn, failure);
            }
        }
    }

    /// <summary>The local half of <see cref="TruncateBefore"/>. Call under <c>_truncateLock</c>.</summary>
    private void CompactThrough(ulong upToLsn)
    {
        // Sealed segments go whole: below the cut they never change, so there is nothing to
        // copy, only files to forget. A truncation that ends inside them moves the base and
        // stops; the live segment is rewritten only when the truncation reaches into it.
        if (!DropSealedSegments(ref upToLsn))
            return;

        // Phase one, under the append lock only long enough to read the decision's inputs:
        // what to remove, and how much of the file is already there to be copied.
        long copiedThrough;
        ulong baseAtStart;
        lock (_lock)
        {
            if (_disposed || _failure is not null)
                return;
            upToLsn = Math.Min(upToLsn, _headLsn);
            if (upToLsn <= _baseLsn)
                return;
            _stream.Flush();
            copiedThrough = _stream.Length;
            baseAtStart = _baseLsn;
        }

        // Phase two, with no lock held: find where the survivors begin and copy them as bytes.
        // This used to decode every record in the file — removed and surviving alike — to
        // learn its LSN, and did so holding the append lock and the fsync lock, so every
        // snapshot froze the engine for as long as it took to rewrite the whole retained log.
        // The index puts the first survivor within a stride; the survivors need no decoding
        // to be copied; and appends that land during the copy are picked up in phase three.
        var tempPath = FilePath + ".compact";
        var frame = new byte[FrameSize];
        var reader = new FileStream(FilePath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        var compact = new FileStream(tempPath, FileMode.Create, FileAccess.Write, FileShare.None);
        long firstSurviving;
        try
        {
            firstSurviving = Math.Min(Locate(reader, upToLsn + 1, frame), copiedThrough);

            Span<byte> header = stackalloc byte[HeaderSize];
            BinaryPrimitives.WriteUInt32LittleEndian(header, Magic);
            BinaryPrimitives.WriteUInt16LittleEndian(header[4..], FileFormatVersion);
            BinaryPrimitives.WriteUInt16LittleEndian(header[6..], 0);
            compact.Write(header);
            CopyRange(reader, firstSurviving, copiedThrough, compact);
        }
        catch
        {
            reader.Dispose();
            compact.Dispose();
            File.Delete(tempPath);
            throw;
        }

        BetweenCompactionPhases?.Invoke();

        // Phase three, under both locks: the tail appended meanwhile, the fsync, the swap.
        // Only this part stalls an append, and it is proportional to what arrived during the
        // copy, not to the log.
        ulong head;
        long newLength;
        SwapOutcome outcome;
        lock (_fsyncLock)
        {
            lock (_lock)
            {
                // A poisoned log rolled its file back to the durable length, possibly below
                // what was copied; a concurrent base change means another truncation won the
                // race. Either way this compaction describes a file that no longer exists.
                if (_disposed || _failure is not null || _baseLsn != baseAtStart || _stream.Length < copiedThrough)
                {
                    reader.Dispose();
                    compact.Dispose();
                    File.Delete(tempPath);
                    return;
                }

                _stream.Flush();
                try
                {
                    CopyRange(reader, copiedThrough, _stream.Length, compact);
                    compact.Flush(flushToDisk: true);
                }
                finally
                {
                    reader.Dispose();
                    compact.Dispose();
                }

                WriteBaseLsn(upToLsn);
                outcome = SwapInCompactedFile(tempPath, upToLsn, firstSurviving);
                head = _headLsn;
                newLength = outcome == SwapOutcome.Swapped ? _stream.Length : 0;

                // A shipped log's rewrite makes nothing durable; it only moves the bytes
                // still to be shipped. Under _fsyncLock, so no ship reads the old offset.
                if (_shipper is not null && outcome == SwapOutcome.Swapped)
                {
                    lock (_flushGate)
                    {
                        _durableLength -= firstSurviving - HeaderSize;
                    }
                }
            }
        }

        if (outcome == SwapOutcome.Swapped)
        {
            if (_shipper is null)
                AdvanceDurable(head, newLength);
        }
        else if (outcome == SwapOutcome.Poisoned)
        {
            // Parked durability waiters wake to find the log failed, as after a failed fsync.
            var unwritable = Unwritable();
            lock (_flushGate)
            {
                if (unwritable is not null)
                    FailWaitersLocked(unwritable);
                Monitor.PulseAll(_flushGate);
            }
        }
    }

    private enum SwapOutcome
    {
        Swapped,
        KeptOldFile,
        Poisoned,
    }

    /// <summary>
    /// Renames the compacted file over the log and reopens it: the compaction's last step. Call
    /// under both locks, with the compacted file flushed and the base sidecar already written.
    /// </summary>
    private SwapOutcome SwapInCompactedFile(string tempPath, ulong upToLsn, long firstSurviving)
    {
        _flushHandle.Dispose();
        _stream.Dispose();
        try
        {
            // Durable, not merely atomic: appends acknowledged after this point land in the new
            // file, and a rename that power loss reverts would orphan them.
            SwapFaultInjection?.Invoke();
            DurableFile.Replace(tempPath, FilePath);
        }
        catch (Exception failure) when (File.Exists(tempPath))
        {
            // The rename did not happen. Where Windows cannot rename with POSIX semantics (FAT),
            // any other handle open on the log refuses a replace, and the log's own readers open
            // one each, so this is a race with a read, not a failing disk.
            return KeepOldFileAfterFailedSwap(tempPath, upToLsn, failure) ? SwapOutcome.KeptOldFile : SwapOutcome.Poisoned;
        }
        catch (Exception failure)
        {
            // The compacted file is in place but its rename may not be durable. Power loss could
            // bring the old file back, without the appends acknowledged into the new one, so the
            // log must stop acknowledging.
            PoisonAfterFailedSwap(failure);
            return SwapOutcome.Poisoned;
        }

        try
        {
            ReopenStream();
        }
        catch (Exception failure)
        {
            PoisonAfterFailedSwap(failure);
            return SwapOutcome.Poisoned;
        }

        _baseLsn = upToLsn;
        _index.Rebase(upToLsn, firstSurviving - HeaderSize);
        return SwapOutcome.Swapped;
    }

    private void ReopenStream()
    {
        _stream = new FileStream(FilePath, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite | FileShare.Delete);
        _stream.Seek(0, SeekOrigin.End);
        _flushHandle = OpenFlushHandle();
    }

    /// <summary>
    /// The compaction's rename failed and the old file is still the log. The base sidecar already
    /// says <paramref name="upToLsn"/>, which is the state a crash between the two steps leaves,
    /// and recovery and reads already treat it as truncated. So the truncation stands: the base
    /// moves, the old file is reopened with its index unchanged, and its records at or below the
    /// base wait for the next compaction to remove them. Call under both locks.
    /// </summary>
    private bool KeepOldFileAfterFailedSwap(string tempPath, ulong upToLsn, Exception failure)
    {
        try
        {
            File.Delete(tempPath);
        }
        catch (IOException)
        {
            // Litter: the next compaction creates the temp file over it.
        }

        try
        {
            ReopenStream();
        }
        catch (Exception reopenFailure)
        {
            PoisonAfterFailedSwap(new AggregateException(failure, reopenFailure));
            return false;
        }

        _baseLsn = upToLsn;
        Interlocked.Increment(ref _failedSwaps);
        LogMessages.CompactionSwapFailed(_logger, FilePath, upToLsn, failure);
        return true;
    }

    /// <summary>
    /// The compaction closed the log's file and could not give it a working one back. Poison the
    /// log: appends are refused until restart, and recovery at the next open reads whichever file
    /// is in place against the base sidecar, which is consistent with either. Call under both
    /// locks; the caller wakes parked durability waiters once it has released them.
    /// </summary>
    private void PoisonAfterFailedSwap(Exception failure)
    {
        _failure = failure;
        LogMessages.CompactionSwapPoisoned(_logger, FilePath, failure);
    }

    /// <summary>
    /// The sealed half of <see cref="TruncateBefore"/>: moves the base up to the truncation point
    /// or the last cut, whichever is lower, then drops every sealed segment wholly at or below the
    /// truncation point. The base is written first, so a crash between the steps leaves a manifest
    /// naming segments whose records all sit below the base, which reads skip and the next
    /// truncation removes. Returns whether the truncation still reaches into the live segment.
    /// </summary>
    private bool DropSealedSegments(ref ulong upToLsn)
    {
        LogSegments.Manifest manifest;
        lock (_lock)
        {
            if (_disposed || _failure is not null)
                return false;
            upToLsn = Math.Min(upToLsn, _headLsn);
            if (upToLsn <= _baseLsn)
                return false;
            manifest = _manifest;
            if (manifest.SealedSegments.Count == 0)
                return true;
            var sealedBase = Math.Min(upToLsn, manifest.LastCut);
            if (sealedBase > _baseLsn)
            {
                WriteBaseLsn(sealedBase);
                _baseLsn = sealedBase;
            }
        }

        var limit = upToLsn;
        var dropped = manifest.SealedSegments.Where(segment => segment.Cut <= limit).ToList();
        if (dropped.Count > 0)
        {
            var kept = new LogSegments.Manifest([.. manifest.SealedSegments.Where(segment => segment.Cut > limit)], manifest.ActiveSegment);
            LogSegments.Save(_directory, kept);
            lock (_lock)
            {
                _manifest = kept;
            }

            foreach (var segment in dropped)
            {
                lock (_sealedIndexes)
                {
                    _sealedIndexes.Remove(segment.File);
                }

                try
                {
                    File.Delete(System.IO.Path.Combine(_directory, segment.File));
                }
                catch (IOException)
                {
                    // Out of the manifest is out of the log; the file is litter, not history.
                }
            }
        }

        return upToLsn > manifest.LastCut;
    }

    /// <summary>Copies <c>[start, end)</c> of <paramref name="from"/> onto the end of <paramref name="to"/>, as bytes.</summary>
    private static void CopyRange(FileStream from, long start, long end, FileStream to)
    {
        if (end <= start)
            return;
        from.Seek(start, SeekOrigin.Begin);
        var buffer = new byte[(int)Math.Min(end - start, 1024 * 1024)];
        var remaining = end - start;
        while (remaining > 0)
        {
            var read = from.Read(buffer, 0, (int)Math.Min(buffer.Length, remaining));
            if (read <= 0)
                throw new EndOfStreamException($"'{from.Name}' ended {remaining} bytes before the range a compaction was copying.");
            to.Write(buffer, 0, read);
            remaining -= read;
        }
    }

    private ulong ReadBaseLsn()
    {
        if (!File.Exists(BaseFilePath))
            return 0;
        var bytes = File.ReadAllBytes(BaseFilePath);
        return bytes.Length == 8 ? BinaryPrimitives.ReadUInt64LittleEndian(bytes) : 0;
    }

    private void WriteBaseLsn(ulong baseLsn)
    {
        var bytes = new byte[8];
        BinaryPrimitives.WriteUInt64LittleEndian(bytes, baseLsn);
        DurableFile.WriteAllBytes(BaseFilePath, bytes);
    }

    private Guid MintEpoch()
    {
        var epoch = Guid.NewGuid();
        DurableFile.WriteAllBytes(EpochFilePath, epoch.ToByteArray());
        return epoch;
    }

    private Guid ReadOrMintEpoch()
    {
        if (File.Exists(EpochFilePath))
        {
            var bytes = File.ReadAllBytes(EpochFilePath);
            if (bytes.Length == 16)
                return new Guid(bytes);
        }

        return MintEpoch();
    }

    private void TruncateTorn(long intactEnd, string reason)
    {
        LogMessages.TornRecordTruncated(_logger, FilePath, _stream.Length - intactEnd, reason, _headLsn);
        _stream.SetLength(intactEnd);
        _stream.Flush(flushToDisk: true);
    }

    private void EnsureFlushTimer()
    {
        var interval = TimeSpan.FromMilliseconds(_options.FsyncIntervalMs);
        _flushTimer ??= new Timer(_ => FlushTimerTick(), null, interval, interval);
    }

    /// <summary>
    /// One interval flush, shaped like <see cref="FlushBatch"/>: capture the buffered head under the
    /// append lock, then fsync through the flush handle with that lock <em>free</em>. Holding it
    /// across the fsync put the disk back on the commit path this policy exists to keep it off —
    /// every append landing during a flush waited the flush out under the engine's write lock, and
    /// a flush slower than the interval queued the next tick behind it, so a slow disk held the
    /// lock almost continuously. <c>_fsyncLock</c> alone still serializes this against a stream
    /// swap or disposal. A tick with nothing appended since the last flush does no fsync at all,
    /// and a tick that finds the previous one still flushing skips: the timer does not wait for its
    /// callbacks, so on a disk slower than the interval queued ticks would otherwise park one pool
    /// thread each, without bound. The next tick after the slow one covers what it missed.
    /// </summary>
    private void FlushTimerTick()
    {
        if (Interlocked.Exchange(ref _intervalFlushActive, 1) == 1)
            return;
        try
        {
            FlushInterval();
        }
        finally
        {
            Volatile.Write(ref _intervalFlushActive, 0);
        }
    }

    private void FlushInterval()
    {
        if (_shipper is not null)
        {
            ShipInterval();
            return;
        }

        ulong head;
        long length;
        double elapsed;
        lock (_fsyncLock)
        {
            SafeFileHandle handle;
            lock (_lock)
            {
                if (_flushTimer is null || _disposed || _failure is not null)
                    return;
                if (_options.FsyncPolicy != FsyncPolicy.Interval)
                    return;
                head = _headLsn;
                length = _stream.Length;
                handle = _flushHandle;
            }

            lock (_flushGate)
            {
                if (head <= _durableLsn)
                    return;
            }

            var started = Stopwatch.GetTimestamp();
            FlushFaultInjection?.Invoke();
            RandomAccess.FlushToDisk(handle);
            elapsed = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
        }

        _telemetry?.RecordFsyncDuration(elapsed);
        AdvanceDurable(head, length);
    }

    /// <summary>The interval tick for a shipped log: whatever built up goes in one shipment.</summary>
    private void ShipInterval()
    {
        ulong head;
        lock (_lock)
        {
            if (_flushTimer is null || _disposed || _failure is not null || _options.FsyncPolicy != FsyncPolicy.Interval)
                return;
            head = _headLsn;
        }

        lock (_flushGate)
        {
            // A commit already waiting for its shipment covers this tick too.
            if (_flusherActive || head <= _durableLsn)
                return;
            _flusherActive = true;
        }

        ShipBatch();
    }

    private static class LogMessages
    {
        private static readonly Action<ILogger, string, Exception?> ShipFailedMessage =
            LoggerMessage.Define<string>(
                LogLevel.Critical,
                new EventId(1018, "ShardLogShipFailed"),
                "Commit log '{Path}': the shard storage did not accept appended records, so their outcome is unknown and the log " +
                "rejects further appends. Another owner took the shard, or the storage did not answer within the deadline.");

        public static void ShipFailed(ILogger logger, string path, Exception failure) =>
            ShipFailedMessage(logger, path, failure);

        private static readonly Action<ILogger, string, ulong, Exception?> ShippedTruncationFailedMessage =
            LoggerMessage.Define<string, ulong>(
                LogLevel.Warning,
                new EventId(1019, "ShardStorageTruncationFailed"),
                "Commit log '{Path}': the shard storage could not drop records through LSN {Lsn}; it keeps them until a later truncation.");

        public static void ShippedTruncationFailed(ILogger logger, string path, ulong lsn, Exception failure) =>
            ShippedTruncationFailedMessage(logger, path, lsn, failure);

        private static readonly Action<ILogger, string, long, string, ulong, Exception?> TornRecordTruncatedMessage =
            LoggerMessage.Define<string, long, string, ulong>(
                LogLevel.Warning,
                new EventId(1001, "TornRecordTruncated"),
                "Commit log '{Path}': truncated {Bytes} torn trailing bytes ({Reason}); recovered to LSN {Lsn}.");

        public static void TornRecordTruncated(ILogger logger, string path, long bytes, string reason, ulong lsn) =>
            TornRecordTruncatedMessage(logger, path, bytes, reason, lsn, null);

        private static readonly Action<ILogger, string, Exception?> AppendRollbackFailedMessage =
            LoggerMessage.Define<string>(
                LogLevel.Critical,
                new EventId(1002, "AppendRollbackFailed"),
                "Commit log '{Path}': a failed append could not be rolled back; the log is now failed and rejects further appends until restart.");

        public static void AppendRollbackFailed(ILogger logger, string path, Exception failure) =>
            AppendRollbackFailedMessage(logger, path, failure);

        private static readonly Action<ILogger, string, Exception?> GroupFlushFailedMessage =
            LoggerMessage.Define<string>(
                LogLevel.Critical,
                new EventId(1007, "GroupFlushFailed"),
                "Commit log '{Path}': a group fsync failed; every commit it covered is failed and rolled back, and the log rejects further appends until restart.");

        public static void GroupFlushFailed(ILogger logger, string path, Exception failure) =>
            GroupFlushFailedMessage(logger, path, failure);

        private static readonly Action<ILogger, string, ulong, Exception?> CompactionSwapFailedMessage =
            LoggerMessage.Define<string, ulong>(
                LogLevel.Warning,
                new EventId(1016, "CompactionSwapFailed"),
                "Commit log '{Path}': the compacted file could not replace the log, so the log keeps its old file; records through LSN {Lsn} are truncated but stay on disk until the next compaction.");

        public static void CompactionSwapFailed(ILogger logger, string path, ulong lsn, Exception failure) =>
            CompactionSwapFailedMessage(logger, path, lsn, failure);

        private static readonly Action<ILogger, string, Exception?> CompactionSwapPoisonedMessage =
            LoggerMessage.Define<string>(
                LogLevel.Critical,
                new EventId(1017, "CompactionSwapPoisoned"),
                "Commit log '{Path}': a compaction closed the log's file and could not reopen it, or could not make its rename durable; the log rejects further appends until restart.");

        public static void CompactionSwapPoisoned(ILogger logger, string path, Exception failure) =>
            CompactionSwapPoisonedMessage(logger, path, failure);
    }
}
