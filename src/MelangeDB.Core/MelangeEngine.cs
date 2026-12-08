using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace MelangeDB.Core;

/// <summary>
/// The phase-01 composition root and dispatcher: opens the commit log, rebuilds projections and
/// AutoInc sequences from it, and invokes reducers. One invocation is one transaction — the
/// reducer mutates through the overlay, and a single atomic log append is the commit point.
/// Return means commit; throw means abort with zero trace. Phase 02's host integration wraps this
/// behind <c>AddMelangeDb</c>.
/// </summary>
public sealed partial class MelangeEngine : IDisposable
{
    private readonly MelangeDbOptions _options;
    private readonly TimeProvider _time;
    private readonly IReducerRandomProvider _randomProvider;
    private readonly ILogger _logger;
    private readonly FileCommitLog _log;

    /// <summary>
    /// The shard storage this engine's directory is opened through (road-to-0.6 phase 39); null for
    /// every engine that is not a cluster shard. See <see cref="IShardStore"/>.
    /// </summary>
    private readonly IShardStore? _shardStore;

    private readonly AutoIncSequencer _sequencer;
    private readonly ShapeResolution _shapes;

    /// <summary>Tables whose rows live only in Postgres; see <see cref="WithoutArchiveOps"/>.</summary>
    private readonly HashSet<TableId> _archiveTables;
    private readonly EngineTelemetry? _telemetry;
    private readonly Lock _writeLock = new();
    private readonly ThreadLocal<bool> _inReducer = new();
    private readonly List<ICommitObserver> _commitObservers = [];
    // Copy-on-write: guards are added under the write lock, and the acknowledgement re-check reads
    // the array outside it.
    private ICommitGuard[] _commitGuards = [];
    private readonly List<(string Name, Func<ulong?> Provider)> _truncationFloors = [];
    private readonly List<TruncationPin> _truncationPins = [];

    // The floor a compaction in flight will leave the log at, or zero: set under the write lock
    // when the truncation is decided, cleared under it when the compaction has landed. A pin taken
    // in between pins here rather than at the base the compaction is about to move.
    private ulong _truncatingTo;

    /// <summary>The last truncation decision's floors; null until one has been made. See <see cref="TruncationFloors"/>.</summary>
    private TruncationFloorReport? _floorReport;
    private TableAccessGuard? _tableGuard;
    private readonly IDisposable? _storeLifetime;
    // Null when the configured hot store does not offer pinned reads. Snapshot-isolated reducers
    // then run serialized instead — see ReadViewOrFallback, which says so once and loudly.
    private IReadViewSource? _readViewSource;
    private int _snapshotUnavailableReported;
    private long _commitsSinceSnapshot;
    private long _bytesSinceSnapshot;

    /// <summary>Set to 1 while a snapshot is writing, so two never race on the same temporary file.</summary>
    private int _snapshotWriting;

    /// <summary>
    /// A snapshot captured by an automatic trigger under the write lock, waiting for the committing
    /// thread to release the lock and write it.
    /// </summary>
    private PendingSnapshot? _deferredSnapshot;
    private Timestamp? _tailTimestamp;
    private bool _disposed;

    /// <summary>Set by <see cref="Drain"/>; read and written only under <see cref="_writeLock"/>.</summary>
    private bool _closed;
    private Exception? _projectionFailure;

    /// <summary>Cumulative Stopwatch ticks of write-lock work; see <see cref="WriteLockBusyTicks"/>.</summary>
    private long _writeLockBusyTicks;

    /// <summary>Transaction attempts so far; <see cref="ReducerRandomSeed.Sequence"/>. Snapshot bodies take one outside the lock.</summary>
    private long _randomSequence;

    public MelangeEngine(
        MelangeDbOptions options,
        SchemaRegistry schema,
        ILoggerFactory? loggerFactory = null,
        TimeProvider? timeProvider = null,
        IHotStoreProvider? hotStoreProvider = null,
        ushort originator = 0,
        IReducerRandomProvider? randomProvider = null)
        : this(options, schema, loggerFactory, timeProvider, hotStoreProvider, originator, randomProvider, warmStartSource: null)
    {
    }

    /// <summary>
    /// The second recovery entry point (road-to-0.4 phase 30, step 2e): a new owner starting from a
    /// replica's warm projection. <paramref name="warmStartSource"/> is called once the log is
    /// open, so a log that cannot be opened yet (the previous owner's handle not yet released)
    /// fails the open without consuming the replica, and the retry can still promote it. When
    /// the projection belongs to this log (same epoch, same originator, a cursor the log still
    /// holds), the engine adopts its store and sequences and replays only the records after its
    /// cursor; otherwise it disposes the store and recovers cold. Everything after recovery is the
    /// ordinary path.
    /// <para>
    /// <paramref name="shardStore"/> is the shard storage the log directory was opened through, when
    /// this engine is a shard's: it ships the log if the storage is not the directory, and is told
    /// of every file the shard's next owner needs. The engine owns it from here, and disposes it
    /// after the log, or now if construction fails.
    /// </para>
    /// </summary>
    internal MelangeEngine(
        MelangeDbOptions options,
        SchemaRegistry schema,
        ILoggerFactory? loggerFactory,
        TimeProvider? timeProvider,
        IHotStoreProvider? hotStoreProvider,
        ushort originator,
        IReducerRandomProvider? randomProvider,
        Func<WarmStart?>? warmStartSource,
        IShardStore? shardStore = null)
    {
        _shardStore = shardStore;

        // Owned once taken: the engine disposes the warm store on every path that does not adopt it.
        WarmStart? warmStart = null;
        IDisposable? unadoptedWarmStore = null;
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(schema);
        _options = options;
        Schema = schema;
        _archiveTables = schema.Tables.Where(static t => t.Tier == StorageTier.Archive).Select(static t => t.Id).ToHashSet();
        _time = timeProvider ?? TimeProvider.System;
        _randomProvider = randomProvider ?? SeededReducerRandomProvider.Instance;
        var loggers = loggerFactory ?? NullLoggerFactory.Instance;
        _logger = loggers.CreateLogger<MelangeEngine>();

        Directory.CreateDirectory(options.HotStore.Path);
        _telemetry = options.Telemetry.Enabled
            ? new EngineTelemetry(
                options.Telemetry,
                () => _log?.HeadLsn ?? 0UL,
                () => Appliers?.Lags() ?? [],
                () => _floorReport)
            : null;
        try
        {
            SnapshotPath = Path.Combine(options.CommitLog.Path, SnapshotFile.FileName);

            // The snapshot's LSN is the log's durable floor: recovery uses it to tell damaged
            // committed history (fatal) from a crash's torn tail (truncated) — under buffered
            // group commit a tail can span several records. Peeked before the log opens because
            // recovery is where the distinction is drawn.
            _log = new FileCommitLog(
                options.CommitLog,
                loggers.CreateLogger<FileCommitLog>(),
                _telemetry,
                SnapshotFile.DurableFloor(options.CommitLog.Path),
                shardStore?.LogShipper);
            Lineage = EpochLineage.Load(options.CommitLog.Path);
            warmStart = warmStartSource?.Invoke();
            unadoptedWarmStore = warmStart?.Store as IDisposable;

            // Shape governance before any row byte is interpreted: load (or adopt) the shape
            // sidecar, refuse a destructive schema change, and hold the additive transform that
            // recovery routes every snapshot row and tail record through. See ShapeGuard.
            _shapes = ShapeGuard.Resolve(
                options.CommitLog.Path,
                schema,
                _log.BaseLsn,
                _log.HeadLsn,
                options.Schema.AllowAdoption,
                lsn => LogMessages.ShapeAdopted(_logger, options.CommitLog.Path, lsn),
                count => LogMessages.ShapeTiersRecorded(_logger, count, options.CommitLog.Path));
            var warm = warmStart is not null && WarmStartRefusal(warmStart, originator) is { } refusal
                ? Refuse(warmStart, refusal)
                : warmStart;
            if (warm is null)
            {
                unadoptedWarmStore?.Dispose();
                unadoptedWarmStore = null;
            }

            _sequencer = warm?.Sequencer ?? new AutoIncSequencer(originator);
            var store = warm?.Store ?? CreateStore(options, schema, hotStoreProvider, loggers);
            _storeLifetime = store as IDisposable;
            unadoptedWarmStore = null;
            if (warm is not null)
            {
                // Warm: the store already holds everything up to the cursor, published, so only
                // the tail applies (the cursor to the previous owner's cut, plus anything this
                // term already wrote), record by record, as the appliers would.
                RecoveredTailTimestamp = warm.TailTimestamp;
                var replayed = 0;
                foreach (var record in _log.ReadFrom(warm.AppliedLsn + 1))
                {
                    var replay = _shapes.TransformRecord(record);
                    store.Apply(WithoutArchiveOps(replay));
                    _sequencer.Observe(replay, schema);
                    RecoveredTailTimestamp = replay.Timestamp;
                    replayed++;
                }

                WarmStartedFrom = warm.AppliedLsn;
                LogMessages.WarmStarted(_logger, options.CommitLog.Path, warm.AppliedLsn, replayed);
            }
            else
            {
                RecoverCold(store, schema);
            }

            _tailTimestamp = RecoveredTailTimestamp;
            HotStore = store;
            _readViewSource = store as IReadViewSource;
            Appliers = new ApplierPipeline(_log, _telemetry, _shapes.TransformRecord, _log.ReadUncapped);
            Appliers.Register(new HotStoreApplier(store, WithoutArchiveOps));
            _telemetry?.SetHotStoreStatisticsProvider(store.Statistics);
            _truncationFloors.Add((TruncationFloorNames.BackupPin, PinnedTruncationFloor));
            ReportCloneProvenance(options.CommitLog.Path);
            if (options.Residency.ReportOnStartup)
                ReportResidency(store);

            // Before the migration is recorded: a refusal here must leave the directory exactly as
            // bootable under the previous declaration as it was before this boot.
            VerifyUniqueConstraints(store);
            CompleteShapeMigration(store);
            RecordUniqueness(options.CommitLog.Path);

            // The epoch, lineage, shapes and originator the next owner reads: stored before this
            // engine takes a commit from anyone.
            PublishShardMetadata();
        }
        catch
        {
            unadoptedWarmStore?.Dispose();
            _storeLifetime?.Dispose();
            _log?.Dispose();
            _shardStore?.Dispose();
            _telemetry?.Dispose();
            throw;
        }
    }

    /// <summary>
    /// The shard store that has to be told what this engine writes: one whose directory is not the
    /// system of record. Null for every other engine, a filesystem shard's included, which then does
    /// nothing more than the file writes it always did.
    /// </summary>
    private IShardStore? RemoteStore => _log.IsShipped ? _shardStore : null;

    /// <summary>The rarely written files of a shard's log directory, published to its storage. See <see cref="IShardStore.PublishFile"/>.</summary>
    private void PublishShardMetadata()
    {
        if (RemoteStore is not { } store)
            return;
        foreach (var name in ShardDirectoryReader.PublishedLogFiles)
        {
            var path = Path.Combine(_options.CommitLog.Path, name);
            if (File.Exists(path))
                store.PublishFile(ShardRelativePath(store, path));
        }
    }

    private static string ShardRelativePath(IShardStore store, string path) =>
        Path.GetRelativePath(store.Directory, path).Replace('\\', '/');

    /// <summary>
    /// Says that <paramref name="path"/>, a file the shard's next owner reads, has just been
    /// rewritten. The storage may lag, and never holds the new version until it holds the log
    /// through the head as it is now, which covers everything the file can refer to. Nothing for an
    /// engine that is not a shard's.
    /// </summary>
    internal void NotifyFileSaved(string path)
    {
        if (RemoteStore is { } store)
            store.SaveFile(ShardRelativePath(store, path), _log.HeadLsn);
    }

    /// <summary>Test hook: stores what the shard's store is holding back, so far as the stored log reaches it.</summary>
    internal void FlushShardStore() => RemoteStore?.Flush();

    /// <summary>Says that <paramref name="appended"/> was just appended to <paramref name="path"/>.</summary>
    internal void NotifyFileAppended(string path, ReadOnlyMemory<byte> appended)
    {
        if (RemoteStore is { } store)
            store.AppendToFile(ShardRelativePath(store, path), appended);
    }

    /// <summary>
    /// The version of <paramref name="path"/> the shard's next owner would read, when the storage is
    /// not the directory; null when the local file is that version, or there is none.
    /// </summary>
    internal byte[]? ReadStoredElsewhere(string path) =>
        RemoteStore is { } store ? store.ReadStoredFile(ShardRelativePath(store, path)) : null;

    /// <summary>Whether this engine's log is made durable by shard storage rather than by its own file.</summary>
    internal bool IsLogShipped => _log.IsShipped;

    /// <summary>See <see cref="FileCommitLog.EgressLsn"/>.</summary>
    internal ulong EgressLsn => _log.EgressLsn;

    /// <summary>See <see cref="FileCommitLog.ShipThrough"/>.</summary>
    internal void ShipThrough(ulong lsn) => _log.ShipThrough(lsn);

    /// <summary>The cold path: the snapshot, then the whole log after it.</summary>
    private void RecoverCold(IHotStore store, SchemaRegistry schema)
    {
        // Recovery: the snapshot (when one exists) bootstraps the projection and the AutoInc
        // sequences at its LSN, then one pass over the log tail rebuilds the rest — replaying
        // re-observes every durably allocated AutoInc id, so replay never reassigns different
        // ids. The tail record's timestamp is kept as the scheduler's downtime anchor — when
        // the world last moved. A store that can take the whole replay through builders does
        // (no read view can exist yet, so a version per row would be built for nobody); the
        // in-memory store's LoadSnapshot has its own bulk path either way.
        var bulk = store as IBulkRecovery;
        bulk?.BeginRecovery();
        var replayFrom = RecoverSnapshot(store);
        foreach (var record in _log.ReadFrom(replayFrom))
        {
            var replay = _shapes.TransformRecord(record);
            store.Apply(WithoutArchiveOps(replay));
            _sequencer.Observe(replay, schema);
            RecoveredTailTimestamp = replay.Timestamp;
        }

        bulk?.CompleteRecovery();
    }

    /// <summary>Why <paramref name="warm"/> cannot stand for this log's history; null when it can.</summary>
    private string? WarmStartRefusal(WarmStart warm, ushort originator)
    {
        if (warm.Epoch != _log.EpochId)
            return $"it was built from log epoch {warm.Epoch}, and this log is epoch {_log.EpochId}";
        if (warm.Sequencer.Originator != originator)
            return $"its sequences are originator {warm.Sequencer.Originator}'s, and this engine mints as {originator}";
        if (warm.AppliedLsn < _log.BaseLsn)
            return $"its cursor (LSN {warm.AppliedLsn}) is below the log's base (LSN {_log.BaseLsn})";
        if (warm.AppliedLsn > _log.HeadLsn)
            return $"its cursor (LSN {warm.AppliedLsn}) is past the log's head (LSN {_log.HeadLsn}), so it applied records the log does not hold";
        return null;
    }

    private WarmStart? Refuse(WarmStart warm, string reason)
    {
        LogMessages.WarmStartRefused(_logger, _options.CommitLog.Path, warm.AppliedLsn, reason);
        return null;
    }

    /// <summary>
    /// Selects the hot store per <c>HotStore:Engine</c>: selection by registration, not by path —
    /// <c>Auto</c> picks the registered provider when one exists, else the in-memory store, and
    /// asking for an engine whose package is not registered fails loudly rather than silently
    /// substituting.
    /// </summary>
    internal static IHotStore CreateStore(
        MelangeDbOptions options,
        SchemaRegistry schema,
        IHotStoreProvider? provider,
        ILoggerFactory loggers)
    {
        var residency = ResidencyResolver.Resolve(schema, options.Residency);
        var engine = options.HotStore.Engine;
#pragma warning disable CS0618 // HotStoreEngine.Faster: the 0.5 name this alias exists to accept.
        if (engine == HotStoreEngine.Faster)
        {
            LogMessages.FasterEngineAlias(loggers.CreateLogger<MelangeEngine>());
            engine = HotStoreEngine.Paged;
        }
#pragma warning restore CS0618
        if (engine == HotStoreEngine.InMemory || (engine == HotStoreEngine.Auto && provider is null))
            return new InMemoryHotStore(schema, residency);
        if (provider is null || (engine != HotStoreEngine.Auto && provider.Engine != engine))
        {
            throw new InvalidOperationException(
                $"HotStore:Engine is {engine} but no matching store provider is registered. " +
                "Reference the storage package (MelangeDB.Storage.Paged) and register it on the builder (UsePagedHotStore()), " +
                "or set HotStore:Engine to InMemory or Auto.");
        }

        return provider.Create(new HotStoreContext
        {
            Schema = schema,
            Options = options,
            Residency = residency,
            LoggerFactory = loggers,
        });
    }

    /// <summary>
    /// Finishes an additive schema migration after recovery has rebuilt the projections under the
    /// booting schema. The order is the crash-safety argument: an empty-write-set <em>marker
    /// record</em> is appended first, so the new shape's reign begins at an LSN no existing row
    /// was written under; the sidecar entry is saved second (a crash between the two leaves a
    /// harmless empty record and the next boot simply re-migrates); the immediate snapshot comes
    /// last and lands <em>at</em> the marker's LSN, which is what makes every snapshot's shape
    /// unambiguously the one governing its own LSN — without the marker, a snapshot taken at
    /// exactly the pre-migration head could be either shape and recovery could not tell.
    /// </summary>
    /// <summary>
    /// The record as the hot store sees it: archive-tier ops removed, because those rows live only
    /// in Postgres — and, for an archive table that keeps a key set, replaced by the same op on its
    /// key set, carrying the key alone. Done here rather than in each store so that every
    /// <see cref="IHotStore"/>, including one this assembly never saw, holds nothing of an archive
    /// table but its keys. The AutoInc sequencer and every decoupled applier still see the whole record.
    /// </summary>
    private CommitRecord WithoutArchiveOps(CommitRecord record) => WithoutArchiveOps(record, Schema, _archiveTables);

    /// <summary>The archive filter for any projection of a log, the follower's included (phase 30 step 2c).</summary>
    internal static CommitRecord WithoutArchiveOps(CommitRecord record, SchemaRegistry schema, IReadOnlySet<TableId> archiveTables)
    {
        if (archiveTables.Count == 0)
            return record;

        List<RowOp>? kept = null;
        for (var i = 0; i < record.WriteSet.Count; i++)
        {
            var op = record.WriteSet[i];
            if (archiveTables.Contains(op.Table))
            {
                if (kept is null)
                {
                    kept = new List<RowOp>(record.WriteSet.Count);
                    for (var j = 0; j < i; j++)
                        kept.Add(record.WriteSet[j]);
                }

                if (schema.KeySetFor(op.Table) is { } keySet)
                    kept.Add(KeySetOp(keySet, op));
                continue;
            }

            kept?.Add(op);
        }

        return kept is null ? record : new CommitRecord
        {
            Lsn = record.Lsn,
            FormatVersion = record.FormatVersion,
            Timestamp = record.Timestamp,
            Caller = record.Caller,
            ReducerName = record.ReducerName,
            Arguments = record.Arguments,
            WriteSet = kept,
            Events = record.Events,
            SerializedLength = record.SerializedLength,
        };
    }

    private static RowOp KeySetOp(TableSchema keySet, in RowOp op)
    {
        if (op.Kind == RowOpKind.Delete)
            return new RowOp(RowOpKind.Delete, keySet.Id, op.Key);
        var key = keySet.PrimaryKey;
        var row = RowSerializer.SerializeValues(keySet, new Dictionary<string, object?> { [key.Name] = SchemaKeyCodec.Decode(key, op.Key) });
        return new RowOp(op.Kind, keySet.Id, op.Key, row);
    }

    /// <summary>
    /// Checks the recovered rows of every <c>[Unique]</c> column this boot must not take on trust —
    /// a column newly declared unique, or every unique column of a sidecar that predates uniqueness
    /// recording — and refuses the boot, naming the duplicates, when any value is held twice. Without
    /// it a constraint added over rows that already break it is enforced on new writes only, and a
    /// unique index promises one row per value while holding several (issue #192).
    /// </summary>
    private void VerifyUniqueConstraints(IHotStore store)
    {
        if (_shapes.UniqueToCheck.Count == 0)
            return;

        var violations = UniqueConstraintCheck.FindViolations(store, Schema, _shapes.UniqueToCheck);
        if (violations.Count == 0)
            return;

        throw new SchemaShapeException(
            "Existing rows break a [Unique] constraint this boot would enforce. Enforcing it anyway would promise one " +
            "row per value from an index holding several, so the boot refuses and records nothing:\n  - " +
            string.Join("\n  - ", violations) +
            "\nDedupe under the previous declaration — a reducer that rewrites or deletes all but one row per value; the " +
            "engine cannot choose which row survives — then redeploy with [Unique]. A data directory that predates " +
            "uniqueness recording has every [Unique] column checked once, so duplicates written before a [Unique] was " +
            "added under an earlier build are caught here too. See docs/MIGRATION.md.",
            violations);
    }

    /// <summary>
    /// Records the unique columns of a sidecar that predates uniqueness recording, now that
    /// <see cref="VerifyUniqueConstraints"/> has proved them against the rows. After a migration the
    /// new reign already records them and this fills nothing.
    /// </summary>
    private void RecordUniqueness(string directory)
    {
        var filled = _shapes.History.RecordUnique(Schema);
        if (filled == 0)
            return;
        _shapes.History.Save(_shapes.SidecarPath);
        LogMessages.ShapeUniqueRecorded(_logger, filled, _shapes.UniqueToCheck.Count, directory);
    }

    private void CompleteShapeMigration(IHotStore store)
    {
        if (!_shapes.MigrationPending)
            return;

        // A reign that governs no record — an engine that never committed, such as a cluster node
        // holding no partitions (issue #184) — has nothing to migrate: no stored byte was written
        // under it, and its marker would land on its own FromLsn. Rewrite it in place instead, and
        // write no marker, so a fresh engine stays fresh (init reducers test HeadLsn == 0).
        if (_shapes.History.Current.FromLsn > _log.HeadLsn)
        {
            _shapes.History.ReplaceCurrent(Schema);
            _shapes.NoteEntryAppended();
            _shapes.History.Save(_shapes.SidecarPath);
            LogMessages.ShapeMigrated(_logger, string.Join("; ", _shapes.Changes), _shapes.History.Current.FromLsn);
            return;
        }

        var request = new CommitRequest(
            Timestamp.FromDateTimeOffset(_time.GetUtcNow()),
            ShapeMarkerCaller,
            ShapeMarkerReducer,
            ReadOnlyMemory<byte>.Empty,
            WriteSet: []);
        CommitRecord marker;
        lock (_writeLock)
        {
            marker = _log.Append(request);
            store.Apply(marker);
        }

        // The sidecar must never claim a reign whose marker a crash could untell: durable first,
        // then the entry. (The reverse crash order — marker durable, sidecar unsaved — is the
        // harmless one the design already accepts: an empty record, and the next boot re-migrates.)
        _log.WaitDurable(marker.Lsn);
        _shapes.History.Append(ShapeHistory.EntryOf(Schema, marker.Lsn));

        // The resolution was built from this history before the reign existed; every decoupled
        // reader in this process (the Postgres applier, the replica and border pumps, resume
        // replay, a lagging applier's catch-up) transforms against it from here on.
        _shapes.NoteEntryAppended();
        _shapes.History.Save(_shapes.SidecarPath);
        LogMessages.ShapeMigrated(_logger, string.Join("; ", _shapes.Changes), marker.Lsn);

        // Before the snapshot: a stored snapshot must never be newer than the stored shapes.
        PublishShardMetadata();

        // Seal the migration so the transform never runs for these rows again. Correctness does
        // not depend on it — every boot decodes by LSN through the history — so a disabled
        // snapshotter or a snapshot failure just means the next boot transforms again.
        TakeSnapshot();
    }

    /// <summary>What a shape-migration marker record runs as; the melange/init precedent.</summary>
    internal static Identity ShapeMarkerCaller { get; } = Identity.Hash("melange/shape");

    /// <summary>The marker's reducer name — metadata for audit, never replayed, like every reducer name.</summary>
    internal const string ShapeMarkerReducer = "__melange/shape";

    /// <summary>The shape history and transform, for readers that decode records below the current reign.</summary>
    internal ShapeResolution Shapes => _shapes;

    /// <summary>
    /// Re-encodes a record's rows to the booting schema's shape, or returns it unchanged when its
    /// shape already matches — one LSN compare in the common case. Every reader that decodes row
    /// bytes from records it did not just watch commit (a lagging applier's own catch-up loop, a
    /// resume replay) must route records through this: a record written before the last additive
    /// schema migration carries its columns in the old order, and decoding it under the current
    /// schema without this call reads plausible garbage. Pipeline-driven appliers get it
    /// automatically; decoupled readers call it themselves.
    /// </summary>
    public CommitRecord TransformToCurrentShape(CommitRecord record) => _shapes.TransformRecord(record);

    /// <summary>
    /// Whether <paramref name="table"/>'s columns changed in a migration after
    /// <paramref name="lsn"/>. A client whose resume cursor is that LSN decodes with the
    /// descriptor it was given before the migration, so its rows would be misread; the resume
    /// path refuses it and the client resyncs with fresh descriptors.
    /// </summary>
    public bool TableShapeChangedSince(ulong lsn, TableId table) => _shapes.ShapeChangedSince(lsn, table);

    /// <summary>
    /// Loads the snapshot if a valid one exists, returning the LSN log replay resumes from. A
    /// snapshot from another log epoch is stale and ignored — unless the log has been truncated,
    /// in which case state below the base is gone and recovery must fail loudly rather than
    /// silently rebuild a partial world.
    /// </summary>
    private ulong RecoverSnapshot(IHotStore store)
    {
        if (!File.Exists(SnapshotPath))
        {
            if (_log.BaseLsn > 0)
            {
                throw new InvalidDataException(
                    $"The commit log was truncated up to LSN {_log.BaseLsn} but no snapshot exists at " +
                    $"'{SnapshotPath}'. The truncated history is unrecoverable; restore the snapshot from backup.");
            }

            return 1;
        }

        using var reader = SnapshotFile.Open(SnapshotPath);
        var header = reader.Header;
        if (header.Epoch != _log.EpochId)
        {
            if (_log.BaseLsn > 0)
            {
                throw new InvalidDataException(
                    $"Snapshot '{SnapshotPath}' belongs to log epoch {header.Epoch}, but the truncated log's " +
                    $"epoch is {_log.EpochId}. The truncated history is unrecoverable; restore from backup.");
            }

            LogMessages.StaleSnapshotIgnored(_logger, SnapshotPath, header.Epoch, _log.EpochId);
            return 1;
        }

        if (header.Lsn < _log.BaseLsn)
        {
            throw new InvalidDataException(
                $"Snapshot '{SnapshotPath}' captures LSN {header.Lsn} but the log was truncated up to " +
                $"LSN {_log.BaseLsn}; records between the two are gone. Restore from backup.");
        }

        store.LoadSnapshot(header.Lsn, _shapes.TransformSnapshotRows(header.Lsn, reader.Rows()));
        foreach (var (table, next) in header.Sequences)
            _sequencer.RestoreSequence(table, next);
        RecoveredTailTimestamp = header.Timestamp;
        return header.Lsn + 1;
    }

    public SchemaRegistry Schema { get; }

    public ICommitLog Log => _log;

    /// <summary>The earlier epochs this log descends from — empty unless it was restored. See <see cref="EpochLineage"/>.</summary>
    public EpochLineage Lineage { get; }

    /// <summary>
    /// The log as the file it is — path, buffer flush, base sidecar — for the online backup's
    /// direct file walk. Internal on purpose: <see cref="Log"/> is the abstraction everything
    /// else programs against.
    /// </summary>
    internal FileCommitLog LogFile => _log;

    /// <summary>The full path of the current snapshot file, beside the log.</summary>
    public string SnapshotPath { get; }

    /// <summary>The options instance the engine reads live keys from; the host's reload bridge mutates it.</summary>
    internal MelangeDbOptions Options => _options;

    /// <summary>The commit log's poisoned-state failure, if any — the melange-log health signal.</summary>
    internal Exception? LogFailure => _log.Failure;

    /// <summary>
    /// Why applying a committed record to the hot store (or another inline applier) failed, if it
    /// has: the engine refuses writes from then on, and the melange-log health check reports it.
    /// </summary>
    internal Exception? ProjectionFailure => Volatile.Read(ref _projectionFailure);

    /// <summary>Test-only: puts the engine in the state a failed hot-store apply leaves it in.</summary>
    internal void FailProjectionForTest(Exception failure)
    {
        Interlocked.CompareExchange(ref _projectionFailure, failure, null);
        Volatile.Write(ref _closed, true);
    }

    /// <summary>
    /// Applies a live change to the durability keys. Not a plain options copy: a policy change is
    /// a durability boundary, and the log makes everything appended under the outgoing policy
    /// durable before the new one takes effect. See <see cref="FileCommitLog.ApplyDurabilityPolicy"/>.
    /// </summary>
    internal void ApplyDurabilityPolicy(FsyncPolicy policy, bool groupCommit) =>
        _log.ApplyDurabilityPolicy(policy, groupCommit);

    /// <summary>
    /// The timestamp of the newest record recovered at startup, or null for an empty log — the
    /// scheduler's approximation of when the process went down.
    /// </summary>
    internal Timestamp? RecoveredTailTimestamp { get; private set; }

    /// <summary>The replica cursor this engine started from (step 2e); null after a cold recovery.</summary>
    internal ulong? WarmStartedFrom { get; }

    public IHotStore HotStore { get; }

    public ApplierPipeline Appliers { get; }

    /// <summary>The engine's telemetry, if enabled — shared with the dispatch path's rate limiter.</summary>
    internal EngineTelemetry? Telemetry => _telemetry;

    /// <summary>
    /// A read-only <see cref="IDbView"/> over committed state — what policies evaluate against.
    /// Reads see the hot store with no overlay: during commit fan-out (which runs before the store
    /// applies) that is the pre-transaction committed state, never a partially applied write set.
    /// </summary>
    public IDbView CommittedView =>
        _committedView ??= new CommittedReadView(Schema, HotStore, _tableGuard);

    private IDbView? _committedView;

    /// <summary>
    /// Set for the async flow of a producer call. A producer commits nothing, so a reducer started
    /// from inside one — through an injected host or engine, which the nested-call guard cannot see
    /// because it tracks reducer bodies on a thread — is refused.
    /// </summary>
    internal static readonly AsyncLocal<bool> InProducer = new();

    private static void ThrowIfInProducer(string reducerName)
    {
        if (InProducer.Value)
        {
            throw new InvalidOperationException(
                $"A producer cannot invoke a reducer ('{reducerName}'): a producer commits nothing. " +
                "Do the write in a reducer the client calls, or move the read into the reducer.");
        }
    }

    /// <summary>
    /// Whether the hot store offers pinned reads (<see cref="IReadViewSource"/>), which is what
    /// <see cref="OpenReadView"/>, snapshot isolation, and producers need. Both shipped stores do.
    /// </summary>
    public bool SupportsReadViews => _readViewSource is not null;

    /// <summary>
    /// Opens a read-only view pinned at the hot store's current applied LSN — the way to read
    /// committed state off the write lock, across awaits and threads, without seeing a commit land
    /// halfway. Dispose it promptly: the store retains superseded versions for as long as it is
    /// held. Throws on a store without <see cref="IReadViewSource"/>; check
    /// <see cref="SupportsReadViews"/>, or use <see cref="ReadCommitted{T}"/>, which falls back.
    /// </summary>
    public PinnedReadView OpenReadView()
    {
        var source = _readViewSource ?? throw new NotSupportedException(
            $"The hot store ({HotStore.GetType().Name}) does not implement IReadViewSource, so it cannot pin a read view. " +
            "Use a store that does (the in-memory and paged stores both do).");
        return new PinnedReadView(Schema, OpenPinned(source), _tableGuard);
    }

    /// <summary>
    /// Runs a synchronous read of committed state from off the write lock — a policy evaluated
    /// before its transaction opens, a strategy consulted from a gateway. Pins a view for the read
    /// when the store can; otherwise runs it under the write lock against <see cref="CommittedView"/>,
    /// which is correct and merely holds up commits for as long as the read takes.
    /// </summary>
    public T ReadCommitted<T>(Func<IDbView, T> read)
    {
        ArgumentNullException.ThrowIfNull(read);
        if (_readViewSource is null)
            return ReadConsistent(_ => read(CommittedView));
        using var view = OpenReadView();
        return read(view);
    }

    /// <summary>
    /// Runs a raw read of committed state at one known LSN — the head, as
    /// <see cref="ReadConsistent{T}"/> hands it — with the read itself <b>off</b> the write lock
    /// when the store can pin a view. The head and the pin are taken together under the lock, and
    /// every commit applies to the store before releasing it, so the view is exactly the state at
    /// that LSN: a caller that resumes a log stream from it neither skips nor repeats a record.
    /// <para>
    /// For whole-table scans whose result is shipped somewhere else (a border reset, a Replicated
    /// bootstrap). Run under <see cref="ReadConsistent{T}"/> instead, such a scan holds every
    /// commit and the node's heartbeat for its whole length, which on a paged store is minutes at
    /// a million rows (#208). A store without pinned reads falls back to exactly that.
    /// </para>
    /// <para>
    /// <paramref name="atPin"/>, when given, runs under the same lock hold as the pin, with the
    /// head: the place to start recording the commits that will land after it (a subscription's
    /// initial set catches up on exactly those before it registers).
    /// </para>
    /// </summary>
    internal T ReadAtHead<T>(Func<ulong, IHotStoreReader, T> read, Action<ulong>? atPin = null)
    {
        ArgumentNullException.ThrowIfNull(read);
        if (_readViewSource is not { } source)
        {
            return ReadConsistent(head =>
            {
                atPin?.Invoke(head);
                return read(head, HotStore);
            });
        }

        ulong head;
        IHotStoreReadView view;
        lock (_writeLock)
        {
            head = _log.HeadLsn;
            view = source.OpenReadView();
            try
            {
                atPin?.Invoke(head);
            }
            catch
            {
                view.Dispose();
                throw;
            }
        }

        using (view)
            return read(head, view);
    }

    /// <summary>Runs an action at the head off the write lock; see <see cref="ReadAtHead{T}"/>.</summary>
    internal void ReadAtHead(Action<ulong, IHotStoreReader> read)
    {
        ArgumentNullException.ThrowIfNull(read);
        ReadAtHead<bool>((head, store) =>
        {
            read(head, store);
            return true;
        });
    }

    /// <summary>
    /// Opens the store's pinned view under the write lock, as <see cref="IReadViewSource"/>
    /// requires: no apply can run while the store captures its tables, so the view is one LSN across
    /// every table rather than one table after a multi-table commit and another before it. Cheap —
    /// the capture is references, not rows.
    /// </summary>
    private IHotStoreReadView OpenPinned(IReadViewSource source)
    {
        lock (_writeLock)
            return source.OpenReadView();
    }

    /// <summary>
    /// Invokes a reducer body as one transaction. <paramref name="reducerName"/> and
    /// <paramref name="arguments"/> are recorded as log metadata for audit; the write set is the
    /// authoritative payload. Nested invocations are forbidden and throw.
    /// <para>
    /// The engine's single write lock is held across body, commit guards, the buffered append,
    /// commit observers, and the store apply — so time spent in the body is global write latency:
    /// no other transaction on this engine can start until it commits. The durability wait runs
    /// <em>after</em> the lock releases, which is what lets concurrent commits share fsyncs under
    /// <see cref="FsyncPolicy.OnCommit"/> (group commit) — while this call still returns only once
    /// its record is durable, exactly as before. Readers are unaffected
    /// (<see cref="CommittedView"/> takes no lock). Window long sweeps across many short
    /// transactions rather than running one long one.
    /// </para>
    /// </summary>
    public ulong Invoke(
        string reducerName,
        Identity caller,
        Action<ReducerContext> body,
        IReadOnlyList<object?>? arguments = null,
        ConnectionId connectionId = default)
    {
        ThrowIfCannotInvoke(reducerName, body);
        try
        {
            return WaitAndComplete(CommitReducer(
                reducerName, caller, body, arguments, ArgsCodec.Encode(arguments), connectionId, default, Isolation.Serialized, claims: null));
        }
        finally
        {
            // An automatic snapshot captured under the lock is written here, with the lock released.
            // In a finally because a capture that is never completed leaks its pin, which holds
            // container versions alive for the life of the process.
            CompleteDeferredSnapshot();
        }
    }

    /// <summary>
    /// <see cref="Invoke(string, Identity, Action{ReducerContext}, IReadOnlyList{object?}?, ConnectionId)"/>
    /// without holding a thread while the commit becomes durable (road-to-0.7 phase 41): the body,
    /// the guards and the append run synchronously on the calling thread, exactly as there, and the
    /// durability wait is awaited. Completes when, and only when, the synchronous overload would
    /// return, with the same result or exception.
    /// </summary>
    public ValueTask<ulong> InvokeAsync(
        string reducerName,
        Identity caller,
        Action<ReducerContext> body,
        IReadOnlyList<object?>? arguments = null,
        ConnectionId connectionId = default)
    {
        ThrowIfCannotInvoke(reducerName, body);
        ReducerCommit commit;
        try
        {
            commit = CommitReducer(
                reducerName, caller, body, arguments, ArgsCodec.Encode(arguments), connectionId, default, Isolation.Serialized, claims: null);
        }
        catch
        {
            CompleteDeferredSnapshotAfterAwait();
            throw;
        }

        return WaitAndCompleteAsync(commit);
    }

    /// <summary>
    /// Invokes a reducer body with pre-encoded arguments — the generated dispatch path, which
    /// decoded (and validated) the same bytes before this call. <paramref name="parentContext"/>
    /// parents the reducer span when a transport propagated a caller's trace context.
    /// <para>
    /// Holds the write lock across the whole call as the overload above describes, unless
    /// <paramref name="isolation"/> is <see cref="Isolation.Snapshot"/> — then the body runs outside
    /// the lock against a read view pinned at one LSN, and only reconcile, the guards, and the
    /// append serialize. Read <see cref="Isolation"/> before declaring that: the failure mode of
    /// declaring it on a read-modify-write body is lost writes with no error anywhere.
    /// </para>
    /// </summary>
    public ulong Invoke(
        string reducerName,
        Identity caller,
        ReadOnlyMemory<byte> encodedArguments,
        Action<ReducerContext> body,
        ConnectionId connectionId = default,
        ActivityContext parentContext = default,
        Isolation isolation = Isolation.Serialized,
        CallerClaims? claims = null)
    {
        ThrowIfCannotInvoke(reducerName, body);
        try
        {
            return WaitAndComplete(CommitReducer(
                reducerName, caller, body, arguments: null, encodedArguments, connectionId, parentContext, isolation, claims));
        }
        finally
        {
            CompleteDeferredSnapshot();
        }
    }

    /// <summary>
    /// <see cref="Invoke(string, Identity, ReadOnlyMemory{byte}, Action{ReducerContext}, ConnectionId, ActivityContext, Isolation, CallerClaims?)"/>
    /// without holding a thread while the commit becomes durable; see the other
    /// <see cref="InvokeAsync(string, Identity, Action{ReducerContext}, IReadOnlyList{object?}?, ConnectionId)"/>.
    /// </summary>
    public ValueTask<ulong> InvokeAsync(
        string reducerName,
        Identity caller,
        ReadOnlyMemory<byte> encodedArguments,
        Action<ReducerContext> body,
        ConnectionId connectionId = default,
        ActivityContext parentContext = default,
        Isolation isolation = Isolation.Serialized,
        CallerClaims? claims = null)
    {
        ThrowIfCannotInvoke(reducerName, body);
        ReducerCommit commit;
        try
        {
            commit = CommitReducer(
                reducerName, caller, body, arguments: null, encodedArguments, connectionId, parentContext, isolation, claims);
        }
        catch
        {
            CompleteDeferredSnapshotAfterAwait();
            throw;
        }

        return WaitAndCompleteAsync(commit);
    }

    /// <summary>Whether callers take the asynchronous commit path: this engine's log decides; see <see cref="FileCommitLog.AsyncCommit"/>.</summary>
    internal bool AsyncCommit => _log.AsyncCommit;

    /// <summary>The checks every reducer entry point makes before anything is staged.</summary>
    private void ThrowIfCannotInvoke(string reducerName, Action<ReducerContext> body)
    {
        ArgumentException.ThrowIfNullOrEmpty(reducerName);
        ArgumentNullException.ThrowIfNull(body);
        if (InReducer(reducerName))
        {
            throw new InvalidOperationException(
                "Nested reducer calls are forbidden: a reducer must not invoke another reducer. " +
                "Extract shared logic into a plain method both reducers call.");
        }

        ThrowIfInProducer(reducerName);
    }

    /// <summary>
    /// The locked portion of a reducer call, shared by <see cref="Invoke(string, Identity, ReadOnlyMemory{byte}, Action{ReducerContext}, ConnectionId, ActivityContext, Isolation, CallerClaims?)"/>
    /// and <see cref="InvokeAsync(string, Identity, ReadOnlyMemory{byte}, Action{ReducerContext}, ConnectionId, ActivityContext, Isolation, CallerClaims?)"/>:
    /// the body, the guards, the append and the fan-out, ending with the record buffered and not yet
    /// durable. The nested-call flag is a <see cref="ThreadLocal{T}"/>, so it is cleared here, on the
    /// thread that set it and before anything awaits: it guards the body, and the body is over.
    /// </summary>
    private ReducerCommit CommitReducer(
        string reducerName,
        Identity caller,
        Action<ReducerContext> body,
        IReadOnlyList<object?>? arguments,
        ReadOnlyMemory<byte> encodedArguments,
        ConnectionId connectionId,
        ActivityContext parentContext,
        Isolation isolation,
        CallerClaims? claims)
    {
        var source = isolation == Isolation.Snapshot ? ReadViewOrFallback() : null;
        _inReducer.Value = true;
        try
        {
            return source is not null
                ? CommitSnapshot(reducerName, caller, body, encodedArguments, connectionId, parentContext, source, claims)
                : CommitSerialized(reducerName, caller, body, arguments, encodedArguments, connectionId, parentContext, claims);
        }
        finally
        {
            _inReducer.Value = false;
        }
    }

    /// <summary>The synchronous tail: block until durable, then <see cref="CompleteReducer"/>.</summary>
    private ulong WaitAndComplete(in ReducerCommit commit)
    {
        double? durabilityWaitMs = null;
        if (commit.Lsn != 0)
        {
            try
            {
                durabilityWaitMs = _log.WaitDurable(commit.Lsn);
            }
            catch (Exception exception)
            {
                FailDurabilityWait(commit, exception);
                throw;
            }
        }

        return CompleteReducer(commit, durabilityWaitMs);
    }

    /// <summary>The asynchronous tail: await durability, then <see cref="CompleteReducer"/>, with nothing else different.</summary>
    private async ValueTask<ulong> WaitAndCompleteAsync(ReducerCommit commit)
    {
        try
        {
            double? durabilityWaitMs = null;
            if (commit.Lsn != 0)
            {
                try
                {
                    durabilityWaitMs = await _log.WaitDurableTimedAsync(commit.Lsn).ConfigureAwait(false);
                }
                catch (Exception exception)
                {
                    FailDurabilityWait(commit, exception);
                    throw;
                }
            }

            return CompleteReducer(commit, durabilityWaitMs);
        }
        finally
        {
            CompleteDeferredSnapshotAfterAwait();
        }
    }

    /// <summary>
    /// A durability wait that failed: the snapshot path reports it as its abort (the batch fsync
    /// covering the record failed), the serialized path reports nothing beyond the exception, as
    /// before the split. Either way the reducer's span ends here.
    /// </summary>
    private void FailDurabilityWait(in ReducerCommit commit, Exception exception)
    {
        try
        {
            if (commit.Isolation == Isolation.Snapshot)
                ReportAbort(commit.Activity, commit.ReducerName, exception, Elapsed(commit.Started), commit.BodyMs, Elapsed(commit.LockedStarted));
        }
        finally
        {
            commit.Activity?.Dispose();
        }
    }

    /// <summary>
    /// After a reducer's record is durable: the acknowledgement check, the transaction's telemetry
    /// and the slow-reducer warning, then the end of its span. The same for both entry points.
    /// </summary>
    private ulong CompleteReducer(in ReducerCommit commit, double? durabilityWaitMs)
    {
        var activity = commit.Activity;
        try
        {
            if (commit.Lsn != 0)
                ConfirmReducerAcknowledgement(activity, commit.ReducerName, commit.Started, commit.RowCount);

            activity?.SetTag("melange.outcome", "commit");
            activity?.SetTag("melange.writeset.rows", commit.RowCount);
            var elapsed = Elapsed(commit.Started);
            _telemetry?.RecordTransaction(commit.ReducerName, "commit", elapsed, commit.RowCount);
            if (commit.Isolation == Isolation.Serialized)
            {
                // The measure travels with the comparison that fired, rather than being inferred
                // inside the warning: the two paths deliberately fire on different numbers, and a
                // message that named the wrong one is exactly what issue #150 reported. Serialized
                // fires on the total, because the body ran under the lock and the durability wait
                // after it is latency this caller paid.
                if (elapsed > _options.Telemetry.SlowReducerMs)
                    WarnSlowReducer(activity, commit.ReducerName, "total", elapsed, commit.BodyMs, commit.CommitMs, durabilityWaitMs, commit.PostCommitMs, commit.RowCount, commit.LockedMs, Isolation.Serialized);
            }
            else if (commit.LockedMs > _options.Telemetry.SlowReducerMs)
            {
                // Snapshot fires on the locked portion alone: its body ran outside the lock, and a
                // long body is what this isolation level exists to allow. Firing on the total would
                // warn about every reducer that chose it.
                WarnSlowReducer(activity, commit.ReducerName, "write-lock hold", elapsed, commit.BodyMs, commit.CommitMs, durabilityWaitMs, commit.PostCommitMs, commit.RowCount, commit.LockedMs, Isolation.Snapshot);
            }

            return commit.Lsn;
        }
        finally
        {
            activity?.Dispose();
        }
    }

    /// <summary>
    /// What a reducer's locked portion hands to its completion. <see cref="Activity"/> is the
    /// reducer's span, open until <see cref="CompleteReducer"/> or <see cref="FailDurabilityWait"/>
    /// ends it. <see cref="Lsn"/> is zero when nothing was appended.
    /// </summary>
    private readonly record struct ReducerCommit(
        Activity? Activity,
        string ReducerName,
        Isolation Isolation,
        long Started,
        long LockedStarted,
        ulong Lsn,
        int RowCount,
        double BodyMs,
        double CommitMs,
        double PostCommitMs,
        double LockedMs);

    /// <summary>
    /// The pinned-read capability, or null when the configured store has none — in which case a
    /// snapshot-isolated reducer runs serialized and the engine says so once.
    /// <para>
    /// Degrading rather than failing is deliberate. Isolation is a <em>latency</em> property, not a
    /// semantic one: a body written for snapshot isolation is still correct when run serialized,
    /// just slower and holding the lock. Refusing to start would turn a performance feature into a
    /// hard dependency on a store capability that <see cref="IReadViewSource"/> deliberately makes
    /// optional. Degrading <em>silently</em> is the option that is actually wrong, which is why this
    /// warns rather than merely not-crashing.
    /// </para>
    /// </summary>
    private IReadViewSource? ReadViewOrFallback()
    {
        if (_readViewSource is { } source)
            return source;
        if (Interlocked.Exchange(ref _snapshotUnavailableReported, 1) == 0)
            LogMessages.SnapshotIsolationUnavailable(_logger, HotStore.GetType().Name);
        return null;
    }

    /// <summary>
    /// Registers a commit observer. It sees every record committed after registration, in LSN
    /// order, under the write lock and before any applier advances — see
    /// <see cref="ICommitObserver"/> for the pre-image guarantee.
    /// </summary>
    public void AddCommitObserver(ICommitObserver observer)
    {
        ArgumentNullException.ThrowIfNull(observer);
        lock (_writeLock)
        {
            _commitObservers.Add(observer);
        }
    }

    /// <summary>
    /// Registers a commit guard: it validates every subsequent transaction's collapsed write set
    /// at the commit point, before the append, and a throw aborts with zero trace. The cluster
    /// layer's seam; see <see cref="ICommitGuard"/>.
    /// </summary>
    public void AddCommitGuard(ICommitGuard guard)
    {
        ArgumentNullException.ThrowIfNull(guard);
        lock (_writeLock)
        {
            _commitGuards = [.. _commitGuards, guard];
        }
    }

    /// <summary>
    /// Installs the table-access guard consulted by every transactional and committed read view —
    /// the cluster layer's placement visibility rule. Set once, before the engine serves calls;
    /// null (the default) means every registered table is accessible, which is the whole
    /// single-node behavior.
    /// </summary>
    public void SetTableAccessGuard(TableAccessGuard? guard)
    {
        lock (_writeLock)
        {
            _tableGuard = guard;
            _committedView = null; // Rebuilt with the guard on next access.
        }
    }

    /// <summary>
    /// Appends one externally produced write set as a single committed record — the cluster's
    /// replication and handoff apply path. Not a reducer: no DI scope, no policies, no rate
    /// limits; <paramref name="reducerName"/> should carry a reserved <c>melange/</c> name.
    /// <paramref name="reconcile"/> rewrites ops against current committed state so re-applying
    /// after a crash is idempotent — an insert of an existing key becomes an update, a delete of a
    /// missing key is dropped. <paramref name="alwaysAppend"/> appends even an empty write set:
    /// saga markers must reach the log to be recoverable. Returns null when nothing was appended.
    /// </summary>
    public CommitRecord? ApplyInternal(
        string reducerName,
        Identity caller,
        IReadOnlyList<RowOp> ops,
        ReadOnlyMemory<byte> arguments = default,
        bool reconcile = false,
        bool alwaysAppend = false)
    {
        if (CommitInternal(reducerName, caller, ops, arguments, reconcile, alwaysAppend) is not { } record)
            return null;

        // The commit point, outside the lock — the group-commit split; see CommitSerialized.
        _log.WaitDurable(record.Lsn);
        CompleteDeferredSnapshot();
        ConfirmAcknowledgement(reducerName, CommitOrigin.Internal);
        return record;
    }

    /// <summary>
    /// <see cref="ApplyInternal"/> without holding a thread while the record becomes durable
    /// (road-to-0.7 phase 41): the same locked portion, then the durability wait awaited, then the
    /// same acknowledgement check.
    /// </summary>
    internal async ValueTask<CommitRecord?> ApplyInternalAsync(
        string reducerName,
        Identity caller,
        IReadOnlyList<RowOp> ops,
        ReadOnlyMemory<byte> arguments = default,
        bool reconcile = false,
        bool alwaysAppend = false)
    {
        if (CommitInternal(reducerName, caller, ops, arguments, reconcile, alwaysAppend) is not { } record)
            return null;

        await CompleteInternalAsync(reducerName, record).ConfigureAwait(false);
        return record;
    }

    /// <summary>
    /// <see cref="ApplyInternalAsync"/>'s locked portion alone, for a caller that must commit under a
    /// lock of its own and cannot await inside it (a handoff step under the shard's ownership lock).
    /// The record is appended but not yet durable or acknowledged: the caller must then await
    /// <see cref="CompleteInternalAsync"/> on it, outside its lock. Null when nothing was appended.
    /// </summary>
    internal CommitRecord? AppendInternal(
        string reducerName,
        Identity caller,
        IReadOnlyList<RowOp> ops,
        ReadOnlyMemory<byte> arguments = default,
        bool reconcile = false,
        bool alwaysAppend = false) =>
        CommitInternal(reducerName, caller, ops, arguments, reconcile, alwaysAppend);

    /// <summary>
    /// The rest of <see cref="ApplyInternalAsync"/> for a record <see cref="AppendInternal"/> appended:
    /// the durability wait awaited, the deferred snapshot, and the acknowledgement check.
    /// </summary>
    internal async ValueTask CompleteInternalAsync(string reducerName, CommitRecord record)
    {
        try
        {
            await _log.WaitDurableAsync(record.Lsn).ConfigureAwait(false);
        }
        finally
        {
            CompleteDeferredSnapshotAfterAwait();
        }

        ConfirmAcknowledgement(reducerName, CommitOrigin.Internal);
    }

    /// <summary>
    /// <see cref="ShipThrough"/> without holding a thread: completes when the storage has accepted
    /// <paramref name="lsn"/>. See <see cref="FileCommitLog.ShipThroughAsync"/>.
    /// </summary>
    internal ValueTask ShipThroughAsync(ulong lsn, CancellationToken cancellationToken = default) =>
        _log.ShipThroughAsync(lsn, cancellationToken);

    /// <summary>The locked portion of <see cref="ApplyInternal"/>; null when nothing was appended.</summary>
    private CommitRecord? CommitInternal(
        string reducerName,
        Identity caller,
        IReadOnlyList<RowOp> ops,
        ReadOnlyMemory<byte> arguments,
        bool reconcile,
        bool alwaysAppend)
    {
        ArgumentException.ThrowIfNullOrEmpty(reducerName);
        ArgumentNullException.ThrowIfNull(ops);
        if (InReducer(reducerName))
            throw new InvalidOperationException("ApplyInternal cannot run inside a reducer.");

        CommitRecord record;
        lock (_writeLock)
        {
            ThrowIfClosed(reducerName);
            var lockStarted = Stopwatch.GetTimestamp();
            try
            {
                var timestamp = Timestamp.FromDateTimeOffset(_time.GetUtcNow());
                var effective = reconcile ? ReconcileOps(ops) : ops;
                RunCommitGuards(reducerName, effective, CommitOrigin.Internal);
                if (effective.Count == 0 && !alwaysAppend)
                    return null;
                record = _log.Append(new CommitRequest(timestamp, caller, reducerName, arguments, effective));

                // Runtime observation mirrors what recovery replay will re-observe, so AutoInc
                // behavior is identical before and after a restart. Foreign-originator ids are
                // filtered out by the sequencer itself.
                _sequencer.Observe(record, Schema);
                NotifyCommitObservers(record);
                ApplyAppended(record);
                AfterCommit(timestamp, record.SerializedLength);
            }
            finally
            {
                Interlocked.Add(ref _writeLockBusyTicks, Stopwatch.GetTimestamp() - lockStarted);
            }
        }

        return record;
    }

    /// <summary>
    /// Rewrites externally produced ops against current committed state so they apply cleanly:
    /// the at-least-once import paths re-deliver after a crash, and the second delivery must be a
    /// no-op-shaped update rather than a duplicate-key insert.
    /// </summary>
    private IReadOnlyList<RowOp> ReconcileOps(IReadOnlyList<RowOp> ops)
    {
        var effective = new List<RowOp>(ops.Count);

        // Existence must track the batch's own effects, not just the store: a border batch
        // routinely carries several ops for one hot key, and judging each against pre-batch
        // state alone would log Insert, Insert, Insert for one row — the store upserts, but
        // subscription fan-out faithfully reports the logged kinds, so every observer holding
        // the row would see duplicate inserts (and count them as cache inconsistencies).
        Dictionary<(TableId Table, RowKey Key), bool>? batchState = null;
        foreach (var op in ops)
        {
            var key = (op.Table, op.Key);
            var exists = batchState?.TryGetValue(key, out var inBatch) is true
                ? inBatch
                : HotStore.TryGetRow(op.Table, op.Key, out _);
            switch (op.Kind)
            {
                case RowOpKind.Delete when exists:
                    effective.Add(op);
                    (batchState ??= [])[key] = false;
                    break;
                case RowOpKind.Delete:
                    break;
                case RowOpKind.Insert or RowOpKind.Update:
                    effective.Add(new RowOp(exists ? RowOpKind.Update : RowOpKind.Insert, op.Table, op.Key, op.Row));
                    (batchState ??= [])[key] = true;
                    break;
            }
        }

        return effective;
    }

    private void RunCommitGuards(string reducerName, IReadOnlyList<RowOp> ops, CommitOrigin origin)
    {
        CheckKeyLengths(ops);
        foreach (var guard in _commitGuards)
            guard.Validate(reducerName, ops, origin);
    }

    /// <summary>
    /// Refuses a write whose primary key is longer than the commit log can record, or than the hot
    /// store declares it holds, before anything is appended (#307). The log's limit is a 16-bit key
    /// length (<see cref="LogRecordCodec.MaxKeyBytes"/>): past it a record would not read back. A
    /// store's limit matters because a record it cannot apply fails after it is durable, closing the
    /// database to writes, and fails again on every replay, so the database cannot start. No built-in
    /// store declares one; a custom store may.
    /// </summary>
    private void CheckKeyLengths(IReadOnlyList<RowOp> ops)
    {
        var storeLimit = HotStore.MaxKeyBytes;
        var limit = Math.Min(storeLimit, LogRecordCodec.MaxKeyBytes);
        foreach (var op in ops)
        {
            if (op.Key.Length > limit)
            {
                var holder = limit == storeLimit ? "the hot store holds" : "the commit log records";
                throw new ArgumentException(
                    $"Table '{Schema.Get(op.Table).Name}': a primary key of {op.Key.Length} bytes is longer than {holder} " +
                    $"({limit} bytes once encoded). Nothing was written.");
            }
        }
    }

    /// <summary>
    /// The guards' second look, after durability and before the commit returns: a node that lost
    /// its authority in between withholds the acknowledgement (<see cref="CommitOutcomeUnknownException"/>).
    /// Outside the write lock, like the durability wait it follows.
    /// </summary>
    private void ConfirmAcknowledgement(string reducerName, CommitOrigin origin)
    {
        foreach (var guard in Volatile.Read(ref _commitGuards))
            guard.ValidateAcknowledgement(reducerName, origin);
    }

    /// <summary>A reducer's <see cref="ConfirmAcknowledgement"/>, traced and counted as its own outcome: neither a commit nor an abort.</summary>
    private void ConfirmReducerAcknowledgement(Activity? activity, string reducerName, long started, int rowCount)
    {
        try
        {
            ConfirmAcknowledgement(reducerName, CommitOrigin.Reducer);
        }
        catch (CommitOutcomeUnknownException)
        {
            activity?.SetTag("melange.outcome", "outcome_unknown");
            _telemetry?.RecordTransaction(reducerName, "outcome_unknown", Elapsed(started), rowCount);
            throw;
        }
    }

    /// <summary>
    /// Runs a read under the write lock, handing it the head LSN the read is consistent at. No
    /// commit — and no commit observer — runs concurrently, so state observed here plus every
    /// observed record after that LSN is a gap-free, duplicate-free view. This is the anchor a
    /// subscription's initial set shares with its delta stream; keep the body cheap, because every
    /// reducer call waits behind it.
    /// </summary>
    public T ReadConsistent<T>(Func<ulong, T> read)
    {
        ArgumentNullException.ThrowIfNull(read);
        lock (_writeLock)
        {
            var started = Stopwatch.GetTimestamp();
            try
            {
                return read(_log.HeadLsn);
            }
            finally
            {
                Interlocked.Add(ref _writeLockBusyTicks, Stopwatch.GetTimestamp() - started);
            }
        }
    }

    /// <summary>Runs an action under the write lock; see <see cref="ReadConsistent{T}"/>.</summary>
    public void ReadConsistent(Action<ulong> read)
    {
        ArgumentNullException.ThrowIfNull(read);
        lock (_writeLock)
        {
            var started = Stopwatch.GetTimestamp();
            try
            {
                read(_log.HeadLsn);
            }
            finally
            {
                Interlocked.Add(ref _writeLockBusyTicks, Stopwatch.GetTimestamp() - started);
            }
        }
    }

    /// <summary>
    /// Cumulative Stopwatch ticks the write lock has been held for work: reducer transactions
    /// (whole body under <see cref="Isolation.Serialized"/>, commit portion under
    /// <see cref="Isolation.Snapshot"/>), internal applies, bulk ingestion, and consistent reads.
    /// Monotonic — sample twice and divide the delta by the elapsed Stopwatch ticks for the
    /// engine's commit-loop utilization over the interval. This is the saturation signal the
    /// cluster's load view carries: the published hotspot ceilings (docs/CLUSTERING.md) are
    /// ceilings on exactly this resource. Time spent <em>waiting</em> for the lock is deliberately
    /// not counted — a queue is evidence of saturation, not more capacity spent.
    /// </summary>
    public long WriteLockBusyTicks => Interlocked.Read(ref _writeLockBusyTicks);

    /// <summary>Accumulates into <see cref="WriteLockBusyTicks"/> from construction to disposal.</summary>
    private BusyScope TrackWriteLockBusy() => new(this);

    private readonly struct BusyScope(MelangeEngine engine) : IDisposable
    {
        private readonly long _started = Stopwatch.GetTimestamp();

        public void Dispose() => Interlocked.Add(ref engine._writeLockBusyTicks, Stopwatch.GetTimestamp() - _started);
    }

    /// <summary>
    /// Appends one large write set as one transaction — the bulk ingestion path, one log record
    /// for the whole batch rather than one per row. Rows are upserts built from boxed column
    /// values keyed by name; zero or missing <c>[AutoInc]</c> columns are allocated, explicit
    /// values observed. Returns null when <paramref name="rows"/> is empty. Unique indexes are
    /// checked against committed state, not within the batch — the batch is the loader's to keep
    /// consistent. Deliberately ungated: callers on the wire are gated at the HTTP endpoint
    /// (<c>Bulk:Enabled</c> plus the <c>Bulk:OwnerRole</c> claim); direct engine callers are the
    /// host's own code and are trusted.
    /// </summary>
    public CommitRecord? BulkInsert(Identity caller, IReadOnlyList<BulkRow> rows, ConnectionId connectionId = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        if (rows.Count == 0)
            return null;
        if (InReducer(BulkReducerName))
            throw new InvalidOperationException("Bulk ingestion cannot run inside a reducer.");

        CommitRecord bulkRecord;
        lock (_writeLock)
        {
            ThrowIfClosed(BulkReducerName);
            using var busy = TrackWriteLockBusy();
            using var activity = _telemetry?.StartReducer(BulkReducerName, caller, arguments: null, encodedArguments: default);
            var started = Stopwatch.GetTimestamp();
            var timestamp = Timestamp.FromDateTimeOffset(_time.GetUtcNow());
            var writeSet = new WriteSet();
            var stage = _sequencer.BeginStage();
            IReadOnlyList<RowOp> ops;
            try
            {
                foreach (var row in rows)
                    StageBulkRow(row, writeSet, stage);
                ops = writeSet.ToOps();
                RunCommitGuards(BulkReducerName, ops, CommitOrigin.Bulk);
            }
            catch (Exception exception)
            {
                activity?.SetTag("melange.outcome", "rejected");
                activity?.SetStatus(ActivityStatusCode.Error, exception.Message);
                _telemetry?.RecordTransaction(BulkReducerName, "rejected", Elapsed(started), 0);
                throw;
            }

            var record = _log.Append(new CommitRequest(timestamp, caller, BulkReducerName, ReadOnlyMemory<byte>.Empty, ops));
            stage.Commit();
            NotifyCommitObservers(record);
            ApplyAppended(record);
            AfterCommit(timestamp, record.SerializedLength);
            activity?.SetTag("melange.outcome", "commit");
            activity?.SetTag("melange.writeset.rows", ops.Count);
            _telemetry?.RecordTransaction(BulkReducerName, "commit", Elapsed(started), ops.Count);
            bulkRecord = record;
        }

        // The commit point, outside the lock — the group-commit split; see CommitSerialized.
        _log.WaitDurable(bulkRecord.Lsn);
        CompleteDeferredSnapshot();
        ConfirmAcknowledgement(BulkReducerName, CommitOrigin.Bulk);
        return bulkRecord;
    }

    /// <summary>
    /// Registers a named truncation floor: a provider of the highest LSN log compaction may remove
    /// from that consumer's perspective (its checkpoint). Null means the consumer pins nothing. The
    /// event bus registers <c>MinimumLiveCheckpointLsn</c> here so truncation never strands a
    /// subscriber that is merely behind.
    /// <para>
    /// The name is what makes a pinned log diagnosable — it is the <c>melange.log.truncation_floor</c>
    /// tag, the floor named in every truncation's log line, and the holder the
    /// <c>melange-retention</c> health check points at. Use a stable mechanism name, not a
    /// per-instance one: it is a metric dimension. <see cref="TruncationFloorNames"/> holds the
    /// built-in set.
    /// </para>
    /// </summary>
    public void AddTruncationFloor(string name, Func<ulong?> floor)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(floor);
        lock (_writeLock)
        {
            _truncationFloors.Add((name, floor));
        }
    }

    /// <summary>
    /// Registers an unnamed truncation floor — <see cref="AddTruncationFloor(string, Func{ulong?})"/>
    /// under <see cref="TruncationFloorNames.Unnamed"/>. Kept rather than broken pre-1.0 for the
    /// sake of one string: a third-party floor that never names itself still has to show up in the
    /// report, and showing up as "unnamed" is itself the diagnosis.
    /// </summary>
    public void AddTruncationFloor(Func<ulong?> floor) => AddTruncationFloor(TruncationFloorNames.Unnamed, floor);

    /// <summary>
    /// The floors as they stood at the last truncation decision, or null if none has been made —
    /// snapshots disabled, <c>Snapshots:TruncateLog</c> off, or simply no snapshot yet. Read by
    /// the <c>melange.log.*</c> gauges and the <c>melange-retention</c> health check; see
    /// <see cref="TruncationFloorReport"/> for why it is cached rather than evaluated on demand.
    /// </summary>
    public TruncationFloorReport? TruncationFloors => _floorReport;

    /// <summary>
    /// Pins log truncation at the current base for the lifetime of the returned handle: while any
    /// pin is held, compaction removes nothing beyond where it already stood. This is the bounded
    /// counterpart to <see cref="AddTruncationFloor"/> — a floor is a permanent registration whose
    /// provider decides per tick, a pin is a scoped lease with an explicit release — and it exists
    /// for the online backup, which must stream a snapshot and the records above it while commits
    /// continue. Taken under the write lock so no truncation can be decided between reading the
    /// base and pinning it; a truncation already decided and still compacting off the lock is
    /// pinned at its floor, which is where the base is about to stand.
    /// </summary>
    public IDisposable PinTruncation()
    {
        lock (_writeLock)
        {
            var pin = new TruncationPin(this, Math.Max(_log.BaseLsn, _truncatingTo));
            _truncationPins.Add(pin);
            return pin;
        }
    }

    /// <summary>The pins' collective floor; registered in the constructor beside the other floors.</summary>
    private ulong? PinnedTruncationFloor()
    {
        // Callers hold the write lock: floors are only evaluated inside DecideTruncation.
        if (_truncationPins.Count == 0)
            return null;
        var floor = ulong.MaxValue;
        foreach (var pin in _truncationPins)
            floor = Math.Min(floor, pin.BaseLsn);
        return floor;
    }

    private sealed class TruncationPin(MelangeEngine engine, ulong baseLsn) : IDisposable
    {
        public ulong BaseLsn { get; } = baseLsn;

        public void Dispose()
        {
            lock (engine._writeLock)
            {
                engine._truncationPins.Remove(this);
            }
        }
    }

    /// <summary>
    /// Takes a snapshot at the current head LSN and, when <c>Snapshots:TruncateLog</c> is on,
    /// truncates the log behind it — never past the slowest applier checkpoint, the slowest live
    /// event-subscriber checkpoint, or the Resume retention window. Runs under the write lock, so
    /// the capture is consistent at one LSN; commits wait behind it. Returns the snapshot LSN, or
    /// null when snapshots are disabled or there is nothing to capture.
    /// </summary>
    public ulong? TakeSnapshot()
    {
        PendingSnapshot? pending;
        lock (_writeLock)
        {
            pending = BeginSnapshot();
        }

        return pending is null ? null : CompleteSnapshot(pending);
    }

    /// <summary>
    /// The part of a snapshot that must run under the write lock: read the head LSN, capture the
    /// header, and pin a read view at that LSN. All of it is cheap — the pin is a reference capture,
    /// because the stores keep their containers persistent for exactly this.
    /// <para>
    /// Returns null when snapshots are off, when there is nothing to capture, or when another
    /// snapshot is already writing. That last case is not a lost snapshot: the interval counter is
    /// only reset by a snapshot that actually begins, so the next commit past the threshold tries
    /// again.
    /// </para>
    /// </summary>
    private PendingSnapshot? BeginSnapshot()
    {
        if (!_options.Snapshots.Enabled)
            return null;
        var lsn = _log.HeadLsn;
        if (lsn == 0)
            return null;

        // One writer at a time, or two snapshots race on the same temporary file.
        if (Interlocked.CompareExchange(ref _snapshotWriting, 1, 0) != 0)
        {
            LogMessages.SnapshotAlreadyRunning(_logger, lsn);
            return null;
        }

        var header = new SnapshotFile.Header
        {
            Epoch = _log.EpochId,
            Lsn = lsn,
            Timestamp = _tailTimestamp ?? Timestamp.FromDateTimeOffset(_time.GetUtcNow()),
            Sequences = [.. _sequencer.ExportSequences()],
        };

        // A store with no pinned-read capability has no way to give a consistent view outside the
        // lock, so it keeps the old behaviour and writes under it. Everything else writes from a pin.
        var view = _readViewSource?.OpenReadView();
        _commitsSinceSnapshot = 0;
        _bytesSinceSnapshot = 0;
        return new PendingSnapshot(lsn, header, view);
    }

    /// <summary>
    /// The expensive part, run <b>outside</b> the write lock: scan every table through the pinned
    /// view and write the snapshot file. Commits proceed while this runs, and land after the
    /// snapshot's LSN — the pin is what makes that safe.
    /// <para>
    /// Truncation re-takes the lock afterwards for its decision only. Evaluating the retention
    /// floors later than the capture is safe in the only direction that matters: floors advance,
    /// and the result is capped by the snapshot's own LSN, so a later evaluation can never truncate
    /// more than an earlier one would have. The compaction itself then runs with the lock released
    /// — it is a copy of the surviving bytes, proportional to the retained log, and holding every
    /// commit for it was the one part of a snapshot still on the write path.
    /// </para>
    /// </summary>
    private ulong CompleteSnapshot(PendingSnapshot pending)
    {
        try
        {
            // A snapshot file at LSN N is a durability claim about N: recovery trusts it as the
            // log's durable floor, and a crash after the file lands but before the log's N is on
            // disk would boot a snapshot ahead of its own log and re-mint LSNs the snapshot
            // already holds. So the log goes durable through N first — under every policy, which
            // also closes the same (pre-existing) window for Interval and OsBuffered at the cost
            // of one fsync per snapshot. If the log cannot promise it (poisoned mid-flush), the
            // snapshot is abandoned rather than written ahead of durability.
            if (_log.FsyncedLsn < pending.Lsn)
                _log.FlushToDisk();
            if (_log.FsyncedLsn < pending.Lsn)
            {
                throw new InvalidOperationException(
                    $"The snapshot at LSN {pending.Lsn} was abandoned: the commit log could not be " +
                    "made durable through it. See the melange-log health check for the log's failure.");
            }

            var tables = pending.View is { } view
                ? Schema.Tables.Select(t => (t.Id, view.Scan(t.Id)))
                : Schema.Tables.Select(t => (t.Id, HotStore.Scan(t.Id)));
            SnapshotFile.Write(SnapshotPath, pending.Header, tables);
            LogMessages.SnapshotWritten(_logger, pending.Lsn, SnapshotPath);

            // Stored before the log is truncated behind it, and a failure abandons the truncation.
            RemoteStore?.PublishSnapshot(pending.Lsn);

            if (_options.Snapshots.TruncateLog)
                TruncateLog(pending.Lsn);

            return pending.Lsn;
        }
        finally
        {
            pending.View?.Dispose();
            Volatile.Write(ref _snapshotWriting, 0);
        }
    }

    /// <summary>
    /// A snapshot captured under the write lock and not yet written. The view pins the store at
    /// <see cref="Lsn"/>; it is null only for a store with no pinned-read capability, which writes
    /// under the lock as before.
    /// </summary>
    private sealed record PendingSnapshot(ulong Lsn, SnapshotFile.Header Header, IHotStoreReadView? View);

    /// <summary>
    /// The truncation floors, applied in one place so no configuration can override them: the
    /// snapshot LSN itself, every applier's checkpoint, every registered floor (live event
    /// subscribers, backup pins, cluster handoff markers), and the Resume retention window — a
    /// reconnecting client's gap must stay servable from the log for
    /// <c>Resume:RetentionWindowSeconds</c>.
    /// <para>
    /// Every floor is named and the whole reading is kept (<see cref="TruncationFloors"/>), because
    /// the operator's question is never "what is the floor" but "who is holding it". The decision
    /// logs either way — a truncation that removes nothing <em>because</em> a floor pinned it is
    /// the interesting case, and it used to be perfectly silent.
    /// </para>
    /// </summary>
    private void TruncateLog(ulong snapshotLsn)
    {
        // The decision — every floor is engine state, and one of them writes a file when read — is
        // made under the write lock, and the decided floor is published there so a pin taken while
        // the compaction runs pins at it. The compaction is then a byte copy the log does on its
        // own, with appends proceeding: it carries whatever lands meanwhile into the compacted
        // file itself.
        TruncationDecision decision;
        lock (_writeLock)
        {
            decision = DecideTruncation(snapshotLsn);
            if (decision.Removable)
                _truncatingTo = decision.Floor;
        }

        var (floor, governing, floors, head, pinnedRecords) = decision;
        if (!decision.Removable)
        {
            // Nothing removable. Either the log is already compacted to the floor, or a holder has
            // stopped moving — the same shape of line, because the operator cannot tell which from
            // silence.
            _floorReport = new TruncationFloorReport(snapshotLsn, head, _log.BaseLsn, floor, governing, floors);
            LogMessages.LogTruncationPinned(
                _logger, governing.Name, governing.Lsn, _log.BaseLsn, head, pinnedRecords, _log.FileLengthBytes);
            return;
        }

        try
        {
            _log.TruncateBefore(floor);
        }
        finally
        {
            lock (_writeLock)
            {
                _truncatingTo = 0;
            }
        }

        _floorReport = new TruncationFloorReport(snapshotLsn, head, _log.BaseLsn, floor, governing, floors);
        LogMessages.LogTruncated(
            _logger, floor, snapshotLsn, governing.Name, governing.Lsn, pinnedRecords, _log.FileLengthBytes);
    }

    /// <summary>One truncation decision: the floor, who governs it, the full reading, and whether anything is removable.</summary>
    private readonly record struct TruncationDecision(
        ulong Floor,
        TruncationFloor Governing,
        List<TruncationFloor> Floors,
        ulong Head,
        ulong PinnedRecords)
    {
        public bool Removable { get; init; }
    }

    /// <summary>Reads every floor and names the governing one. Runs under the write lock.</summary>
    private TruncationDecision DecideTruncation(ulong snapshotLsn)
    {
        // The snapshot is the ceiling and the first candidate, so a healthy log reports "snapshot"
        // as its governing floor: nothing is holding anything back.
        var floors = new List<TruncationFloor>(_truncationFloors.Count + Appliers.Appliers.Count + 2)
        {
            new(TruncationFloorNames.Snapshot, snapshotLsn),
        };
        var floor = snapshotLsn;
        foreach (var applier in Appliers.Appliers)
        {
            floors.Add(new TruncationFloor(applier.Name, applier.AppliedLsn));
            floor = Math.Min(floor, applier.AppliedLsn);
        }

        foreach (var (name, provider) in _truncationFloors)
        {
            if (provider() is not { } pinned)
                continue;
            floors.Add(new TruncationFloor(name, pinned));
            floor = Math.Min(floor, pinned);
        }

        // The retention window is searched only as far as the floor the other holders already set —
        // the record that binds it, if any, is the oldest one still inside the window. When nothing
        // binds, the reading is the ceiling it searched to: "permits removing at least this much",
        // which keeps the floor's tag present rather than flickering in and out of the metric.
        // A binary search, because this runs under the write lock and the range it asks about is
        // precisely the records about to be removed — walking them decoded every one.
        var resumeFloor = floor;
        var retentionCutoff = _time.GetUtcNow().AddSeconds(-_options.Resume.RetentionWindowSeconds);
        var cutoffMicros = Timestamp.FromDateTimeOffset(retentionCutoff).UnixTimeMicroseconds;
        if (_log.FirstLsnAtOrAfter(cutoffMicros, _log.BaseLsn + 1, floor) is { } oldestInWindow)
            resumeFloor = oldestInWindow - 1;

        floors.Add(new TruncationFloor(TruncationFloorNames.ResumeWindow, resumeFloor));
        floor = Math.Min(floor, resumeFloor);

        // The archive retention window, searched the same way: records committed within it stay,
        // so a Postgres restored from a dump taken inside it can catch its archive tables up from
        // the log. Only while archive tables are declared — a mirror rebuilds from the hot store.
        if (_archiveTables.Count > 0 && _options.Postgres.ArchiveLogRetentionHours > 0)
        {
            var archiveFloor = floor;
            var archiveCutoff = _time.GetUtcNow().AddHours(-_options.Postgres.ArchiveLogRetentionHours);
            var archiveCutoffMicros = Timestamp.FromDateTimeOffset(archiveCutoff).UnixTimeMicroseconds;
            if (_log.FirstLsnAtOrAfter(archiveCutoffMicros, _log.BaseLsn + 1, floor) is { } oldestInArchiveWindow)
                archiveFloor = oldestInArchiveWindow - 1;
            floors.Add(new TruncationFloor(TruncationFloorNames.ArchiveRetention, archiveFloor));
            floor = Math.Min(floor, archiveFloor);
        }

        var governing = floors[0];
        foreach (var candidate in floors)
        {
            if (candidate.Lsn < governing.Lsn)
                governing = candidate;
        }

        var head = _log.HeadLsn;
        var pinnedRecords = head > floor ? head - floor : 0;
        return new TruncationDecision(floor, governing, floors, head, pinnedRecords)
        {
            Removable = floor > _log.BaseLsn,
        };
    }

    /// <summary>
    /// Announces at every boot that this world is a clone, and of what (EventId 1804). A clone is
    /// deliberate, so this is Information rather than a warning — but it is unconditional, because
    /// "which world is this and how stale is it" is asked at the worst possible moment, and a
    /// server that answers it in its own startup log answers it faster than any runbook.
    /// </summary>
    private void ReportCloneProvenance(string logDirectory)
    {
        if (CloneProvenance.TryRead(logDirectory) is not { } provenance)
            return;
        LogMessages.CloneProvenance(
            _logger,
            provenance.SourceEpoch,
            provenance.SourceHeadLsn,
            provenance.Archive,
            DateTimeOffset.FromUnixTimeMilliseconds(provenance.ArchiveCapturedAtUnixMs),
            DateTimeOffset.FromUnixTimeMilliseconds(provenance.ClonedAtUnixMs));
    }

    /// <summary>
    /// The startup residency report (EventId 1501): each resident table's row count and measured
    /// bytes, the buffer-pool cap, and the total they sum to. The memory budget is a declared,
    /// computable artifact — this makes it an observed one.
    /// </summary>
    private void ReportResidency(IHotStore store)
    {
        var statistics = store.Statistics();
        var lines = new System.Text.StringBuilder();
        long residentBytes = 0;
        long overheadBytes = 0;
        var residentTables = 0;
        foreach (var table in statistics.Tables)
        {
            if (table.Residency == Residency.Resident)
            {
                residentTables++;
                residentBytes += table.ResidentBytes;
                lines.Append($"\n  {table.Name}: {table.RowCount} row(s), {table.ResidentBytes} bytes resident");
            }
            else
            {
                overheadBytes += table.ResidentBytes;
            }
        }

        var total = residentBytes + overheadBytes + statistics.BufferPoolCapacityBytes;
        LogMessages.ResidencyReport(
            _logger, residentTables, residentBytes, overheadBytes, statistics.BufferPoolCapacityBytes, total, lines.ToString());
    }

    /// <summary>
    /// Blocks until any in-flight invocation has completed, then closes the engine to further
    /// writes. Graceful shutdown's first step, and a one-way door: there is no reopening, because
    /// the only caller is a host on its way down.
    /// <para>
    /// Closing is the point. Waiting alone is a barrier — it establishes that nothing is being
    /// written <em>now</em>, and says nothing about the next caller, who may already be past every
    /// check this engine has and merely waiting for the lock. A write that lands after the drain
    /// lands after <see cref="Checkpoint"/> flushed and after the host announced the LSN it
    /// flushed at, which makes that announcement false; worse, it can still be inside the store
    /// when the host disposes it. Refusing here is what makes the announced LSN the real one.
    /// </para>
    /// </summary>
    public void Drain()
    {
        lock (_writeLock)
        {
            _closed = true;
        }
    }

    /// <summary>
    /// Refuses a write that arrives after <see cref="Drain"/> closed the engine. Called at the top
    /// of every locked region that can append, so the refusal happens before a reducer body runs
    /// and before anything is staged. <see cref="TransientRejectionException"/> because that is
    /// precisely what this is from the caller's side: a condition the system designed, which
    /// clears on the next process, and whose contract is to retry unchanged rather than to report
    /// a fault.
    /// </summary>
    private void ThrowIfClosed(string reducerName)
    {
        if (!Volatile.Read(ref _closed))
            return;
        throw ClosedRejection(reducerName, innerException: null);
    }

    private TransientRejectionException ClosedRejection(string reducerName, Exception? innerException)
    {
        if (Volatile.Read(ref _projectionFailure) is { } failure && !Volatile.Read(ref _disposed))
        {
            return new TransientRejectionException(
                $"This database stopped accepting writes when applying a committed record to its hot store failed " +
                $"({failure.Message}); '{reducerName}' was not committed. Retry against the next process, which " +
                "rebuilds the store from the commit log.",
                innerException ?? failure);
        }

        var message = Volatile.Read(ref _disposed)
            ? $"This engine has been disposed (its shard was released, or its node is stopping); '{reducerName}' " +
              "was not committed. Retry: the call is routed to wherever the shard is now."
            : $"This database has been drained for shutdown and accepts no further writes; " +
              $"'{reducerName}' arrived after the drain. Retry against the next process.";
        return innerException is null
            ? new TransientRejectionException(message)
            : new TransientRejectionException(message, innerException);
    }

    /// <summary>
    /// Every write entry point's first check, and the first thing it touches on the engine: a call
    /// arriving at a closed or disposed engine is refused here as retryable, before the nested-call
    /// flag (a <see cref="ThreadLocal{T}"/> that <see cref="Dispose"/> releases) is read. A shard
    /// released under live traffic used to answer each such call with an
    /// <see cref="ObjectDisposedException"/>, reported to the client as an internal error and
    /// logged as one (#202). Nothing has been staged at this point, so retrying is always safe.
    /// </summary>
    private bool InReducer(string reducerName)
    {
        ThrowIfClosed(reducerName);
        try
        {
            return _inReducer.Value;
        }
        catch (ObjectDisposedException disposed)
        {
            // Disposed between the check above and the read; still nothing staged.
            throw ClosedRejection(reducerName, disposed);
        }
    }

    /// <summary>
    /// Advances every unpaused applier to the log head and forces the log to stable storage —
    /// graceful shutdown's flush-and-checkpoint step.
    /// </summary>
    public void Checkpoint()
    {
        Appliers.CatchUpAll();
        _log.FlushToDisk();
    }

    public void Dispose()
    {
        if (_disposed)
            return;
        _disposed = true;

        // Closed before anything is released: a call that reaches the write lock after this point
        // is refused by ThrowIfClosed as retryable, rather than finding a disposed log or store.
        // Not under the lock: a caller can dispose while another thread holds it, and waiting
        // here would turn a release into a possible deadlock.
        Volatile.Write(ref _closed, true);
        _log.Dispose();
        _shardStore?.Dispose();
        _storeLifetime?.Dispose();
        _telemetry?.Dispose();
        _inReducer.Dispose();
    }

    private const string BulkReducerName = "melange/bulk";

    private void StageBulkRow(in BulkRow row, WriteSet writeSet, AutoIncStage stage)
    {
        if (!Schema.TryGetByName(row.Table, out var schema))
            throw new ArgumentException($"No table named '{row.Table}' is registered.");

        var values = new Dictionary<string, object?>(row.Columns.Count, StringComparer.Ordinal);
        foreach (var (name, value) in row.Columns)
        {
            var column = schema.Column(name);
            values[name] = RowSerializer.CoerceValue(schema, column, value);
        }

        foreach (var autoInc in schema.AutoIncColumns)
        {
            var current = values.TryGetValue(autoInc.Name, out var supplied) ? AutoIncSequencer.ToUInt64(supplied) : 0UL;
            if (current is 0 or null)
                values[autoInc.Name] = autoInc.Kind == ColumnKind.Int64 ? (long)stage.Allocate(schema.Id) : stage.Allocate(schema.Id);
            else if (current is { } explicitId)
                stage.ObserveExplicit(schema.Id, explicitId);
        }

        values.TryGetValue(schema.PrimaryKey.Name, out var pkValue);
        if (pkValue is null)
            throw new ArgumentException($"Table '{schema.Name}': bulk row is missing primary key column '{schema.PrimaryKey.Name}'.");

        var key = SchemaKeyCodec.Encode(schema.PrimaryKey, pkValue);
        var exists = writeSet.TryGetPending(schema.Id, key, out var pending)
            ? pending.Kind != RowOpKind.Delete
            : HotStore.ContainsKey(schema.Id, key);
        var bytes = RowSerializer.SerializeValues(schema, values);
        writeSet.Stage(new RowOp(exists ? RowOpKind.Update : RowOpKind.Insert, schema.Id, key, bytes));
    }

    /// <summary>
    /// Post-commit bookkeeping under the write lock: the tail timestamp for the next snapshot's
    /// downtime anchor, and the automatic snapshot trigger — every <c>Snapshots:IntervalTransactions</c>
    /// commits, or sooner once <c>Snapshots:IntervalBytes</c> of log have been appended since the last
    /// one. Without the byte trigger, a shard that commits rarely but in bulk (a border band's
    /// mirror, a blob-heavy table) never reached the count, never snapshotted, and never truncated
    /// its log. A snapshot failure must not fail the committed transaction — the commit is durable
    /// in the log regardless.
    /// </summary>
    private void AfterCommit(Timestamp timestamp, long recordBytes)
    {
        _tailTimestamp = timestamp;
        _commitsSinceSnapshot++;
        _bytesSinceSnapshot += recordBytes;
        var snapshots = _options.Snapshots;
        if (!snapshots.Enabled
            || (_commitsSinceSnapshot < snapshots.IntervalTransactions
                && (snapshots.IntervalBytes <= 0 || _bytesSinceSnapshot < snapshots.IntervalBytes)))
            return;
        try
        {
            // Only the cheap half runs here — this is under the write lock. The commit that crossed
            // the threshold writes the file on its way out, after releasing it.
            _deferredSnapshot = BeginSnapshot();
        }
        catch (Exception exception)
        {
            _commitsSinceSnapshot = 0; // Back off a full interval rather than failing every commit.
            _bytesSinceSnapshot = 0;
            LogMessages.SnapshotFailed(_logger, exception);
        }
    }

    /// <summary>
    /// Writes the snapshot an automatic trigger captured, now that the write lock is released. Runs
    /// on the committing thread rather than a background one, so a snapshot is still finished before
    /// the call that triggered it returns — what changes is that other transactions no longer wait
    /// for it.
    /// <para>
    /// A snapshot failure must never fail the transaction that triggered it: the commit is already
    /// durable in the log, and the snapshot is only an optimisation of replay.
    /// </para>
    /// </summary>
    private void CompleteDeferredSnapshot()
    {
        if (Interlocked.Exchange(ref _deferredSnapshot, null) is not { } pending)
            return;
        try
        {
            CompleteSnapshot(pending);
        }
        catch (Exception exception)
        {
            LogMessages.SnapshotFailed(_logger, exception);
        }
    }

    /// <summary>
    /// <see cref="CompleteDeferredSnapshot"/> for the asynchronous path (road-to-0.7 phase 41). On a
    /// local log it runs inline, as on the synchronous path. On a shipped log writing the snapshot
    /// means uploading it, so it runs on a thread of its own and the caller's reply never waits for
    /// an upload: the capture is a pin, and a snapshot is only an optimisation of replay.
    /// </summary>
    private void CompleteDeferredSnapshotAfterAwait()
    {
        if (Volatile.Read(ref _deferredSnapshot) is null)
            return;
        if (!_log.IsShipped)
        {
            CompleteDeferredSnapshot();
            return;
        }

        _ = Task.Factory.StartNew(
            static engine => ((MelangeEngine)engine!).CompleteDeferredSnapshot(),
            this,
            CancellationToken.None,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);
    }

    /// <summary>
    /// Hands an appended record to the inline appliers, the hot store first among them. One that
    /// throws has left its projection part-applied, at a record the log already holds: a store that
    /// cannot take a write (its disk failed or filled) cannot be trusted with the next. So the engine
    /// closes to writes, as a poisoned log does (EventId 1517, and the melange-log health check goes
    /// unhealthy so the host is rotated), and the caller hears the truth: the record was appended
    /// and is not acknowledged. A restart rebuilds the store from the log.
    /// </summary>
    private void ApplyAppended(CommitRecord record)
    {
        try
        {
            Appliers.NotifyAppended(record);
        }
        catch (Exception exception)
        {
            if (Interlocked.CompareExchange(ref _projectionFailure, exception, null) is null)
                LogMessages.ProjectionFailed(_logger, record.Lsn, exception);
            Volatile.Write(ref _closed, true);
            throw new CommitOutcomeUnknownException(
                $"LSN {record.Lsn} was appended to the commit log, but applying it to the hot store failed " +
                $"({exception.Message}), so this database now refuses writes until it restarts and rebuilds the " +
                "store from the log. The write may or may not become durable: read current state before retrying.",
                exception);
        }
    }

    private void NotifyCommitObservers(CommitRecord record)
    {
        foreach (var observer in _commitObservers)
        {
            try
            {
                observer.OnCommit(record);
            }
            catch (Exception exception)
            {
                // The transaction is durable; an observer failure must not undo or poison it.
                LogMessages.CommitObserverFailed(_logger, record.Lsn, exception);
            }
        }
    }

    /// <summary>
    /// The locked portion of a serialized reducer call: the body, the guards, the buffered append and
    /// the fan-out, all under the write lock. Returns with the record appended and not yet durable;
    /// the caller's tail waits for durability (the group-commit split: the next transaction's body
    /// runs while this one waits, which is what forms fsync batches) and then completes. An abort
    /// throws from here, its span ended.
    /// </summary>
    private ReducerCommit CommitSerialized(
        string reducerName,
        Identity caller,
        Action<ReducerContext> body,
        IReadOnlyList<object?>? arguments,
        ReadOnlyMemory<byte> encodedArguments,
        ConnectionId connectionId,
        ActivityContext parentContext,
        CallerClaims? claims)
    {
        var activity = _telemetry?.StartReducer(reducerName, caller, arguments, encodedArguments, parentContext);
        try
        {
            return CommitSerialized(activity, reducerName, caller, body, encodedArguments, connectionId, claims);
        }
        catch
        {
            activity?.Dispose();
            throw;
        }
    }

    private ReducerCommit CommitSerialized(
        Activity? activity,
        string reducerName,
        Identity caller,
        Action<ReducerContext> body,
        ReadOnlyMemory<byte> encodedArguments,
        ConnectionId connectionId,
        CallerClaims? claims)
    {
        activity?.SetTag("melange.isolation", "serialized");
        ulong committedLsn = 0;
        var commitMs = 0d;
        var postCommitMs = 0d;
        double committedBodyMs;
        double lockedMs;
        long started;
        int rowCount;
        lock (_writeLock)
        {
            ThrowIfClosed(reducerName);
            using var busy = TrackWriteLockBusy();
            // Read inside the lock: waiting for the lock is not holding it, and billing the wait
            // to this transaction would blame the queue on whoever happened to be last in it.
            started = Stopwatch.GetTimestamp();
            var timestamp = Timestamp.FromDateTimeOffset(_time.GetUtcNow());
            var writeSet = new WriteSet();
            var random = CreateRandom(reducerName, caller, timestamp);
            var stage = _sequencer.BeginStage();
            var events = new EventStage(_options.Events);
            var context = new ReducerContext(caller, connectionId, timestamp, random, new TransactionDb(Schema, HotStore, writeSet, stage, _tableGuard), events, claims);

            IReadOnlyList<RowOp> ops;
            // Measured directly rather than as (total - commit): everything after the append —
            // commit observers, applier notification, an automatic snapshot — is inside the same
            // span, and subtracting would charge all of it to the module's reducer body. Declared
            // out here so the abort path can report it too; null there means the body itself is
            // what threw.
            var bodyStarted = Stopwatch.GetTimestamp();
            double? bodyMs = null;
            try
            {
                body(context);
                bodyMs = Elapsed(bodyStarted);
                ops = writeSet.ToOps();
                RunCommitGuards(reducerName, ops, CommitOrigin.Reducer);
            }
            catch (Exception exception)
            {
                // Abort: nothing was appended, the write set is discarded, and the allocation stage
                // was never committed — zero trace, no consumed AutoInc value. The write lock was
                // still held for the whole of it, so a slow abort is reported exactly like a slow
                // commit.
                var outcome = exception is RejectedException ? "rejected" : "abort";
                // The part before the whole: reading the body's clock after the transaction's would
                // let the work between the two readings push a trivial abort's body past its own
                // duration.
                var abortedBodyMs = bodyMs ?? Elapsed(bodyStarted);
                var abortedAfter = Elapsed(started);
                activity?.SetTag("melange.outcome", outcome);
                activity?.SetTag("melange.writeset.rows", 0);
                activity?.SetStatus(ActivityStatusCode.Error, exception.Message);
                _telemetry?.RecordTransaction(reducerName, outcome, abortedAfter, 0);
                // An abort has no durability wait, so its whole is its locked portion.
                if (abortedAfter > _options.Telemetry.SlowReducerMs)
                    WarnSlowAbort(activity, reducerName, outcome, abortedAfter, abortedBodyMs, abortedAfter, Isolation.Serialized);
                throw;
            }

            if (ops.Count > 0 || events.Events is { Count: > 0 })
            {
                using var commit = _telemetry?.StartCommit();
                var commitStarted = Stopwatch.GetTimestamp();
                var record = _log.Append(new CommitRequest(timestamp, caller, reducerName, encodedArguments, ops, events.Events));
                commitMs = Elapsed(commitStarted);
                _telemetry?.RecordCommitDuration(commitMs);
                commit?.SetTag("melange.lsn", (long)record.Lsn);
                commit?.SetTag("melange.writeset.bytes", record.SerializedLength);
                var postCommitStarted = Stopwatch.GetTimestamp();
                stage.Commit();
                NotifyCommitObservers(record);
                ApplyAppended(record);
                AfterCommit(timestamp, record.SerializedLength);
                postCommitMs = Elapsed(postCommitStarted);
                committedLsn = record.Lsn;
            }

            rowCount = ops.Count;
            committedBodyMs = bodyMs.GetValueOrDefault();
            lockedMs = Elapsed(started);
        }

        // The commit point is the caller's tail, outside the lock: the record is buffered, and the
        // tail is where it becomes durable. Everything ordering-sensitive (observers before the
        // store applied, the store applied before the lock released) already happened; only the
        // caller's return gates on durability. A durability failure throws there: the transaction
        // is reported failed even though the in-memory projection applied it, and the poisoned log
        // stops every later commit until a restart reconverges state from the durable prefix.
        return new ReducerCommit(
            activity, reducerName, Isolation.Serialized, started, started, committedLsn, rowCount, committedBodyMs, commitMs, postCommitMs, lockedMs);
    }

    /// <summary>
    /// Invokes a reducer body under <see cref="Isolation.Snapshot"/>: the body runs <em>outside</em>
    /// the write lock against an <see cref="IHotStoreReadView"/> pinned at one LSN, and only the
    /// commit — reconcile, the guards, the append, and the post-commit fan-out — serializes.
    /// <para>
    /// Two things differ from the serialized path beyond where the lock sits, and both are forced by
    /// the body no longer being alone. AutoInc ids are <b>reserved as allocated</b> rather than
    /// staged, because two concurrent bodies staging against one sequence hand out the same id. And
    /// the write set is <b>reconciled</b> against committed state before the guards see it, because
    /// the body decided against a view that may since have moved: an update of a row someone deleted
    /// becomes an insert, a delete of a row already gone drops. Reconcile fixes op shape, never op
    /// value — it cannot rescue a lost increment, which is why the eligibility rule on
    /// <see cref="Isolation"/> is the feature's first documentation and not its last.
    /// </para>
    /// </summary>
    private ReducerCommit CommitSnapshot(
        string reducerName,
        Identity caller,
        Action<ReducerContext> body,
        ReadOnlyMemory<byte> encodedArguments,
        ConnectionId connectionId,
        ActivityContext parentContext,
        IReadViewSource source,
        CallerClaims? claims)
    {
        var activity = _telemetry?.StartReducer(reducerName, caller, arguments: null, encodedArguments, parentContext);
        try
        {
            return CommitSnapshot(activity, reducerName, caller, body, encodedArguments, connectionId, source, claims);
        }
        catch
        {
            activity?.Dispose();
            throw;
        }
    }

    private ReducerCommit CommitSnapshot(
        Activity? activity,
        string reducerName,
        Identity caller,
        Action<ReducerContext> body,
        ReadOnlyMemory<byte> encodedArguments,
        ConnectionId connectionId,
        IReadViewSource source,
        CallerClaims? claims)
    {
        activity?.SetTag("melange.isolation", "snapshot");
        var started = Stopwatch.GetTimestamp();

        // What the body sees. The log record gets its own timestamp at append time below: a body
        // that ran for 200 ms would otherwise stamp a record 200 ms older than one a serialized
        // transaction appended meanwhile, putting the log's timestamps out of order against its own
        // LSNs. The body still wants a stable start-of-transaction clock — a scheduled sweep derives
        // its next fire from it, and deriving that from commit time would drift the cadence by
        // however long the body happened to take.
        var bodyTimestamp = Timestamp.FromDateTimeOffset(_time.GetUtcNow());
        var writeSet = new WriteSet();
        var random = CreateRandom(reducerName, caller, bodyTimestamp);
        var stage = _sequencer.BeginStage(reserveEagerly: true);
        var events = new EventStage(_options.Events);

        IReadOnlyList<RowOp> ops;
        var bodyStarted = Stopwatch.GetTimestamp();
        double? bodyMs = null;
        try
        {
            // Opened under the write lock for an instant, so the pin cannot straddle a multi-table
            // commit; disposed before the lock is taken for this transaction's own commit: the pin
            // is the body's, and holding it across the commit would keep versions alive for no reader.
            using (var view = OpenPinned(source))
            {
                var context = new ReducerContext(
                    caller,
                    connectionId,
                    bodyTimestamp,
                    random,
                    new TransactionDb(Schema, view, writeSet, stage, _tableGuard),
                    events,
                    claims);
                body(context);
            }

            bodyMs = Elapsed(bodyStarted);
            ops = writeSet.ToOps();
        }
        catch (Exception exception)
        {
            // Aborted in the body, which held no lock — so unlike a serialized abort this one
            // stalled nobody, and the locked portion it reports is zero.
            ReportAbort(activity, reducerName, exception, Elapsed(started), bodyMs ?? Elapsed(bodyStarted), lockedMs: 0);
            throw;
        }

        ulong committedLsn = 0;
        var commitMs = 0d;
        var postCommitMs = 0d;
        var lockedStarted = Stopwatch.GetTimestamp();
        double lockedMs;
        try
        {
            lock (_writeLock)
            {
                // The body already ran against a pinned view; refusing here discards that work and
                // commits nothing, which is the right trade against a commit landing after the
                // announced flush.
                ThrowIfClosed(reducerName);
                // Measured from inside: waiting for the lock is not holding it, and billing the wait
                // to this transaction would blame the queue on whoever happened to be last in it.
                using var busy = TrackWriteLockBusy();
                lockedStarted = Stopwatch.GetTimestamp();
                ops = ReconcileOps(ops);
                RunCommitGuards(reducerName, ops, CommitOrigin.Reducer);
                if (ops.Count > 0 || events.Events is { Count: > 0 })
                {
                    using var commit = _telemetry?.StartCommit();
                    var commitStarted = Stopwatch.GetTimestamp();
                    var record = _log.Append(new CommitRequest(
                        Timestamp.FromDateTimeOffset(_time.GetUtcNow()), caller, reducerName, encodedArguments, ops, events.Events));
                    commitMs = Elapsed(commitStarted);
                    _telemetry?.RecordCommitDuration(commitMs);
                    commit?.SetTag("melange.lsn", (long)record.Lsn);
                    commit?.SetTag("melange.writeset.bytes", record.SerializedLength);
                    var postCommitStarted = Stopwatch.GetTimestamp();
                    stage.Commit();
                    NotifyCommitObservers(record);
                    ApplyAppended(record);
                    AfterCommit(record.Timestamp, record.SerializedLength);
                    postCommitMs = Elapsed(postCommitStarted);
                    committedLsn = record.Lsn;
                }

                lockedMs = Elapsed(lockedStarted);
            }
        }
        catch (Exception exception)
        {
            // A guard rejected or the append failed (a failed batch fsync covering this record is
            // the tail's, in FailDurabilityWait, reported the same way). The body's work is
            // discarded; the ids it reserved are not returned to the sequence, which is what
            // "unique, not dense" buys.
            ReportAbort(activity, reducerName, exception, Elapsed(started), bodyMs.GetValueOrDefault(), Elapsed(lockedStarted));
            throw;
        }

        // The commit point is the caller's tail, outside the lock — the group-commit split; see
        // CommitSerialized, which explains why only the caller's return (never the fan-out
        // ordering) gates on it.
        return new ReducerCommit(
            activity, reducerName, Isolation.Snapshot, started, lockedStarted, committedLsn, ops.Count, bodyMs.GetValueOrDefault(), commitMs, postCommitMs, lockedMs);
    }

    /// <summary>
    /// One attempt's <see cref="ReducerContext.Random"/>. The sequence is taken here, before the body,
    /// so an attempt that aborts still consumes one — a retry is a new attempt and draws new numbers.
    /// Called before the AutoInc stage opens, so a provider that throws has reserved no ids.
    /// </summary>
    private Random CreateRandom(string reducerName, Identity caller, Timestamp timestamp)
    {
        var sequence = unchecked((ulong)Interlocked.Increment(ref _randomSequence));
        return _randomProvider.Create(new ReducerRandomSeed(reducerName, caller, timestamp, sequence))
            ?? throw new InvalidOperationException(
                $"{_randomProvider.GetType().Name}.Create returned null for reducer '{reducerName}'; an IReducerRandomProvider must return a Random.");
    }

    /// <summary>Shared abort reporting for the snapshot path's two failure points.</summary>
    private void ReportAbort(
        Activity? activity,
        string reducerName,
        Exception exception,
        double elapsed,
        double bodyMs,
        double lockedMs)
    {
        var outcome = exception is RejectedException ? "rejected" : "abort";
        activity?.SetTag("melange.outcome", outcome);
        activity?.SetTag("melange.writeset.rows", 0);
        activity?.SetStatus(ActivityStatusCode.Error, exception.Message);
        _telemetry?.RecordTransaction(reducerName, outcome, elapsed, 0);
        if (lockedMs > _options.Telemetry.SlowReducerMs)
            WarnSlowAbort(activity, reducerName, outcome, elapsed, bodyMs, lockedMs, Isolation.Snapshot);
    }

    /// <summary>
    /// Reports one over-threshold transaction split into the parts that fail for different reasons:
    /// a wide body is the module's problem, a slow commit is the disk's, and a slow post-commit is
    /// an observer or an automatic snapshot. Undifferentiated, the same warning covers all three and
    /// tells the reader only where to start looking.
    /// </summary>
    private void WarnSlowReducer(
        Activity? activity,
        string reducerName,
        string firedMeasure,
        double elapsed,
        double bodyMs,
        double commitMs,
        double? fsyncMs,
        double postCommitMs,
        int rows,
        double lockedMs,
        Isolation isolation)
    {
        if (activity is not null)
        {
            var tags = new ActivityTagsCollection
            {
                ["melange.duration_ms"] = elapsed,
                ["melange.body_ms"] = bodyMs,
                ["melange.commit_ms"] = commitMs,
                ["melange.post_commit_ms"] = postCommitMs,
                ["melange.writeset.rows"] = rows,
                // The portion that held the write lock — the number an alert about global write
                // latency wants. It is *not* melange.duration_ms on a serialized transaction: the
                // durability wait happens after the lock is released, so the two differ by exactly
                // that wait. On a snapshot one the gap is the body, which is the stall the level
                // removed.
                ["melange.locked_ms"] = lockedMs,
                // Which of the two crossed the threshold, since the isolation levels fire on
                // different ones. Carried so a span reader need not re-derive the rule.
                ["melange.fired_measure"] = firedMeasure,
                ["melange.isolation"] = IsolationTag(isolation),
            };
            // The durability wait this caller actually experienced — under group commit that is
            // the batch's cost from this transaction's seat, not a private fsync. Absent, not
            // zero, when the policy defers durability off the commit path entirely (Interval,
            // OsBuffered): there was no wait to attribute, and a zero would read as "the disk
            // was instant".
            if (fsyncMs is { } fsync)
                tags["melange.fsync_ms"] = fsync;
            activity.AddEvent(new ActivityEvent("melange.slow_reducer", tags: tags));
        }

        var threshold = _options.Telemetry.SlowReducerMs;
        var tag = IsolationTag(isolation);
        if (fsyncMs is { } inlineFsync)
            LogMessages.SlowReducer(_logger, reducerName, firedMeasure, elapsed, threshold, bodyMs, commitMs, inlineFsync, postCommitMs, rows, lockedMs, tag);
        else
            LogMessages.SlowReducerDeferredFsync(_logger, reducerName, firedMeasure, elapsed, threshold, bodyMs, commitMs, postCommitMs, rows, lockedMs, tag);
    }

    private static string IsolationTag(Isolation isolation) =>
        isolation == Isolation.Snapshot ? "snapshot" : "serialized";

    /// <summary>
    /// Reports one over-threshold transaction that aborted. For a serialized transaction, rolling
    /// back costs nothing and buys nothing: the write lock was held for the full duration either
    /// way, so a reducer that walks five thousand rows and then rejects the move stalls every other
    /// writer exactly as long as one that commits. For a snapshot transaction that threw in its
    /// body, the locked portion is zero and it stalled nobody — which is why the threshold is on
    /// <paramref name="lockedMs"/> and not on the total. Only the parts that happened are reported —
    /// there is no commit, no fsync, and no post-commit to attribute, and zeroes would invite the
    /// reader to average them.
    /// </summary>
    private void WarnSlowAbort(
        Activity? activity,
        string reducerName,
        string outcome,
        double elapsed,
        double bodyMs,
        double lockedMs,
        Isolation isolation)
    {
        activity?.AddEvent(new ActivityEvent(
            "melange.slow_reducer",
            tags: new ActivityTagsCollection
            {
                ["melange.duration_ms"] = elapsed,
                ["melange.body_ms"] = bodyMs,
                ["melange.outcome"] = outcome,
                ["melange.writeset.rows"] = 0,
                ["melange.locked_ms"] = lockedMs,
                ["melange.isolation"] = IsolationTag(isolation),
            }));
        LogMessages.SlowReducerAborted(
            _logger, reducerName, elapsed, outcome, _options.Telemetry.SlowReducerMs, bodyMs, lockedMs, IsolationTag(isolation));
    }

    private static double Elapsed(long startedTimestamp) =>
        Stopwatch.GetElapsedTime(startedTimestamp).TotalMilliseconds;

    private static partial class LogMessages
    {
        /// <summary>
        /// 1103: <c>HotStore:Engine = Faster</c>, the paged store's name before 0.6, still in use.
        /// It runs the paged store, as it always did; the warning is what lets an operator find the
        /// old name before 0.7 removes it. Once per store created, so a cluster node logs it per shard.
        /// </summary>
        [LoggerMessage(
            EventId = 1103,
            EventName = "FasterEngineAlias",
            Level = LogLevel.Warning,
            Message = "HotStore:Engine is 'Faster', the paged store's name before 0.6; it selects the paged store (MelangeLog). " +
                      "Set HotStore:Engine to 'Paged', or leave it at 'Auto': 'Faster' stops being accepted in 0.7.")]
        public static partial void FasterEngineAlias(ILogger logger);

        // Source-generated rather than LoggerMessage.Define like its siblings below: the split
        // carries more than the six type arguments Define offers, and every part has to stay a
        // structured field or an alert cannot key on the actionable half.

        /// <summary>
        /// 1003, in-line fsync: the whole split, including what durability cost.
        /// <para>
        /// <c>DurationMs</c> is the whole transaction; <c>LockedMs</c> is the portion that held the
        /// write lock, which is the part that is global write latency. Both are always printed, and
        /// <c>FiredMeasure</c> names which of them crossed the threshold — because the two isolation
        /// levels deliberately fire on different ones.
        /// </para>
        /// <para>
        /// Under <c>Isolation.Serialized</c> the threshold is the total: the body ran under the lock,
        /// and the durability wait after it is latency this caller paid. The two are <em>not</em>
        /// equal there — they differ by exactly that wait, which happens outside the lock so the next
        /// transaction's body can run while this one waits (the batching that forms fsync groups).
        /// Under <c>Isolation.Snapshot</c> the threshold is the locked portion alone, since a long
        /// body is what that isolation level exists to allow; the gap between the two is then exactly
        /// the stall the level removed, which is what makes a 500 ms serialized transaction and a
        /// 500 ms snapshot one distinguishable on the line rather than only in a trace.
        /// </para>
        /// </summary>
        [LoggerMessage(
            EventId = 1003,
            EventName = "SlowReducer",
            Level = LogLevel.Warning,
            Message = "Reducer '{Reducer}' exceeded Telemetry:SlowReducerMs ({ThresholdMs}ms) on {FiredMeasure} — " +
                      "{Isolation} isolation, {DurationMs:F1}ms in total, write lock held {LockedMs:F1}ms, body " +
                      "{BodyMs:F1}ms, commit {CommitMs:F1}ms (fsync {FsyncMs:F1}ms), post-commit " +
                      "{PostCommitMs:F1}ms, {Rows} row ops.")]
        public static partial void SlowReducer(
            ILogger logger,
            string reducer,
            string firedMeasure,
            double durationMs,
            int thresholdMs,
            double bodyMs,
            double commitMs,
            double fsyncMs,
            double postCommitMs,
            int rows,
            double lockedMs,
            string isolation);

        /// <summary>
        /// 1003 under a deferred fsync policy. The flush happened on a timer thread or not at all,
        /// so there is no fsync field: omitting it says "not measured here", where a zero would say
        /// "the disk was instant". Same event id — alerts key on 1003 — but its own event name,
        /// because "this deployment defers durability" is itself worth reading off the line.
        /// </summary>
        [LoggerMessage(
            EventId = 1003,
            EventName = "SlowReducerDeferredFsync",
            Level = LogLevel.Warning,
            Message = "Reducer '{Reducer}' exceeded Telemetry:SlowReducerMs ({ThresholdMs}ms) on {FiredMeasure} — " +
                      "{Isolation} isolation, {DurationMs:F1}ms in total, write lock held {LockedMs:F1}ms, body " +
                      "{BodyMs:F1}ms, commit {CommitMs:F1}ms (fsync deferred by CommitLog:FsyncPolicy), " +
                      "post-commit {PostCommitMs:F1}ms, {Rows} row ops.")]
        public static partial void SlowReducerDeferredFsync(
            ILogger logger,
            string reducer,
            string firedMeasure,
            double durationMs,
            int thresholdMs,
            double bodyMs,
            double commitMs,
            double postCommitMs,
            int rows,
            double lockedMs,
            string isolation);

        /// <summary>
        /// 1003 for a transaction that aborted. Nothing was appended, so there is no commit, fsync,
        /// or post-commit field. <c>Outcome</c> separates a bug (<c>abort</c>) from an ordinary
        /// refusal (<c>rejected</c>) that happened to be expensive.
        /// <para>
        /// A serialized transaction held the lock for its whole duration whether it committed or
        /// not, so <c>LockedMs</c> equals <c>DurationMs</c> there. A snapshot transaction that threw
        /// in its body held nothing — it does not reach this warning at all, since the threshold is
        /// on the locked portion; one that was rejected by a guard reports only the commit attempt.
        /// </para>
        /// </summary>
        [LoggerMessage(
            EventId = 1003,
            EventName = "SlowReducerAborted",
            Level = LogLevel.Warning,
            Message = "Reducer '{Reducer}' held the write lock {LockedMs:F1}ms and then {Outcome}, over the " +
                      "Telemetry:SlowReducerMs threshold of {ThresholdMs}ms — {Isolation} isolation, " +
                      "{DurationMs:F1}ms in total, body {BodyMs:F1}ms, nothing appended.")]
        public static partial void SlowReducerAborted(
            ILogger logger,
            string reducer,
            double durationMs,
            string outcome,
            int thresholdMs,
            double bodyMs,
            double lockedMs,
            string isolation);

        /// <summary>
        /// 1004: a reducer declared <c>Isolation.Snapshot</c> but the configured hot store offers no
        /// pinned reads, so it ran serialized instead. Once per engine — the point is that the
        /// degradation is stated, not that every call restates it.
        /// </summary>
        [LoggerMessage(
            EventId = 1004,
            EventName = "SnapshotIsolationUnavailable",
            Level = LogLevel.Warning,
            Message = "A reducer declared Isolation.Snapshot but the configured hot store '{Store}' does not " +
                      "implement IReadViewSource, so snapshot-isolated reducers on this engine run serialized " +
                      "and hold the write lock for their whole body. They remain correct; they are not faster. " +
                      "This is reported once.")]
        public static partial void SnapshotIsolationUnavailable(ILogger logger, string store);

        private static readonly Action<ILogger, ulong, Exception?> CommitObserverFailedMessage =
            LoggerMessage.Define<ulong>(
                LogLevel.Error,
                new EventId(1005, "CommitObserverFailed"),
                "A commit observer threw for LSN {Lsn}; the transaction is committed and unaffected.");

        public static void CommitObserverFailed(ILogger logger, ulong lsn, Exception failure) =>
            CommitObserverFailedMessage(logger, lsn, failure);

        private static readonly Action<ILogger, string, ulong, Exception?> ShapeMigratedMessage =
            LoggerMessage.Define<string, ulong>(
                LogLevel.Warning,
                new EventId(1006, "ShapeMigrated"),
                "Additive schema migration: {Changes}. Existing rows were rebuilt under the new shape; " +
                "the new shape governs from LSN {MarkerLsn}. Automatic must never mean silent — this is that line.");

        public static void ShapeMigrated(ILogger logger, string changes, ulong markerLsn) =>
            ShapeMigratedMessage(logger, changes, markerLsn, null);

        private static readonly Action<ILogger, int, long, long, long, long, string, Exception?> ResidencyReportMessage =
            LoggerMessage.Define<int, long, long, long, long, string>(
                LogLevel.Information,
                new EventId(1501, "ResidencyReport"),
                "Residency report: {ResidentTables} resident table(s) holding {ResidentBytes} bytes, " +
                "{OverheadBytes} bytes of paged-table bookkeeping, buffer-pool cap {BufferPoolBytes} bytes — " +
                "total declared footprint {TotalBytes} bytes.{Tables}");

        public static void ResidencyReport(
            ILogger logger, int residentTables, long residentBytes, long overheadBytes, long bufferPoolBytes, long totalBytes, string tables) =>
            ResidencyReportMessage(logger, residentTables, residentBytes, overheadBytes, bufferPoolBytes, totalBytes, tables, null);

        private static readonly Action<ILogger, ulong, string, Exception?> SnapshotWrittenMessage =
            LoggerMessage.Define<ulong, string>(
                LogLevel.Information,
                new EventId(1502, "SnapshotWritten"),
                "Snapshot captured at LSN {Lsn} to '{Path}'.");

        public static void SnapshotWritten(ILogger logger, ulong lsn, string path) =>
            SnapshotWrittenMessage(logger, lsn, path, null);

        private static readonly Action<ILogger, ulong, ulong, string, ulong, ulong, long, Exception?> LogTruncatedMessage =
            LoggerMessage.Define<ulong, ulong, string, ulong, ulong, long>(
                LogLevel.Information,
                new EventId(1503, "LogTruncated"),
                "Commit log truncated up to LSN {Floor} behind the snapshot at LSN {SnapshotLsn}; " +
                "governing floor '{FloorName}' at LSN {FloorLsn}, {PinnedRecords} record(s) behind " +
                "the head. Log file is now {LogBytes} byte(s).");

        public static void LogTruncated(
            ILogger logger, ulong floor, ulong snapshotLsn, string floorName, ulong floorLsn, ulong pinnedRecords, long logBytes) =>
            LogTruncatedMessage(logger, floor, snapshotLsn, floorName, floorLsn, pinnedRecords, logBytes, null);

        private static readonly Action<ILogger, string, ulong, ulong, ulong, ulong, long, Exception?> LogTruncationPinnedMessage =
            LoggerMessage.Define<string, ulong, ulong, ulong, ulong, long>(
                LogLevel.Information,
                new EventId(1510, "LogTruncationPinned"),
                "Commit log truncation removed nothing: floor '{FloorName}' at LSN {FloorLsn} holds " +
                "the base at LSN {BaseLsn}, with the head at LSN {HeadLsn} — {PinnedRecords} " +
                "record(s), {LogBytes} byte(s) pinned. Everything older than the floor stays on " +
                "disk until that holder checkpoints past it.");

        public static void LogTruncationPinned(
            ILogger logger, string floorName, ulong floorLsn, ulong baseLsn, ulong headLsn, ulong pinnedRecords, long logBytes) =>
            LogTruncationPinnedMessage(logger, floorName, floorLsn, baseLsn, headLsn, pinnedRecords, logBytes, null);

        private static readonly Action<ILogger, string, ulong, Exception?> ShapeAdoptedMessage =
            LoggerMessage.Define<string, ulong>(
                LogLevel.Warning,
                new EventId(1008, "ShapeAdopted"),
                "This boot adopted the running code's schema as the meaning of every record already in " +
                "'{Directory}' (up to LSN {HeadLsn}): no melange.shape sidecar existed, and rows carry no " +
                "self-description, so there is no other possible reading. That is correct only if this " +
                "deployment booted its previous schema once before changing it — the upgrade rule in " +
                "docs/MIGRATION.md. If the schema changed in the same deploy, the tables that changed are " +
                "being mis-read right now: rewrite only those tables' rows through POST /melange/bulk, which " +
                "never reads the old bytes (it needs Bulk:Enabled on and the caller's Bulk:OwnerRole claim). " +
                "Schema:AllowAdoption was set to allow this; turn it back off.");

        public static void ShapeAdopted(ILogger logger, string directory, ulong headLsn) =>
            ShapeAdoptedMessage(logger, directory, headLsn, null);

        private static readonly Action<ILogger, int, string, Exception?> ShapeTiersRecordedMessage =
            LoggerMessage.Define<int, string>(
                LogLevel.Information,
                new EventId(1009, "ShapeTiersRecorded"),
                "Recorded the tier of {Count} table(s) in the shape sidecar under '{Directory}', which predates tier " +
                "recording, taking each from the running code. From here on a changed tier is detected at boot. " +
                "Correct only if this deploy did not also change a table's tier — the same rule as the sidecar's own adoption.");

        public static void ShapeTiersRecorded(ILogger logger, int count, string directory) =>
            ShapeTiersRecordedMessage(logger, count, directory, null);

        private static readonly Action<ILogger, int, string, int, Exception?> ShapeUniqueRecordedMessage =
            LoggerMessage.Define<int, string, int>(
                LogLevel.Information,
                new EventId(1010, "ShapeUniqueRecorded"),
                "Recorded the [Unique] columns of {Count} table(s) in the shape sidecar under '{Directory}', which predates " +
                "uniqueness recording, after checking {Columns} unique column(s) against their existing rows and finding no " +
                "duplicates. From here on a newly declared [Unique] is checked once, at the boot that adds it.");

        public static void ShapeUniqueRecorded(ILogger logger, int tables, int columns, string directory) =>
            ShapeUniqueRecordedMessage(logger, tables, directory, columns, null);

        private static readonly Action<ILogger, string, ulong, int, Exception?> WarmStartedMessage =
            LoggerMessage.Define<string, ulong, int>(
                LogLevel.Information,
                new EventId(1014, "EngineWarmStarted"),
                "Took over '{LogDirectory}' from a replica's projection at LSN {AppliedLsn}, replaying {Replayed} record(s) instead of recovering from the snapshot.");

        public static void WarmStarted(ILogger logger, string directory, ulong applied, int replayed) =>
            WarmStartedMessage(logger, directory, applied, replayed, null);

        private static readonly Action<ILogger, string, ulong, string, Exception?> WarmStartRefusedMessage =
            LoggerMessage.Define<string, ulong, string>(
                LogLevel.Warning,
                new EventId(1015, "EngineWarmStartRefused"),
                "A replica's projection of '{LogDirectory}' at LSN {AppliedLsn} was not used because {Reason}; recovering from the snapshot instead.");

        public static void WarmStartRefused(ILogger logger, string directory, ulong applied, string reason) =>
            WarmStartRefusedMessage(logger, directory, applied, reason, null);

        private static readonly Action<ILogger, Guid, ulong, string, DateTimeOffset, DateTimeOffset, Exception?> CloneProvenanceMessage =
            LoggerMessage.Define<Guid, ulong, string, DateTimeOffset, DateTimeOffset>(
                LogLevel.Information,
                new EventId(1804, "CloneProvenance"),
                "This world is a clone of epoch {SourceEpoch} at LSN {SourceHeadLsn}, from archive " +
                "'{Archive}' captured {CapturedAt:u}, cloned {ClonedAt:u}. It is a separate world: its " +
                "subscriber checkpoints were dropped, and it needs its own Postgres schema and its own fleet.");

        public static void CloneProvenance(
            ILogger logger, Guid sourceEpoch, ulong sourceHeadLsn, string archive, DateTimeOffset capturedAt, DateTimeOffset clonedAt) =>
            CloneProvenanceMessage(logger, sourceEpoch, sourceHeadLsn, archive, capturedAt, clonedAt, null);

        private static readonly Action<ILogger, Exception?> SnapshotFailedMessage =
            LoggerMessage.Define(
                LogLevel.Error,
                new EventId(1504, "SnapshotFailed"),
                "Automatic snapshot failed; the committed transaction is durable and unaffected. " +
                "The next attempt is one full Snapshots:IntervalTransactions (or IntervalBytes) away.");

        public static void SnapshotFailed(ILogger logger, Exception failure) =>
            SnapshotFailedMessage(logger, failure);

        private static readonly Action<ILogger, ulong, Exception?> ProjectionFailedMessage =
            LoggerMessage.Define<ulong>(
                LogLevel.Critical,
                new EventId(1517, "HotStoreApplyFailed"),
                "Applying LSN {Lsn} to the hot store failed after it was appended to the commit log. The store may hold " +
                "part of that transaction, so this database refuses every write from now on and its melange-log health " +
                "check reports unhealthy; restart it, and the store rebuilds from the commit log. Reads until then may " +
                "see the partial transaction.");

        public static void ProjectionFailed(ILogger logger, ulong lsn, Exception failure) =>
            ProjectionFailedMessage(logger, lsn, failure);

        private static readonly Action<ILogger, ulong, Exception?> SnapshotAlreadyRunningMessage =
            LoggerMessage.Define<ulong>(
                LogLevel.Debug,
                new EventId(1509, "SnapshotAlreadyRunning"),
                "Snapshot at LSN {Lsn} skipped: another snapshot is still writing. Snapshots write " +
                "outside the write lock, so an interval short enough to overlap one is the signal — " +
                "raise Snapshots:IntervalTransactions (or IntervalBytes) rather than treating this as an error.");

        public static void SnapshotAlreadyRunning(ILogger logger, ulong lsn) =>
            SnapshotAlreadyRunningMessage(logger, lsn, null);

        private static readonly Action<ILogger, string, Guid, Guid, Exception?> StaleSnapshotIgnoredMessage =
            LoggerMessage.Define<string, Guid, Guid>(
                LogLevel.Warning,
                new EventId(1506, "StaleSnapshotIgnored"),
                "Snapshot '{Path}' belongs to log epoch {SnapshotEpoch}, not the current epoch {LogEpoch}; " +
                "ignored and recovery replays the full log.");

        public static void StaleSnapshotIgnored(ILogger logger, string path, Guid snapshotEpoch, Guid logEpoch) =>
            StaleSnapshotIgnoredMessage(logger, path, snapshotEpoch, logEpoch, null);
    }
}

/// <summary>One bulk-ingested row: a table name and boxed column values keyed by column name.</summary>
public readonly record struct BulkRow(string Table, IReadOnlyDictionary<string, object?> Columns);
