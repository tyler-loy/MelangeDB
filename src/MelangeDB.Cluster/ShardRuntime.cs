using System.Text.Json;
using MelangeDB.Core;
using MelangeDB.Server;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MelangeDB.Cluster;

/// <summary>
/// The durable saga record a handoff marker carries in its log arguments. On an import marker,
/// <see cref="FromShard"/> is <see cref="NoOrigin"/> for a first-entry transfer (the player had
/// no rows anywhere yet), which is what tells the destination's reconciler there is no origin to
/// wait on before settling.
/// </summary>
internal sealed record HandoffMarker(string HandoffId, string PlayerHex, ulong FromShard, ulong ToShard, WireOp[]? Rows)
{
    public const ulong NoOrigin = ulong.MaxValue;
}

/// <summary>
/// The durable form of the borrowed-row registry: the registry's full state, consistent at
/// <see cref="Lsn"/> of log epoch <see cref="Epoch"/>. Border records below a snapshot's
/// truncation base are gone while their rows survive in the snapshot, so the registry cannot be
/// rebuilt from the log alone — this sidecar is its snapshot, and recovery is sidecar plus log
/// tail, exactly the engine's own snapshot-plus-replay pattern.
/// </summary>
internal sealed record BorrowedSidecar(Guid Epoch, ulong Lsn, BorrowedSidecar.Entry[] Rows)
{
    public sealed record Entry(uint Table, byte[] Key, ulong Owner);
}

/// <summary>Reserved reducer names for cluster-internal log records.</summary>
internal static class ClusterRecordNames
{
    public const string Replica = "melange/replica";
    public const string Border = "melange/border";
    public const string BorderReset = "melange/border-reset";
    public const string HandoffFreeze = "melange/handoff-freeze";
    public const string HandoffImport = "melange/handoff-import";
    public const string HandoffRelease = "melange/handoff-release";
    public const string HandoffAbort = "melange/handoff-abort";
    public const string HandoffSettled = "melange/handoff-settled";
}

/// <summary>
/// One shard, alive on the node that owns it: its own engine (and therefore its own commit log —
/// one log per shard, no global order), its own reducer host, its own scheduler (timers are rows
/// in this log, so they fire here and only here), its own transport for gateway-routed clients,
/// and the origin/destination halves of the handoff saga, recoverable because every step appended
/// a marker to this log before it was acknowledged.
/// </summary>
internal sealed partial class ShardRuntime : IDisposable
{
    private static readonly Identity ClusterCaller = Identity.Hash("melange/cluster");

    private readonly Lock _handoffLock = new();
    private readonly HashSet<(TableId Table, RowKey Key)> _frozenRows = [];
    private readonly Dictionary<string, (HandoffMarker Marker, ulong Lsn)> _pendingFreezes = new(StringComparer.Ordinal);
    private readonly HashSet<string> _importedHandoffs = new(StringComparer.Ordinal);
    private readonly Dictionary<string, (HandoffMarker Marker, ulong Lsn)> _unsettledImports = new(StringComparer.Ordinal);
    private readonly IHandoffSet? _handoffSet;
    private readonly IShardStrategy? _strategy;

    /// <summary>
    /// Serializes ownership <em>decisions</em> — border applies versus handoff imports — so a
    /// border op can never judge a row "not owned here" concurrently with the import that makes it
    /// owned. Never taken by the commit guard (which runs under the engine's write lock), so the
    /// lock order is always ownership lock then engine lock, never the reverse.
    /// </summary>
    private readonly Lock _ownershipLock = new();

    /// <summary>
    /// The read-only border copies this shard holds, keyed to the owning shard. Concurrent because
    /// the commit guard reads it under the engine's write lock while appliers mutate it under
    /// <see cref="_ownershipLock"/>.
    /// </summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<(TableId Table, RowKey Key), ulong> _borrowedRows = new();
    private readonly ILogger _logger;

    /// <summary>The replica cursor this shard was promoted from (phase 30 step 2e); null after a cold open.</summary>
    internal ulong? WarmStartedFrom => Engine.WarmStartedFrom;

    public ShardRuntime(
        ShardKey shard,
        long fencingToken,
        ushort originator,
        IShardStore shardStore,
        string scratchDirectory,
        string nodeName,
        SchemaRegistry schema,
        ReducerRegistry reducers,
        IServiceProvider services,
        IOptionsMonitor<MelangeDbOptions> options,
        Func<bool> leaseValid,
        ILoggerFactory loggerFactory,
        TimeProvider time,
        MelangeAuthenticator authenticator,
        MelangeSessions sessions,
        Func<WarmStart?>? warmStart = null)
    {
        Shard = shard;
        FencingToken = fencingToken;
        var shardDirectory = shardStore.Directory;
        Directory = shardDirectory;
        _logger = loggerFactory.CreateLogger("MelangeDB.Cluster.Shard");
        _handoffSet = services.GetService<IHandoffSet>();
        var strategy = services.GetService<IShardStrategy>();
        _strategy = strategy;
        var current = options.CurrentValue;
        Options = MelangeOptionsClone.DeepClone(current);
        Options.HotStore.Path = scratchDirectory;
        Options.CommitLog.Path = Path.Combine(shardDirectory, "log");

        // The storage fence (phase 30 step 2b): the log opens under this ownership's term, which
        // seals the previous owner's segment at its cut, and refuses a term older than the one
        // the directory is already at.
        Options.CommitLog.Term = fencingToken;
        Options.Events.DeadLetterPath = Path.Combine(shardDirectory, "deadletter");

        Engine = new MelangeEngine(
            Options,
            schema,
            loggerFactory,
            time,
            services.GetService<IHotStoreProvider>(),
            originator,
            services.GetService<IReducerRandomProvider>(),
            warmStart,
            shardStore);
        Engine.SetTableAccessGuard(PlacementGuards.ShardAccess(shard, nodeName));
        Engine.AddCommitGuard(new ShardCommitGuard(
            schema,
            () => Engine.HotStore,
            shard,
            strategy,
            () => ShardSpanCheck.IsEnabled(options.CurrentValue.Cluster.ShardSpanCheck),
            leaseValid,
            FrozenSnapshot,
            BorrowedOwnerOf,
            () => Interlocked.Increment(ref _bandOverruns)));

        RecoverHandoffState();

        // Handoff markers must survive log truncation for as long as their saga is unresolved —
        // the origin's freeze until it releases or aborts, the destination's import until the
        // origin is known settled. Truncating one away would silently unfreeze a mid-transfer
        // player (origin) or make WasImported answer a wrong "no" (destination): either way, two
        // owners — the exact silent-gap bug class phase 08 fixed for the Postgres checkpoint.
        Engine.AddTruncationFloor(TruncationFloorNames.ShardFreeze, () => MarkerFloor(_pendingFreezes));
        Engine.AddTruncationFloor(TruncationFloorNames.ShardImport, () => MarkerFloor(_unsettledImports));

        // Not a pin — a refresh point. Truncation may erase border records whose effects only the
        // borrowed sidecar remembers, so the sidecar is rewritten at the head the moment
        // truncation is being decided (this runs under the engine's write lock, like the snapshot
        // itself): after the write, everything at or below the head is reconstructible from
        // sidecar plus tail, and nothing needs pinning. The stale-sidecar check in recovery stays
        // as the loud safety net.
        // Named like the rest even though on a filesystem it never pins: a floor that always
        // answers null is absent from the report, which is the honest reading of "this one is
        // holding nothing". Where the storage lags the local file, the next owner reads the stored
        // sidecar, so truncation is held to that one's LSN.
        Engine.AddTruncationFloor(TruncationFloorNames.ShardSidecar, () =>
        {
            // An import on the async path (ImportAsync) has retired its borrowed copies but may not
            // be durable yet; a sidecar saved now would get ahead of the log. Keep the last one, and
            // hold truncation to it, until the import has saved its own.
            if (Volatile.Read(ref _importsInFlight) > 0)
                return HeldSidecarFloor();
            WriteBorrowedSidecar();
            return StoredBorrowedFloor();
        });

        ReducerHost = new MelangeReducerHost(
            Engine, reducers, services.GetRequiredService<IServiceScopeFactory>(), options, time);
        ProducerHost = new MelangeProducerHost(
            Engine,
            services.GetService<ProducerRegistry>() ?? new ProducerRegistry([]),
            services.GetRequiredService<IServiceScopeFactory>(),
            options,
            time);
        Scheduler = new MelangeScheduler(Engine, ReducerHost, options, loggerFactory, time);
        Transport = new MelangeTransport(
            Engine, ReducerHost, options, time, loggerFactory, authenticator, sessions,
            new PolicySet(services, schema), producers: ProducerHost);

        // A shard is created the first time a session resolves to it, and this engine opened
        // empty: its scheduled tables are Local, so their timer rows live here and nowhere else,
        // and nothing outside this constructor can reach in to create them. Seeding before
        // Scheduler.Start() is what makes a never-visited block tick from its first tick rather
        // than never — see MelangeInitReducers.
        MelangeInitReducers.Fire(Engine, ReducerHost, _logger, $"{shard}", ReducerSite.Shard);
        WarnIfNoTimerRows();
        Scheduler.Start();
    }

    public ShardKey Shard { get; }

    /// <summary>The fencing token of this ownership term; refreshed from heartbeat assignments.</summary>
    public long FencingToken { get; set; }

    public string Directory { get; }

    public MelangeDbOptions Options { get; }

    public MelangeEngine Engine { get; }

    private long _bandOverruns;

    /// <summary>
    /// Writes refused because they carried a row this shard owned past its border band before the
    /// entity's handoff landed (answered <c>transient</c>). A steady rate says handoffs are not
    /// keeping up with <c>Cluster:BorderBandChunks</c>.
    /// </summary>
    public long BandOverruns => Interlocked.Read(ref _bandOverruns);

    public MelangeReducerHost ReducerHost { get; }

    /// <summary>
    /// This shard's producer host: shard-site producers run here, reading this shard's engine — the
    /// player's partitioned rows — through a view pinned on it.
    /// </summary>
    public MelangeProducerHost ProducerHost { get; }

    public MelangeScheduler Scheduler { get; }

    public MelangeTransport Transport { get; }

    /// <summary>Handoffs frozen on this shard (as origin) that neither released nor aborted yet.</summary>
    public IReadOnlyList<HandoffMarker> PendingFreezes
    {
        get
        {
            lock (_handoffLock)
            {
                return [.. _pendingFreezes.Values.Select(static p => p.Marker)];
            }
        }
    }

    /// <summary>Whether the given handoff's freeze is still unresolved on this shard (as origin).</summary>
    public bool IsFreezePending(string handoffId)
    {
        lock (_handoffLock)
        {
            return _pendingFreezes.ContainsKey(handoffId);
        }
    }

    /// <summary>
    /// Imports (as destination) whose origin is not yet known settled. Their markers pin log
    /// truncation, so a restarted destination can never answer <see cref="WasImported"/> with a
    /// silently wrong "no" — the marker is guaranteed to still be in the log it recovers from.
    /// </summary>
    public IReadOnlyList<HandoffMarker> UnsettledImports
    {
        get
        {
            lock (_handoffLock)
            {
                return [.. _unsettledImports.Values.Select(static p => p.Marker)];
            }
        }
    }

    /// <summary>Whether this shard (as destination) durably imported the given handoff.</summary>
    public bool WasImported(string handoffId)
    {
        lock (_handoffLock)
        {
            return _importedHandoffs.Contains(handoffId);
        }
    }

    /// <summary>
    /// The truncation floor a marker set pins: everything from the oldest live marker onward must
    /// stay in the log (the floor is the highest removable LSN). Null pins nothing — sagas
    /// resolve, so the pin is bounded by the slowest in-flight handoff, not by history.
    /// </summary>
    private ulong? MarkerFloor(Dictionary<string, (HandoffMarker Marker, ulong Lsn)> markers)
    {
        lock (_handoffLock)
        {
            if (markers.Count == 0)
                return null;
            return markers.Values.Min(static p => p.Lsn) - 1;
        }
    }

    private IReadOnlySet<(TableId, RowKey)> FrozenSnapshot()
    {
        lock (_handoffLock)
        {
            return _frozenRows.Count == 0 ? EmptyFrozen : new HashSet<(TableId, RowKey)>(_frozenRows);
        }
    }

    private static readonly IReadOnlySet<(TableId, RowKey)> EmptyFrozen = new HashSet<(TableId, RowKey)>();

    /// <summary>Which shard owns this row's border copy, or null when the row is not borrowed.</summary>
    public ulong? BorrowedOwnerOf(TableId table, RowKey key) =>
        _borrowedRows.TryGetValue((table, key), out var owner) ? owner : null;

    /// <summary>Whether the row is frozen mid-handoff — a transfer for it is already in flight.</summary>
    public bool IsFrozen(TableId table, RowKey key)
    {
        lock (_handoffLock)
        {
            return _frozenRows.Contains((table, key));
        }
    }

    /// <summary>How many read-only border copies this shard currently holds — the band's footprint in rows.</summary>
    public int BorrowedRowCount => _borrowedRows.Count;

    private long _loadSampleBusyTicks;
    private long _loadSampleTimestamp;
    private long _residentBytes;
    private long _authoritativeRows;
    private long _residentSampledTimestamp;

    /// <summary>
    /// One heartbeat's load sample: the busy fraction of this engine's write lock since the
    /// previous sample (zero on the first — a fraction needs an interval), the log head, and the
    /// resident footprint. The footprint is re-read at most every ten seconds: store statistics
    /// walk every table, the number moves slowly, and per-heartbeat sampling would tax exactly the
    /// hot shards the signal exists to find. Called only by the node's heartbeat loop, which is
    /// single-threaded, so the sampling state here is unsynchronized on purpose.
    /// </summary>
    internal ShardLoadDto SampleLoad()
    {
        var busy = Engine.WriteLockBusyTicks;
        var now = System.Diagnostics.Stopwatch.GetTimestamp();
        double utilization = 0;
        if (_loadSampleTimestamp != 0 && now > _loadSampleTimestamp)
            utilization = Math.Clamp((double)(busy - _loadSampleBusyTicks) / (now - _loadSampleTimestamp), 0, 1);
        _loadSampleBusyTicks = busy;
        _loadSampleTimestamp = now;

        if (_residentSampledTimestamp == 0
            || System.Diagnostics.Stopwatch.GetElapsedTime(_residentSampledTimestamp) > TimeSpan.FromSeconds(10))
        {
            // Both readings come off the one throttled statistics pass, and the throttle is not
            // only about the cost of the call. SampleLoad runs *inside* the interval its own
            // utilization divides by: the ratio is write-lock busy time over start-to-start wall
            // time, so work added here inflates the denominator and the shard reports as less
            // loaded than it is. That direction suppresses scale-out, so a fresher row count is
            // not worth buying with sampling time.
            // The subtraction happens here, against the borrowed count read in the same pass.
            // Mixing freshness would not merely age the figure, it would invent an empty shard: a
            // stale partitioned total of 3 against a live borrowed count of 50 — a band that
            // landed since the last pass — clamps to 0 and puts a shard that still owns three rows
            // on the holding-nothing list. Both terms move together or the difference is fiction.
            (_residentBytes, _authoritativeRows) = Engine.ReadConsistent(_ => (
                Engine.HotStore.Statistics().Tables.Sum(static table => table.ResidentBytes),
                AuthoritativeRowsLocked()));
            _residentSampledTimestamp = System.Diagnostics.Stopwatch.GetTimestamp();
        }

        // The borrowed series stays live because nothing keys emptiness on it; the authoritative
        // figure is as fresh as the throttle, and advisory either way. Nothing may *act* on
        // emptiness from this number: it is up to ten seconds old, so a shard that took rows since
        // the last pass still reads as empty here. The reap re-decides it under the engine write
        // lock, in the same hold that stops further writes — see SealIfEmpty.
        return new ShardLoadDto(
            Shard.Value, utilization, Engine.Log.HeadLsn, _residentBytes, BorrowedRowCount, _authoritativeRows,
            DurableLsn: Engine.EgressLsn);
    }

    /// <summary>
    /// Rows this shard owns outright: its partitioned rows less the neighbours' copies sitting in
    /// the same tables. Both terms are read in one hold of the engine write lock, because mixing
    /// their freshness invents an empty shard — see <see cref="SampleLoad"/>.
    /// </summary>
    private long AuthoritativeRowsLocked() => Math.Max(0, PartitionedRowCount() - BorrowedRowCount);

    /// <summary>
    /// The engine-level refusal a reap installs once it has decided a shard is empty. It is
    /// registered as an ordinary commit guard, so it runs where every other write rule runs —
    /// under the engine write lock, before the append — which is the only place a decision about
    /// emptiness and a decision to stop accepting rows can be the same decision.
    /// </summary>
    private sealed class ReapSeal(ShardKey shard) : ICommitGuard
    {
        /// <summary>Read and written only under the engine write lock, like the guard list itself.</summary>
        public bool Engaged { get; set; }

        public void Validate(string reducerName, IReadOnlyList<RowOp> writeSet, CommitOrigin origin)
        {
            if (Engaged)
            {
                throw new InvalidOperationException(
                    $"{shard} is being reaped: it was found to hold nothing of its own and its directory is about "
                    + "to be deleted, so this write would be destroyed moments after it was acknowledged. The reap "
                    + "either completes or is abandoned, and the shard then reopens from its own log.");
            }
        }
    }

    private ReapSeal? _seal;

    /// <summary>
    /// Reports how many rows this shard owns and, when that is none, seals the engine against
    /// every subsequent write — both in one hold of the engine write lock, which is what makes the
    /// answer usable. A count alone is stale the instant it is returned: the caller means to
    /// delete a directory, and between "no rows" and the delete an in-flight reducer or bulk group
    /// can commit rows this node has already acknowledged. Resolving the shard under the node's
    /// shard-set lock does not help, because that lock is released before the commit runs.
    /// <para>
    /// A sealed engine is not a closed one — <see cref="Unseal"/> puts it back if a later check
    /// refuses the reap — and the seal does not survive the runtime, so a shard that reopens from
    /// its directory reopens writable.
    /// </para>
    /// </summary>
    internal long SealIfEmpty() => Engine.ReadConsistent(_ =>
    {
        var rows = AuthoritativeRowsLocked();
        if (rows > 0)
            return rows;

        if (_seal is null)
        {
            // Registered on the first reap rather than at construction: a shard that is never
            // reaped should not pay a guard call on every commit for a rule that never fires.
            _seal = new ReapSeal(Shard);
            Engine.AddCommitGuard(_seal);
        }

        _seal.Engaged = true;
        return 0L;
    });

    /// <summary>Lifts the seal <see cref="SealIfEmpty"/> engaged, for a reap that went on to refuse.</summary>
    internal void Unseal()
    {
        if (_seal is { } seal)
            Engine.ReadConsistent(_ => seal.Engaged = false);
    }

    /// <summary>
    /// Rows in this engine's <see cref="Placement.Partitioned"/> tables — the only rows a shard
    /// actually owns, and so the only ones whose loss would be permanent.
    /// <para>
    /// Everything else in a shard engine is a copy or is derived. <c>Local</c> tables are the
    /// shard's own bookkeeping, timer rows most of all, and a shard-executed init reducer puts
    /// them back the next time the shard opens — which is precisely why <c>Init</c> exists.
    /// <c>Replicated</c> rows are the hub's, copied. Border-band rows are a neighbour's, and a
    /// band reset rebuilds them. Counting any of them would mean a shard holding nothing but its
    /// own timer row never reads as empty.
    /// </para>
    /// </summary>
    private long PartitionedRowCount()
    {
        long rows = 0;
        foreach (var table in Engine.HotStore.Statistics().Tables)
        {
            if (Engine.Schema.TryGet(table.Table, out var schema) && schema.Placement == Placement.Partitioned)
                rows += table.RowCount;
        }

        return rows;
    }

    /// <summary>
    /// Applies one border batch from a neighbouring owner shard, judged per op under the
    /// ownership lock. The rules, in blast-radius order: a row this shard holds unmarked and
    /// unfrozen is <em>authoritative</em> — including an owned entity strayed across the line
    /// awaiting its handoff — and no border op may touch it. A frozen unmarked row is the zombie
    /// of a transfer whose import is durable elsewhere; the new owner's publication <em>adopts</em>
    /// it as a marked copy, because a silent skip would desync the publisher's sent-set (it
    /// believes the observer holds what the observer dropped) and the stale unmarked copy would
    /// later masquerade as an owned entity. Deletes touch only marked copies, and only when sent
    /// by the copy's recorded owner — during a transfer two neighbours briefly publish the same
    /// entity, and the previous owner's trailing retraction must not erase the new owner's fresh
    /// copy. The cursor is persisted before the caller acks, so delivery is at-least-once and
    /// re-application reconciles.
    /// </summary>
    public void ApplyBorder(BorderBatch batch)
    {
        lock (_ownershipLock)
        {
            var frozen = FrozenSnapshot();
            var ops = new List<RowOp>(batch.Ops.Length);
            foreach (var wire in batch.Ops)
            {
                if (!Engine.Schema.TryGet(new TableId(wire.Table), out var table) || table.Placement != Placement.Partitioned)
                    continue;
                var key = (table.Id, new RowKey(wire.Key));
                var borrowed = _borrowedRows.TryGetValue(key, out var owner);
                var exists = Engine.HotStore.TryGetRow(key.Item1, key.Item2, out _);
                if (exists && !borrowed && !frozen.Contains(key))
                    continue; // Authoritative here (owned, possibly strayed): no border op may touch it.
                if (wire.Kind == (byte)RowOpKind.Delete)
                {
                    if (!borrowed || owner != batch.OwnerShard)
                        continue;
                    ops.Add(wire.ToRowOp());
                    _borrowedRows.TryRemove(key, out _);
                }
                else
                {
                    ops.Add(wire.ToRowOp());
                    _borrowedRows[key] = batch.OwnerShard;
                }
            }

            if (ops.Count > 0)
            {
                Engine.ApplyInternal(
                    ClusterRecordNames.Border, ClusterCaller, ops,
                    arguments: JsonSerializer.SerializeToUtf8Bytes(new BorderMarker(batch.OwnerShard)), reconcile: true);
                WriteBorrowedSidecar();
            }

            WriteBorderCursor(batch.OwnerShard, batch.Epoch, batch.UpToLsn);
        }
    }

    /// <summary>
    /// Applies a full band reset from one owner: upsert every snapshot row, delete every copy
    /// previously borrowed from <em>that owner</em> the snapshot lacks — the owner deleted it
    /// during the gap its truncated log can no longer serve, and a pure upsert would resurrect it.
    /// The same rigor as the replica stream's bootstrap.
    /// </summary>
    public void ApplyBorderReset(BorderReset reset)
    {
        lock (_ownershipLock)
        {
            var frozen = FrozenSnapshot();
            var ops = new List<RowOp>();
            var seen = new HashSet<(TableId, RowKey)>();
            foreach (var table in reset.Tables)
            {
                if (!Engine.Schema.TryGet(new TableId(table.Table), out var schema) || schema.Placement != Placement.Partitioned)
                    continue;
                foreach (var wire in table.Rows)
                {
                    var key = (schema.Id, new RowKey(wire.Key));
                    seen.Add(key);
                    var borrowed = _borrowedRows.ContainsKey(key);
                    if (!borrowed && !frozen.Contains(key) && Engine.HotStore.TryGetRow(key.Item1, key.Item2, out _))
                        continue; // Authoritative here (owned, possibly strayed); the snapshot's copy is the stale one.
                    ops.Add(wire.ToRowOp());
                    _borrowedRows[key] = reset.OwnerShard;
                }
            }

            foreach (var (key, owner) in _borrowedRows)
            {
                if (owner == reset.OwnerShard && !seen.Contains(key))
                {
                    ops.Add(new RowOp(RowOpKind.Delete, key.Table, key.Key));
                    _borrowedRows.TryRemove(key, out _);
                }
            }

            if (ops.Count > 0)
            {
                Engine.ApplyInternal(
                    ClusterRecordNames.BorderReset, ClusterCaller, ops,
                    arguments: JsonSerializer.SerializeToUtf8Bytes(new BorderMarker(reset.OwnerShard)), reconcile: true);
                WriteBorrowedSidecar();
            }

            WriteBorderCursor(reset.OwnerShard, reset.Epoch, reset.Lsn);
        }
    }

    /// <summary>A border reset arriving in parts, per owner shard: what has been staged so far.</summary>
    private sealed class StagedReset(string id)
    {
        public string Id { get; } = id;

        public int NextPart { get; set; }

        public List<ReplicaTableSnapshot> Tables { get; } = [];
    }

    private readonly Dictionary<ulong, StagedReset> _stagedResets = [];

    /// <summary>
    /// Stages one part of a border reset and, on the final part, applies the whole reset as
    /// <see cref="ApplyBorderReset"/> does. Nothing is applied before the final part: a reset's
    /// deletions are "every row borrowed from this owner that the band lacks", which a partial
    /// band would get wrong. Part 0 starts a new staging, replacing any abandoned one; a part out
    /// of sequence (a lost or repeated part, an observer restart in between) discards the staging
    /// and fails, and the owner starts over.
    /// </summary>
    public void ApplyBorderResetPart(BorderResetPart part)
    {
        var owner = part.Reset.OwnerShard;
        List<ReplicaTableSnapshot> tables;
        lock (_stagedResets)
        {
            if (part.Part == 0)
                _stagedResets[owner] = new StagedReset(part.ResetId);
            if (!_stagedResets.TryGetValue(owner, out var staged) || staged.Id != part.ResetId || staged.NextPart != part.Part)
            {
                _stagedResets.Remove(owner);
                throw new InvalidOperationException(
                    $"Border reset part {part.Part} of '{part.ResetId}' from shard {owner} arrived out of sequence; the owner starts the reset over.");
            }

            staged.Tables.AddRange(part.Reset.Tables);
            staged.NextPart++;
            if (!part.Final)
                return;
            _stagedResets.Remove(owner);
            tables = staged.Tables;
        }

        ApplyBorderReset(part.Reset with { Tables = [.. tables] });
    }

    /// <summary>The observer's durable cursor into one owner's log: epoch, LSN, and the band depth it was taken at.</summary>
    public (string Epoch, ulong Lsn, int BandChunks) ReadBorderCursor(ulong ownerShard, int currentBand)
    {
        var path = BorderCursorPath(ownerShard);
        try
        {
            if (File.Exists(path))
            {
                var parts = File.ReadAllText(path).Split('|');
                if (parts.Length == 3 && ulong.TryParse(parts[1], out var lsn) && int.TryParse(parts[2], out var band))
                    return (parts[0], lsn, band);
            }
        }
        catch (IOException)
        {
        }

        return (string.Empty, 0, currentBand);
    }

    private int _borderCursorBand;

    /// <summary>The band depth the next persisted cursor records; set by the subscribe sweep.</summary>
    public void SetBorderCursorBand(int bandChunks) => _borderCursorBand = bandChunks;

    private void WriteBorderCursor(ulong ownerShard, string epoch, ulong lsn)
    {
        var path = BorderCursorPath(ownerShard);
        File.WriteAllText(path, $"{epoch}|{lsn}|{_borderCursorBand}");
        Engine.NotifyFileSaved(path);
    }

    private string BorderCursorPath(ulong ownerShard) => Path.Combine(Directory, $"border-from-{ownerShard}.cursor");

    /// <summary>
    /// The origin half, step one: freeze the player's rows, then collect them — both under one
    /// write-lock hold, so no write can interleave between "still writable" and "collected" —
    /// then append the freeze marker so a crash recovers the frozen state from this log.
    /// </summary>
    public WireOp[] FreezeAndCollect(string handoffId, Identity player, ShardKey toShard)
    {
        if (PrepareFreeze(handoffId, player, toShard, out var rows) is not { } marker)
            return rows;

        var record = Engine.ApplyInternal(
            ClusterRecordNames.HandoffFreeze, ClusterCaller, [],
            arguments: JsonSerializer.SerializeToUtf8Bytes(marker), alwaysAppend: true);
        ShipMarker(record);
        RecordFreezeLsn(handoffId, marker, record);
        return rows;
    }

    /// <summary>
    /// <see cref="FreezeAndCollect"/> on a shipped log (road-to-0.7 phase 41): the same freeze, with
    /// the marker's durability and its shipment awaited rather than held, so a handoff thread is
    /// free while the storage answers. The engine's log decides which one a step takes.
    /// </summary>
    public async ValueTask<WireOp[]> FreezeAndCollectAsync(string handoffId, Identity player, ShardKey toShard)
    {
        if (PrepareFreeze(handoffId, player, toShard, out var rows) is not { } marker)
            return rows;

        var record = await Engine.ApplyInternalAsync(
            ClusterRecordNames.HandoffFreeze, ClusterCaller, [],
            arguments: JsonSerializer.SerializeToUtf8Bytes(marker), alwaysAppend: true).ConfigureAwait(false);
        await ShipMarkerAsync(record).ConfigureAwait(false);
        RecordFreezeLsn(handoffId, marker, record);
        return rows;
    }

    /// <summary>
    /// The freeze up to its marker's append: freezes and collects the rows and registers the freeze.
    /// Returns the marker to append, or null with <paramref name="rows"/> already the answer (an
    /// idempotent retry of a freeze that is already in place).
    /// </summary>
    private HandoffMarker? PrepareFreeze(string handoffId, Identity player, ShardKey toShard, out WireOp[] rows)
    {
        lock (_handoffLock)
        {
            if (_pendingFreezes.TryGetValue(handoffId, out _))
            {
                rows = CollectFrozen(handoffId); // Idempotent retry of an already-frozen handoff.
                return null;
            }
        }

        if (_handoffSet is null)
        {
            throw new InvalidOperationException(
                "No IHandoffSet is registered; player transfer requires the application to define which rows follow " +
                "a player (services.AddSingleton<IHandoffSet, ...>).");
        }

        var collector = new Collector(Engine.Schema);
        Engine.ReadConsistent(_ =>
        {
            _handoffSet.Collect(player, Shard, Engine.CommittedView, collector);

            // Defense in depth against a confused trigger: a freeze may only cover rows this
            // shard owns. A border copy in the transfer set means someone asked the wrong origin
            // to move an entity — exporting the stale copy would overwrite the true owner's row.
            foreach (var (table, key, _) in collector.Rows)
            {
                if (_borrowedRows.TryGetValue((table.Id, key), out var owner))
                {
                    throw new InvalidOperationException(
                        $"Handoff {handoffId}: the transfer set for {player} includes a row of '{table.Name}' that is " +
                        $"a read-only border copy owned by shard:{owner} — this shard does not own the entity and " +
                        "cannot be its transfer origin.");
                }
            }

            // An empty transfer set means this shard does not actually hold the entity — a stale
            // or duplicate trigger racing a transfer that already happened. Importing nothing
            // would "succeed", flip session maps, and teach everyone a lie; failing loudly makes
            // the confused trigger visible and costs nothing real.
            if (collector.Rows.Count == 0)
            {
                throw new InvalidOperationException(
                    $"Handoff {handoffId}: the transfer set for {player} out of {Shard} is empty — this shard holds " +
                    "no rows for the entity, so it cannot be the transfer origin. A stale trigger; nothing was frozen.");
            }

            lock (_handoffLock)
            {
                foreach (var (table, key, _) in collector.Rows)
                    _frozenRows.Add((table.Id, key));
            }
        });

        rows = collector.Rows
            .Select(static r => new WireOp((byte)RowOpKind.Insert, r.Table.Id.Value, r.Key.ToArray(), r.Bytes))
            .ToArray();
        var marker = new HandoffMarker(handoffId, player.ToString(), Shard.Value, toShard.Value, RowRefsOf(rows));

        // Registered under a conservative placeholder LSN *before* the append: the append itself
        // can trigger an automatic snapshot, and the truncation floor must already cover the
        // marker about to land. The real LSN replaces the placeholder right after.
        lock (_handoffLock)
        {
            _pendingFreezes[handoffId] = (marker, Engine.Log.HeadLsn + 1);
        }

        return marker;
    }

    /// <summary>The freeze's last step: its marker's real LSN replaces the placeholder.</summary>
    private void RecordFreezeLsn(string handoffId, HandoffMarker marker, CommitRecord? record)
    {
        lock (_handoffLock)
        {
            if (_pendingFreezes.ContainsKey(handoffId))
                _pendingFreezes[handoffId] = (marker, record!.Lsn);
        }
    }

    private WireOp[] CollectFrozen(string handoffId)
    {
        HandoffMarker marker;
        lock (_handoffLock)
        {
            marker = _pendingFreezes[handoffId].Marker;
        }

        var rows = new List<WireOp>();
        Engine.ReadConsistent(_ =>
        {
            foreach (var reference in marker.Rows ?? [])
            {
                if (Engine.HotStore.TryGetRow(new TableId(reference.Table), new RowKey(reference.Key), out var bytes))
                    rows.Add(new WireOp((byte)RowOpKind.Insert, reference.Table, reference.Key, bytes.ToArray()));
            }
        });
        return [.. rows];
    }

    /// <summary>
    /// The destination half: rewrite each row's shard column to this shard and append them as one
    /// internal commit whose marker carries the handoff id and the real origin shard
    /// (<see cref="HandoffMarker.NoOrigin"/> for a first-entry transfer). Idempotent — a
    /// re-delivered import reconciles into updates and the id was already recorded. The marker
    /// stays truncation-pinned until <see cref="Settle"/>.
    /// </summary>
    public void Import(string handoffId, string playerHex, ulong fromShard, WireOp[] rows)
    {
        if (PrepareImport(handoffId, playerHex, fromShard, rows, out var ops) is not { } marker)
            return;

        // Under the ownership lock: the import is what turns a borrowed border copy into an
        // authoritative row, and a border op racing this decision must observe either the copy or
        // the ownership, never a half of each.
        CommitRecord? record;
        lock (_ownershipLock)
        {
            record = Engine.ApplyInternal(
                ClusterRecordNames.HandoffImport, ClusterCaller, ops,
                arguments: JsonSerializer.SerializeToUtf8Bytes(marker), reconcile: true, alwaysAppend: true);
            foreach (var op in ops)
                _borrowedRows.TryRemove((op.Table, op.Key), out _);
            WriteBorrowedSidecar();
        }

        ShipMarker(record);
        RecordImported(handoffId, marker, record);
    }

    /// <summary>
    /// <see cref="Import"/> on a shipped log (road-to-0.7 phase 41). The append and the ownership
    /// decision are made under the ownership lock exactly as there, so a racing border op still sees
    /// either the copy or the ownership; only the durability wait moves out of the lock, where it can
    /// be awaited. Any border record a later op appends lands after the import in the log, so it is
    /// never durable without it. The borrowed sidecar is captured under the lock but saved only once
    /// the import is durable, as the synchronous path saves it: a sidecar must never get ahead of
    /// what its log holds, or a crash would recover the rows as owned with no import behind them.
    /// </summary>
    public async ValueTask ImportAsync(string handoffId, string playerHex, ulong fromShard, WireOp[] rows)
    {
        if (PrepareImport(handoffId, playerHex, fromShard, rows, out var ops) is not { } marker)
            return;

        CommitRecord? record;
        BorrowedSidecar sidecar;
        Interlocked.Increment(ref _importsInFlight);
        try
        {
            lock (_ownershipLock)
            {
                record = Engine.AppendInternal(
                    ClusterRecordNames.HandoffImport, ClusterCaller, ops,
                    arguments: JsonSerializer.SerializeToUtf8Bytes(marker), reconcile: true, alwaysAppend: true);
                foreach (var op in ops)
                    _borrowedRows.TryRemove((op.Table, op.Key), out _);
                sidecar = CaptureBorrowedSidecar();
            }

            if (record is not null)
                await Engine.CompleteInternalAsync(ClusterRecordNames.HandoffImport, record).ConfigureAwait(false);
            SaveBorrowedSidecarIfNewest(sidecar);
        }
        finally
        {
            Interlocked.Decrement(ref _importsInFlight);
        }

        await ShipMarkerAsync(record).ConfigureAwait(false);
        RecordImported(handoffId, marker, record);
    }

    /// <summary>
    /// The import up to its append: the rows rehomed to this shard and the import registered under a
    /// placeholder LSN. Null when this handoff was already imported (an idempotent re-delivery).
    /// </summary>
    private HandoffMarker? PrepareImport(string handoffId, string playerHex, ulong fromShard, WireOp[] rows, out List<RowOp> ops)
    {
        ops = new List<RowOp>(rows.Length);
        lock (_handoffLock)
        {
            if (_importedHandoffs.Contains(handoffId))
                return null;
        }

        foreach (var wire in rows)
        {
            var table = Engine.Schema.Get(new TableId(wire.Table));
            ops.Add(new RowOp(RowOpKind.Insert, table.Id, new RowKey(wire.Key), RehomeRow(table, wire.Row!)));
        }

        var marker = new HandoffMarker(handoffId, playerHex, fromShard, Shard.Value, null);
        lock (_handoffLock)
        {
            // Placeholder-then-real LSN, same reason as the freeze: the append below may snapshot.
            _unsettledImports[handoffId] = (marker, Engine.Log.HeadLsn + 1);
        }

        return marker;
    }

    /// <summary>The import's last step: the handoff is recorded as imported, at its marker's real LSN.</summary>
    private void RecordImported(string handoffId, HandoffMarker marker, CommitRecord? record)
    {
        lock (_handoffLock)
        {
            _importedHandoffs.Add(handoffId);
            if (_unsettledImports.ContainsKey(handoffId))
                _unsettledImports[handoffId] = (marker, record!.Lsn);
        }
    }

    /// <summary>
    /// The destination's last word: the origin is known resolved (released or aborted, or there
    /// never was one), so the import marker stops pinning log truncation. The settled marker is
    /// appended first, so a restart between append and truncation recovers the same conclusion.
    /// Idempotent.
    /// </summary>
    public void Settle(string handoffId)
    {
        HandoffMarker? marker;
        lock (_handoffLock)
        {
            if (!_unsettledImports.TryGetValue(handoffId, out var pending))
                return;
            marker = pending.Marker;
        }

        ShipMarker(Engine.ApplyInternal(
            ClusterRecordNames.HandoffSettled, ClusterCaller, [],
            arguments: JsonSerializer.SerializeToUtf8Bytes(marker), alwaysAppend: true));
        lock (_handoffLock)
        {
            _unsettledImports.Remove(handoffId);
        }
    }

    /// <summary><see cref="Settle"/> on a shipped log, with the marker's durability awaited (road-to-0.7 phase 41).</summary>
    public async ValueTask SettleAsync(string handoffId)
    {
        HandoffMarker? marker;
        lock (_handoffLock)
        {
            if (!_unsettledImports.TryGetValue(handoffId, out var pending))
                return;
            marker = pending.Marker;
        }

        await ShipMarkerAsync(await Engine.ApplyInternalAsync(
            ClusterRecordNames.HandoffSettled, ClusterCaller, [],
            arguments: JsonSerializer.SerializeToUtf8Bytes(marker), alwaysAppend: true).ConfigureAwait(false)).ConfigureAwait(false);
        lock (_handoffLock)
        {
            _unsettledImports.Remove(handoffId);
        }
    }

    /// <summary>
    /// The origin half, last step: delete the transferred rows and unfreeze. Only called once the
    /// destination confirmed its import is durable — between import and release the player exists
    /// on both logs but is writable on neither, which is the invariant. A row the new owner's
    /// border stream already <em>adopted</em> as a marked copy is kept, not deleted: it is the
    /// border copy this shard is entitled to (the entity stands just across the line), and
    /// deleting it would silently desync the owner's publisher, which believes we hold it.
    /// </summary>
    public void Release(string handoffId)
    {
        HandoffMarker marker;
        lock (_handoffLock)
        {
            if (!_pendingFreezes.TryGetValue(handoffId, out var pending))
                return; // Already released or aborted.
            marker = pending.Marker;
        }

        lock (_ownershipLock)
        {
            ShipMarker(Engine.ApplyInternal(
                ClusterRecordNames.HandoffRelease, ClusterCaller, ReleaseOps(marker),
                arguments: JsonSerializer.SerializeToUtf8Bytes(marker), reconcile: true, alwaysAppend: true));
        }

        Unfreeze(handoffId, marker);
    }

    /// <summary>
    /// <see cref="Release"/> on a shipped log (road-to-0.7 phase 41): which rows to delete is decided
    /// and the release appended under the ownership lock, as there, and the durability wait and the
    /// shipment are awaited outside it. The rows unfreeze only once the release is in the storage.
    /// </summary>
    public async ValueTask ReleaseAsync(string handoffId)
    {
        HandoffMarker marker;
        lock (_handoffLock)
        {
            if (!_pendingFreezes.TryGetValue(handoffId, out var pending))
                return; // Already released or aborted.
            marker = pending.Marker;
        }

        CommitRecord? record;
        lock (_ownershipLock)
        {
            record = Engine.AppendInternal(
                ClusterRecordNames.HandoffRelease, ClusterCaller, ReleaseOps(marker),
                arguments: JsonSerializer.SerializeToUtf8Bytes(marker), reconcile: true, alwaysAppend: true);
        }

        if (record is not null)
            await Engine.CompleteInternalAsync(ClusterRecordNames.HandoffRelease, record).ConfigureAwait(false);
        await ShipMarkerAsync(record).ConfigureAwait(false);
        Unfreeze(handoffId, marker);
    }

    /// <summary>The release's deletes: every transferred row except one the new owner's border stream already adopted. Under the ownership lock.</summary>
    private List<RowOp> ReleaseOps(HandoffMarker marker) =>
        (marker.Rows ?? [])
            .Where(r => !_borrowedRows.ContainsKey((new TableId(r.Table), new RowKey(r.Key))))
            .Select(static r => new RowOp(RowOpKind.Delete, new TableId(r.Table), new RowKey(r.Key)))
            .ToList();

    /// <summary>The origin half's failure exit: the destination never imported, so the player stays here.</summary>
    public void Abort(string handoffId)
    {
        HandoffMarker marker;
        lock (_handoffLock)
        {
            if (!_pendingFreezes.TryGetValue(handoffId, out var pending))
                return;
            marker = pending.Marker;
        }

        ShipMarker(Engine.ApplyInternal(
            ClusterRecordNames.HandoffAbort, ClusterCaller, [],
            arguments: JsonSerializer.SerializeToUtf8Bytes(marker), alwaysAppend: true));
        Unfreeze(handoffId, marker);
    }

    /// <summary><see cref="Abort"/> on a shipped log, with the marker's durability awaited (road-to-0.7 phase 41).</summary>
    public async ValueTask AbortAsync(string handoffId)
    {
        HandoffMarker marker;
        lock (_handoffLock)
        {
            if (!_pendingFreezes.TryGetValue(handoffId, out var pending))
                return;
            marker = pending.Marker;
        }

        await ShipMarkerAsync(await Engine.ApplyInternalAsync(
            ClusterRecordNames.HandoffAbort, ClusterCaller, [],
            arguments: JsonSerializer.SerializeToUtf8Bytes(marker), alwaysAppend: true).ConfigureAwait(false)).ConfigureAwait(false);
        Unfreeze(handoffId, marker);
    }

    /// <summary>
    /// A handoff marker is a promise to the other half of the saga, so it waits for the storage even
    /// under <see cref="FsyncPolicy.Interval"/>, where a process crash on shard storage that is not
    /// a filesystem would otherwise lose a freeze the destination already acted on: two owners.
    /// Nothing on a filesystem, whose policy stands as it always has.
    /// </summary>
    private void ShipMarker(CommitRecord? record)
    {
        if (record is not null)
            Engine.ShipThrough(record.Lsn);
    }

    /// <summary><see cref="ShipMarker"/> without holding a thread while the storage takes the marker.</summary>
    private ValueTask ShipMarkerAsync(CommitRecord? record) =>
        record is null ? ValueTask.CompletedTask : Engine.ShipThroughAsync(record.Lsn);

    private void Unfreeze(string handoffId, HandoffMarker marker)
    {
        lock (_handoffLock)
        {
            _pendingFreezes.Remove(handoffId);
            foreach (var reference in marker.Rows ?? [])
                _frozenRows.Remove((new TableId(reference.Table), new RowKey(reference.Key)));
        }
    }

    /// <summary>
    /// Rebuilds the handoff saga state and the borrowed-row registry from this shard's own log: a
    /// freeze with no release or abort re-freezes its rows (the node's reconciler then asks the
    /// hub whether the destination imported, and completes or aborts); an import record marks its
    /// handoff id done — and stays unsettled, pinning truncation, until a settled record follows
    /// it — and un-borrows the rows it made authoritative; border records add and remove borrowed
    /// copies in the order they were applied. The truncation floors registered over the saga sets
    /// are what guarantee this scan can never miss a live marker, and the borrowed registry needs
    /// no floor at all — border records survive exactly as long as their rows, because both live
    /// in the same log the snapshot captures.
    /// </summary>
    private void RecoverHandoffState()
    {
        var (sidecarLsn, sidecarUsable) = LoadBorrowedSidecar();
        foreach (var record in Engine.Log.ReadFrom(Engine.Log.BaseLsn + 1))
        {
            if (record.ReducerName is ClusterRecordNames.Border or ClusterRecordNames.BorderReset)
            {
                // Only records past the sidecar's LSN: an older add replayed over a newer sidecar
                // would resurrect an entry a later import already retired.
                if (record.Lsn <= sidecarLsn)
                    continue;
                var border = JsonSerializer.Deserialize<BorderMarker>(record.Arguments.Span);
                if (border is null)
                    continue;
                foreach (var op in record.WriteSet)
                {
                    if (op.Kind == RowOpKind.Delete)
                        _borrowedRows.TryRemove((op.Table, op.Key), out _);
                    else
                        _borrowedRows[(op.Table, op.Key)] = border.Owner;
                }

                continue;
            }

            if (!record.ReducerName.StartsWith("melange/handoff", StringComparison.Ordinal))
                continue;
            var marker = JsonSerializer.Deserialize<HandoffMarker>(record.Arguments.Span);
            if (marker is null)
                continue;
            switch (record.ReducerName)
            {
                case ClusterRecordNames.HandoffFreeze:
                    _pendingFreezes[marker.HandoffId] = (marker, record.Lsn);
                    break;
                case ClusterRecordNames.HandoffRelease:
                case ClusterRecordNames.HandoffAbort:
                    _pendingFreezes.Remove(marker.HandoffId);
                    break;
                case ClusterRecordNames.HandoffImport:
                    _importedHandoffs.Add(marker.HandoffId);
                    _unsettledImports[marker.HandoffId] = (marker, record.Lsn);
                    if (record.Lsn > sidecarLsn)
                    {
                        foreach (var op in record.WriteSet)
                            _borrowedRows.TryRemove((op.Table, op.Key), out _);
                    }

                    break;
                case ClusterRecordNames.HandoffSettled:
                    _unsettledImports.Remove(marker.HandoffId);
                    break;
            }
        }

        foreach (var (pending, _) in _pendingFreezes.Values)
        {
            foreach (var reference in pending.Rows ?? [])
                _frozenRows.Add((new TableId(reference.Table), new RowKey(reference.Key)));
        }

        if (!sidecarUsable)
            RebuildBorrowedFromStore();
        WriteBorrowedSidecar();
    }

    /// <summary>
    /// Seeds the borrowed registry from its sidecar. Returns the LSN the sidecar is consistent at
    /// and whether it was usable — an unusable one (missing while the log is truncated, another
    /// epoch, older than the truncation base, or unreadable) means the log tail alone cannot
    /// reconstruct the registry, and the store-scan fallback must run instead.
    /// </summary>
    private (ulong Lsn, bool Usable) LoadBorrowedSidecar()
    {
        var path = BorrowedSidecarPath;
        try
        {
            if (!File.Exists(path))
                return (0, Engine.Log.BaseLsn == 0); // A fresh (or pre-sidecar) shard: the full log is the registry.
            var sidecar = JsonSerializer.Deserialize<BorrowedSidecar>(File.ReadAllBytes(path));
            if (sidecar is null || sidecar.Epoch != Engine.Log.EpochId || sidecar.Lsn < Engine.Log.BaseLsn)
                return (0, Engine.Log.BaseLsn == 0);
            foreach (var entry in sidecar.Rows)
                _borrowedRows[(new TableId(entry.Table), new RowKey(entry.Key))] = entry.Owner;
            return (sidecar.Lsn, true);
        }
        catch (Exception exception) when (exception is IOException or JsonException)
        {
            return (0, Engine.Log.BaseLsn == 0);
        }
    }

    /// <summary>
    /// The loud fallback: rebuilds the registry from row content — a Partitioned row resolving to
    /// a foreign shard is a border copy owned by that shard, unless a pending freeze names it (an
    /// entity this shard still owns, frozen mid-transfer across the line). Correct by the
    /// strategy's own definition, and a full scan, which is why the sidecar exists to make it the
    /// exception. Also the upgrade path for shard directories that predate the sidecar.
    /// </summary>
    private void RebuildBorrowedFromStore()
    {
        if (_strategy is null)
            return;
        _borrowedRows.Clear();
        var frozen = FrozenSnapshot();
        var rebuilt = 0;
        foreach (var table in Engine.Schema.Tables)
        {
            if (table.Placement != Placement.Partitioned)
                continue;
            foreach (var (key, bytes) in Engine.HotStore.Scan(table.Id))
            {
                if (frozen.Contains((table.Id, key)))
                    continue;
                var owner = _strategy.ShardForRow(table.Id, table.ToRowRef(bytes));
                if (owner != Shard)
                {
                    _borrowedRows[(table.Id, key)] = owner.Value;
                    rebuilt++;
                }
            }
        }

        LogBorrowedRebuilt(_logger, Shard.Value, rebuilt);
    }

    /// <summary>Only file-write serialization: holders never take the engine or ownership lock inside it.</summary>
    private readonly Lock _sidecarLock = new();

    // The epoch and LSN of the sidecar last saved; guarded by _sidecarLock. Read only on the async
    // path: by ImportAsync, to keep a capture it saves late from replacing a newer one, and by the
    // truncation refresh while an import is in flight.
    private (Guid Epoch, ulong Lsn) _sidecarSaved;

    // ImportAsync calls between their append and saving their sidecar; zero on the synchronous path.
    private int _importsInFlight;

    /// <summary>
    /// The truncation floor while an async import is in flight: the last saved sidecar's LSN (zero if
    /// none was saved, which removes nothing), or the stored one's where that is lower.
    /// </summary>
    private ulong HeldSidecarFloor()
    {
        ulong saved;
        lock (_sidecarLock)
        {
            saved = _sidecarSaved.Lsn;
        }

        return StoredBorrowedFloor() is { } stored ? Math.Min(saved, stored) : saved;
    }

    private void WriteBorrowedSidecar() => SaveBorrowedSidecar(CaptureBorrowedSidecar(), onlyIfNewest: false);

    /// <summary>The borrowed registry as a sidecar, consistent at the log's head. Under the ownership lock, or at recovery.</summary>
    private BorrowedSidecar CaptureBorrowedSidecar()
    {
        var entries = _borrowedRows
            .Select(static pair => new BorrowedSidecar.Entry(pair.Key.Table.Value, pair.Key.Key.ToArray(), pair.Value))
            .ToArray();
        return new BorrowedSidecar(Engine.Log.EpochId, Engine.Log.HeadLsn, entries);
    }

    /// <summary>
    /// Saves a sidecar <see cref="ImportAsync"/> captured before its record was durable. Another
    /// writer may have saved a newer one in between; the older capture is then dropped, since
    /// replacing the newer one would only lower the LSN recovery replays from.
    /// </summary>
    private void SaveBorrowedSidecarIfNewest(BorrowedSidecar sidecar) => SaveBorrowedSidecar(sidecar, onlyIfNewest: true);

    private void SaveBorrowedSidecar(BorrowedSidecar sidecar, bool onlyIfNewest)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(sidecar);
        lock (_sidecarLock)
        {
            if (onlyIfNewest && _sidecarSaved.Epoch == sidecar.Epoch && _sidecarSaved.Lsn > sidecar.Lsn)
                return;
            File.WriteAllBytes(BorrowedSidecarPath, bytes);
            Engine.NotifyFileSaved(BorrowedSidecarPath);
            _sidecarSaved = (sidecar.Epoch, sidecar.Lsn);
        }
    }

    /// <summary>
    /// How far truncation may go without stranding the borrowed sidecar the shard's next owner would
    /// read: its LSN, where the storage holds one apart from the local file, and nothing removable
    /// while it holds none. Null on a filesystem, where the file just written is that sidecar.
    /// </summary>
    private ulong? StoredBorrowedFloor()
    {
        if (!Engine.IsLogShipped)
            return null;
        if (Engine.ReadStoredElsewhere(BorrowedSidecarPath) is not { } stored)
            return 0;
        try
        {
            var sidecar = JsonSerializer.Deserialize<BorrowedSidecar>(stored);
            return sidecar is not null && sidecar.Epoch == Engine.Log.EpochId ? sidecar.Lsn : 0;
        }
        catch (JsonException)
        {
            return 0;
        }
    }

    private string BorrowedSidecarPath => Path.Combine(Directory, "borrowed.sidecar");

    /// <summary>
    /// A shard holding no timer rows at all, for a schema that declares scheduled tables, is
    /// almost always a seeding mistake — and it is the quiet kind: the shard serves reads and
    /// writes correctly and simply never ticks, so nothing fails and nothing is logged unless it
    /// is logged here. Checked at every open rather than only on a fresh shard, because timer rows
    /// deleted later leave exactly the same silence.
    /// </summary>
    private void WarnIfNoTimerRows()
    {
        var scheduled = Engine.Schema.Tables.Where(static table => table.Scheduled is not null).ToList();
        if (scheduled.Count == 0)
            return;
        var empty = new List<string>();
        Engine.ReadConsistent(_ =>
        {
            foreach (var table in scheduled)
            {
                if (!Engine.HotStore.Scan(table.Id).Any())
                    empty.Add(table.Name);
            }
        });

        if (empty.Count == scheduled.Count)
            LogShardHasNoTimers(_logger, Shard.Value, empty.Count, string.Join(", ", empty));
    }

    [LoggerMessage(EventId = 1723, EventName = "ShardHasNoTimerRows", Level = LogLevel.Warning,
        Message = "Shard {Shard} holds no rows in any of its {Count} scheduled table(s) ({Tables}), so no scheduled " +
            "reducer will ever fire on it — the shard will serve reads and writes correctly and simply never tick. " +
            "Timer rows are Placement.Local and therefore per-shard: seed them from a [Reducer(ReducerKind.Init)] " +
            "reducer, which runs on every shard as it opens (docs/CLUSTERING.md).")]
    private static partial void LogShardHasNoTimers(ILogger logger, ulong shard, int count, string tables);

    [LoggerMessage(EventId = 1716, EventName = "BorrowedRegistryRebuilt", Level = LogLevel.Warning,
        Message = "Shard {Shard}'s borrowed-row sidecar was missing or unusable while its log is truncated; the registry was " +
            "rebuilt from row content ({Rows} border copies) — correct, but a full scan. Expected once when upgrading a " +
            "pre-phase-10 shard directory; recurring, it means the sidecar is not surviving restarts.")]
    private static partial void LogBorrowedRebuilt(ILogger logger, ulong shard, int rows);

    private static WireOp[] RowRefsOf(WireOp[] rows) =>
        [.. rows.Select(static r => new WireOp(r.Kind, r.Table, r.Key, null))];

    /// <summary>
    /// Re-homes a transferred row per the strategy's <see cref="IShardStrategy.RehomingOf"/>:
    /// rewrite the ShardBy column (instancing), or assert the content already resolves here
    /// (spatial) — a transferred row whose position contradicts its destination is a protocol
    /// error, and rewriting a chunk id to a shard key would be silent corruption.
    /// </summary>
    private byte[] RehomeRow(TableSchema table, byte[] rowBytes)
    {
        if ((_strategy?.RehomingOf(table.Id) ?? RowRehoming.RewriteShardBy) == RowRehoming.RewriteShardBy)
            return RewriteShardColumn(table, rowBytes);

        var resolved = _strategy!.ShardForRow(table.Id, table.ToRowRef(rowBytes));
        if (resolved != Shard)
        {
            throw new InvalidOperationException(
                $"Handoff row of table '{table.Name}' resolves to {resolved}, not this destination {Shard}. A " +
                "ByContent strategy transfers rows only once their content places them in the destination shard — " +
                "the boundary monitor triggers past the crossing margin, so an import resolving elsewhere means the " +
                "transfer was initiated for the wrong destination.");
        }

        return rowBytes;
    }

    private byte[] RewriteShardColumn(TableSchema table, byte[] rowBytes)
    {
        if (table.ShardBy is null)
        {
            throw new InvalidOperationException(
                $"Handoff row of table '{table.Name}' cannot be re-homed: the table declares no ShardBy column.");
        }

        var boxed = RowSerializer.Deserialize(table, rowBytes);
        var column = table.Column(table.ShardBy);
        column.SetValue(boxed, Convert.ChangeType(Shard.Value, column.ClrType, System.Globalization.CultureInfo.InvariantCulture));
        return RowSerializer.Serialize(table, boxed);
    }

    public void Dispose()
    {
        Scheduler.Stop();
        Scheduler.Dispose();
        Transport.Dispose();
        Engine.Dispose();
    }

    private sealed class Collector(SchemaRegistry schema) : IHandoffCollector
    {
        public readonly List<(TableSchema Table, RowKey Key, byte[] Bytes)> Rows = [];

        public void Add<TRow>(TRow row)
            where TRow : struct
        {
            var table = schema.Get(typeof(TRow));
            if (table.Placement != Placement.Partitioned)
                throw new InvalidOperationException($"Handoff moves Partitioned rows; table '{table.Name}' is {table.Placement}.");
            object boxed = row;
            var key = SchemaKeyCodec.Encode(table.PrimaryKey, table.PrimaryKey.GetValue(boxed)!);
            Rows.Add((table, key, RowSerializer.Serialize(table, boxed)));
        }
    }
}

/// <summary>Deep-clones the options object so per-shard engines can re-root their paths.</summary>
internal static class MelangeOptionsClone
{
    private static readonly JsonSerializerOptions CloneOptions = new()
    {
        PreferredObjectCreationHandling = System.Text.Json.Serialization.JsonObjectCreationHandling.Populate,
    };

    public static MelangeDbOptions DeepClone(MelangeDbOptions source) =>
        JsonSerializer.Deserialize<MelangeDbOptions>(JsonSerializer.SerializeToUtf8Bytes(source), CloneOptions)
        ?? throw new InvalidOperationException("Options clone deserialized to null.");
}
