using Microsoft.Extensions.Logging;

namespace MelangeDB.Core;

/// <summary>
/// Backup, restore, and verify over the <c>.mbak</c> archive format — the API the `melange` CLI
/// verbs call, public so an operator's own tooling can call the same thing the CLI does. The
/// design writes itself off one shipped fact: the commit log is the source of truth and every
/// store is a projection of it. So an archive is the truth, not the projections — snapshot plus
/// log tail plus sidecars, per engine — and a restore materializes directories that ordinary
/// recovery boots, the way every restart already does.
/// </summary>
public static class MelangeBackup
{
    /// <summary>
    /// The offline backup: captures a stopped server's data directory into
    /// <paramref name="outputPath"/>. Refuses a directory whose log is open by a live process,
    /// and writes the archive to a temp file swapped in atomically, so an interrupted backup
    /// never leaves a plausible-looking partial archive behind.
    /// </summary>
    public static BackupSummary Create(string dataDirectory, string outputPath)
    {
        var tempPath = outputPath + ".tmp";
        try
        {
            return CreateAt(dataDirectory, tempPath, outputPath);
        }
        catch
        {
            try
            {
                File.Delete(tempPath);
            }
            catch (IOException)
            {
                // Best-effort; the capture failure is the one worth surfacing.
            }

            throw;
        }
    }

    private static BackupSummary CreateAt(string dataDirectory, string tempPath, string outputPath)
    {
        BackupSummary summary;
        using (var stream = new FileStream(tempPath, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            var writer = new ArchiveFrameWriter(stream);
            writer.WriteHeader();
            writer.WriteFrame(
                ArchiveFrameType.Manifest,
                System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new ArchiveManifest
                {
                    CapturedAtUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                    Engines = [ArchiveFormat.SingleNodeEngineKey],
                }));
            var engine = DataDirectoryCapture.Capture(dataDirectory, ArchiveFormat.SingleNodeEngineKey, writer);
            writer.WriteFrame(
                ArchiveFrameType.ArchiveEnd,
                System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new ArchiveFooter { Engines = 1 }));
            stream.Flush(flushToDisk: true);
            summary = new BackupSummary([engine], writer.BytesWritten);
        }

        DurableFile.Replace(tempPath, outputPath);
        return summary;
    }

    /// <summary>
    /// The online backup: streams a live engine into <paramref name="destination"/> at a fenced
    /// LSN while commits continue, holding a truncation pin for exactly the stream's duration.
    /// This is what <c>/melange/backup</c> serves; it is public so in-process tooling (a
    /// scheduled job inside the host, say) can take the same capture without HTTP in between.
    /// </summary>
    public static BackupSummary CreateOnline(MelangeEngine engine, Stream destination)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(destination);
        var writer = new ArchiveFrameWriter(destination);
        writer.WriteHeader();
        writer.WriteFrame(
            ArchiveFrameType.Manifest,
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new ArchiveManifest
            {
                CapturedAtUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                Engines = [ArchiveFormat.SingleNodeEngineKey],
            }));
        var summary = OnlineEngineCapture.Capture(engine, ArchiveFormat.SingleNodeEngineKey, writer);
        writer.WriteFrame(
            ArchiveFrameType.ArchiveEnd,
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new ArchiveFooter { Engines = 1 }));
        return new BackupSummary([summary], writer.BytesWritten);
    }

    /// <summary>
    /// The cluster backup: the hub's own engine plus every shard engine found under
    /// <paramref name="shardDataPath"/> on shared storage, under one manifest keyed by shard.
    /// One fenced LSN per engine — the archive is <b>per-shard consistent, not globally
    /// consistent</b>, because there is no global total order to capture; cross-shard skew is
    /// bounded by the capture window. The hub's engine streams under a truncation pin; shard
    /// engines stream handle-consistently over shared storage while their owners keep serving
    /// them, with no remote pin and no quiesce. Restore materializes <c>hub/</c> (point the
    /// hub's <c>CommitLog:Path</c> there) and <c>shards/shard-k/</c> (point every node's
    /// <c>Cluster:ShardDataPath</c> at <c>shards/</c>).
    /// </summary>
    public static BackupSummary CreateClusterOnline(MelangeEngine hubEngine, string shardDataPath, Stream destination)
    {
        ArgumentNullException.ThrowIfNull(hubEngine);
        ArgumentNullException.ThrowIfNull(destination);
        var shardDirectories = Directory.Exists(shardDataPath)
            ? Directory.EnumerateDirectories(shardDataPath, ArchiveFormat.ShardEngineKeyPrefix + "*")
                .Where(static dir => LogSegments.IsLogDirectory(Path.Combine(dir, "log")))
                .OrderBy(static dir => Path.GetFileName(dir), StringComparer.Ordinal)
                .ToList()
            : [];

        var writer = new ArchiveFrameWriter(destination);
        writer.WriteHeader();
        writer.WriteFrame(
            ArchiveFrameType.Manifest,
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new ArchiveManifest
            {
                CapturedAtUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                Engines = [ArchiveFormat.HubEngineKey, .. shardDirectories.Select(static dir => Path.GetFileName(dir)!)],
            }));

        var engines = new List<BackupEngineSummary>
        {
            OnlineEngineCapture.Capture(hubEngine, ArchiveFormat.HubEngineKey, writer),
        };
        foreach (var directory in shardDirectories)
            engines.Add(SharedStorageCapture.Capture(directory, Path.GetFileName(directory)!, writer));

        writer.WriteFrame(
            ArchiveFrameType.ArchiveEnd,
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new ArchiveFooter { Engines = engines.Count }));
        return new BackupSummary(engines, writer.BytesWritten);
    }

    /// <summary>
    /// <see cref="CreateClusterOnline(MelangeEngine, string, Stream)"/> for a cluster whose shards
    /// live in <paramref name="shards"/> rather than in a filesystem the hub reaches (beta): the
    /// hub's engine, then every shard the storage holds, each read while its owner keeps writing it.
    /// The archive is the same, per-shard consistent and not globally consistent, and restores into
    /// the same directories. A shard's capture holds what the storage held when it was read: commits
    /// the owner has not yet stored (<c>CommitLog:FsyncPolicy = Interval</c>) are not in it.
    /// </summary>
    /// <param name="hubEngine">The hub's live engine.</param>
    /// <param name="shards">The shard storage. Nothing in it is opened, fenced or changed.</param>
    /// <param name="scratchDirectory">A local directory of the caller's own; one shard at a time is fetched into it, and removed once captured.</param>
    /// <param name="destination">Where the archive is streamed.</param>
    /// <param name="whileReading">Brackets each fetch from the storage, during which nothing reaches <paramref name="destination"/>.</param>
    /// <exception cref="InvalidOperationException">A shard was removed while the backup ran.</exception>
    public static BackupSummary CreateClusterOnline(
        MelangeEngine hubEngine, IShardStorage shards, string scratchDirectory, Stream destination, Func<IDisposable>? whileReading = null)
    {
        ArgumentNullException.ThrowIfNull(hubEngine);
        ArgumentNullException.ThrowIfNull(shards);
        ArgumentException.ThrowIfNullOrEmpty(scratchDirectory);
        ArgumentNullException.ThrowIfNull(destination);

        // A shard that has published its epoch has opened at least once; one that has not holds
        // nothing to restore. The manifest names them all before any is fetched.
        List<(ulong Shard, string Key)> booted;
        using (whileReading?.Invoke())
        {
            booted = shards.ReadPublishedFiles("log/" + FileCommitLog.EpochFileName)
                .Select(static file => (file.Shard, Key: ArchiveFormat.ShardEngineKeyPrefix + file.Shard))
                .OrderBy(static shard => shard.Key, StringComparer.Ordinal)
                .ToList();
        }

        var writer = new ArchiveFrameWriter(destination);
        writer.WriteHeader();
        writer.WriteFrame(
            ArchiveFrameType.Manifest,
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new ArchiveManifest
            {
                CapturedAtUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                Engines = [ArchiveFormat.HubEngineKey, .. booted.Select(static shard => shard.Key)],
            }));

        var engines = new List<BackupEngineSummary>
        {
            OnlineEngineCapture.Capture(hubEngine, ArchiveFormat.HubEngineKey, writer),
        };
        foreach (var (shard, key) in booted)
        {
            IShardCopy? copy;
            using (whileReading?.Invoke())
            {
                copy = shards.Read(shard, scratchDirectory);
            }

            using (copy)
            {
                if (copy is null)
                    throw new InvalidOperationException($"Shard {shard} was removed while the backup ran; take the backup again.");
                engines.Add(SharedStorageCapture.Capture(copy.Directory, key, writer));
            }
        }

        writer.WriteFrame(
            ArchiveFrameType.ArchiveEnd,
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new ArchiveFooter { Engines = engines.Count }));
        return new BackupSummary(engines, writer.BytesWritten);
    }

    /// <summary>
    /// Materializes data directories from <paramref name="archivePath"/> into an empty
    /// <paramref name="targetDirectory"/> — a rewind, for replacement, not cloning: a fresh epoch
    /// is always minted, so clients holding pre-restore resume cursors are refused resume and
    /// full-resync. Any failure removes everything the restore wrote.
    /// <para>
    /// <paramref name="options"/> carries the point-in-time cut (<see cref="RestoreOptions.AtLsn"/>):
    /// the restored world stops at that LSN, with everything above it left in the archive. The
    /// cut is bounded by the archive's own snapshot floor and its captured head, and is refused
    /// on cluster archives, whose engines were captured at different fences.
    /// </para>
    /// </summary>
    public static RestoreSummary Restore(string archivePath, string targetDirectory, RestoreOptions? options = null)
        => ArchiveRestore.Restore(archivePath, targetDirectory, options);

    /// <summary>
    /// Materializes an <b>explicitly different world</b> from a production archive — the
    /// staging-seeded-from-production verb. Everything a restore does (fresh epoch, empty target,
    /// all-or-nothing), plus the two deltas that make "different world" true rather than
    /// aspirational: subscriber checkpoints are <b>dropped, not clamped</b>, because a clone has
    /// no subscribers yet and production's event-delivery state resuming in staging is the exact
    /// confusion this verb exists to prevent; and a provenance sidecar records what this world is
    /// a clone of, so the support question is answered by a file and by every boot's log.
    /// <para>
    /// A separate verb rather than a restore flag, per phase 15's settlement: the semantics differ
    /// in kind, and a flag would invite using one where the other was meant. What the archive
    /// cannot carry, the operator still owns — a clone needs its own Postgres schema (the phase 08
    /// bootstrap fills an empty one), its own data directory, and its own fleet. Originators are
    /// untouched: they exist so allocators that might meet never collide, and two worlds whose
    /// stores, tiers, and clients never meet collide nowhere.
    /// </para>
    /// </summary>
    public static RestoreSummary Clone(string archivePath, string targetDirectory)
        => ArchiveRestore.Restore(archivePath, targetDirectory, new ArchiveRestore.RestorePlan(IsClone: true));

    /// <summary>
    /// The file-level boot proof: runs the real recovery machinery — the actual
    /// <see cref="FileCommitLog"/> constructor, the snapshot opened under the restored epoch, every
    /// sidecar parsed — against a scratch copy of <paramref name="restoredDirectory"/>, so a
    /// checked restore stays byte-identical to an unchecked one. Throws the refusal a boot would
    /// have thrown, on a day the operator chose rather than one the outage did.
    /// <para>
    /// What it cannot prove, it says it cannot prove: index builds, residency, and the shape
    /// guard's judgement all need the application's registry. Use
    /// <see cref="CheckRestore(string, SchemaRegistry, ILoggerFactory?)"/> where that lives.
    /// </para>
    /// </summary>
    public static RestoreCheckReport CheckRestore(string restoredDirectory)
        => RestoreCheck.Run(restoredDirectory, schema: null, loggers: null);

    /// <summary>
    /// The full boot proof, run where the schema lives: the ordinary engine constructor with the
    /// application's own registry — recovery, the shape guard, the projection rebuild — reporting
    /// per-table row counts and returning without serving. One line in a staging runbook, and
    /// CI-able: restore last night's archive, check it, alert on the refusal.
    /// </summary>
    public static RestoreCheckReport CheckRestore(string restoredDirectory, SchemaRegistry schema, ILoggerFactory? loggerFactory = null)
    {
        ArgumentNullException.ThrowIfNull(schema);
        return RestoreCheck.Run(restoredDirectory, schema, loggerFactory);
    }

    /// <summary>
    /// Reads a data directory's clone provenance, or null when the world is not a clone — the
    /// programmatic form of the same answer <see cref="CloneProvenance"/> gives at boot.
    /// </summary>
    public static CloneProvenance? ReadProvenance(string dataDirectory)
        => CloneProvenance.TryRead(dataDirectory);

    /// <summary>
    /// CRC-walks every frame and dry-replays the archive into an in-memory projection, reporting
    /// per-table row counts and the LSN range. Any corruption throws
    /// <see cref="InvalidDataException"/> naming the frame. An unverified backup is a hope, not a
    /// backup — run this in CI against every nightly archive.
    /// </summary>
    public static BackupVerifyReport Verify(string archivePath)
        => ArchiveVerifier.Verify(archivePath);
}

/// <summary>One engine's capture, as recorded in the archive.</summary>
public sealed record BackupEngineSummary(
    string Key,
    Guid SourceEpoch,
    ulong BaseLsn,
    ulong SnapshotLsn,
    ulong HeadLsn,
    long SnapshotRows,
    long TailRecords);

/// <summary>What a backup wrote: the engines captured and the archive's size in bytes.</summary>
public sealed record BackupSummary(IReadOnlyList<BackupEngineSummary> Engines, long TotalBytes);

/// <summary>
/// How a restore differs from the plain rewind. Empty is the plain rewind; a separate type
/// because the interesting restores are the ones that need saying out loud at the call site.
/// </summary>
public sealed record RestoreOptions
{
    /// <summary>
    /// Restore the world as of this LSN, discarding everything the archive holds above it — the
    /// moment just before the mistake. Null restores the whole capture. Must sit between the
    /// archive's snapshot LSN and its captured head, inclusive; single-engine archives only.
    /// </summary>
    public ulong? AtLsn { get; init; }
}

/// <summary>
/// One engine as restored: its fresh epoch (minted always — a restore is a rewind, and the mint
/// is what forces stale resume cursors into a full resync) and where its files landed.
/// </summary>
/// <param name="HeadLsn">The restored world's head — the point-in-time cut, or the captured head.</param>
/// <param name="CapturedHeadLsn">The head the archive holds. Above <paramref name="HeadLsn"/> only for a point-in-time restore, and the difference is what was left behind.</param>
public sealed record RestoredEngineSummary(
    string Key,
    Guid NewEpoch,
    ulong SnapshotLsn,
    ulong HeadLsn,
    ulong CapturedHeadLsn,
    string Directory);

/// <summary>What a restore materialized.</summary>
public sealed record RestoreSummary(IReadOnlyList<RestoredEngineSummary> Engines);

/// <summary>One verified engine: its identity and the dry-replay's per-table live row counts.</summary>
public sealed record VerifiedEngineReport(
    BackupEngineSummary Identity,
    IReadOnlyDictionary<uint, long> RowsByTable);

/// <summary>A verify that returned (rather than throwing) proves every frame intact.</summary>
public sealed record BackupVerifyReport(long CapturedAtUnixMs, IReadOnlyList<VerifiedEngineReport> Engines);
