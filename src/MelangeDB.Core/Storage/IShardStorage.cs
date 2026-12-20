using Microsoft.Extensions.Logging;
using Microsoft.Win32.SafeHandles;

namespace MelangeDB.Core;

// The shard storage interface (road-to-0.6 phase 39). UNSTABLE BEFORE 1.0: these types are public
// so that a driver can live in its own package, not because their shape is settled. They change in
// any release, without a deprecation.

/// <summary>
/// Where a cluster's shards live. <b>Unstable before 1.0.</b>
/// <para>
/// A shard is a directory: its commit log, snapshot, sidecars and cursors. The owner works on that
/// directory with ordinary file I/O whatever the driver is, and the driver decides what the system
/// of record is: the directory itself (<see cref="FileSystemShardStorage"/>, where the operations
/// here have nothing to add), or somewhere else that the directory is a working copy of, which the
/// driver is then told about change by change.
/// </para>
/// </summary>
public interface IShardStorage
{
    /// <summary>Which <c>Cluster:ShardStorage</c> value selects this storage.</summary>
    ShardStorageKind Kind { get; }

    /// <summary>
    /// Takes a shard for an owner under a term: fences every previous owner as far as the storage
    /// can, and returns once the shard's directory holds its whole history. Blocks; call it off
    /// every lock.
    /// </summary>
    /// <exception cref="StaleTermException">The storage has already been opened under a higher term.</exception>
    IShardStore Open(ShardStoreRequest request);

    /// <summary>
    /// A value naming the place this storage keeps shards: the same for every node that reaches the
    /// same place, and different for another one. The cluster compares it, so that a node configured
    /// for another account, container or prefix is refused rather than served from. Not a secret, and
    /// it must not contain one. Created on first use; blocks. Null when the storage has no way to tell,
    /// such as a directory every node mounts under a path of its own.
    /// </summary>
    string? ReadIdentity();

    /// <summary>The shards the storage holds, in ascending order.</summary>
    IReadOnlyList<ulong> ListShards();

    /// <summary>
    /// The stored version of one file <see cref="IShardStore.PublishFile"/> publishes, for every
    /// shard that holds it, in ascending shard order. Opens and fences nothing, so it reads shards
    /// that other owners are writing. It sees every shard in the storage, not only those this node
    /// has opened, and it throws rather than leave out a shard it could not reach.
    /// </summary>
    IReadOnlyList<StoredShardFile> ReadPublishedFiles(string relativePath);

    /// <summary>
    /// Reserves an AutoInc originator for a shard that does not record one yet, atomically: of two
    /// shards asking for one originator at once, at most one is given it. Returns null when the
    /// originator is this shard's to record (asking again is not an error), or the shard that holds
    /// the reservation. A reservation outlives its shard: ids minted under it do. A storage whose
    /// shard directories are shared and written directly may have nothing to add here, and return
    /// null.
    /// </summary>
    ulong? ReserveOriginator(ulong shard, ushort originator);

    /// <summary>
    /// The shard as the storage holds it now, in a directory laid out as a shard's, for a backup to
    /// read. Opens and fences nothing, so its owner may be writing it meanwhile. The log in that
    /// directory reaches at least the snapshot beside it, has no gap, and holds no record the
    /// storage does not; no file beside it refers past it. Null when the storage holds no such shard.
    /// <para>
    /// <paramref name="scratchDirectory"/> is local to the caller and its own: a storage that has to
    /// fetch the shard writes it there. Disposing the copy removes what was written.
    /// </para>
    /// </summary>
    IShardCopy? Read(ulong shard, string scratchDirectory);

    /// <summary>
    /// A local copy of a shard another node owns, kept up from the storage, for a warm replica to
    /// follow. Opens and fences nothing. The copy is made under <paramref name="shardDataPath"/>,
    /// and does nothing until <see cref="IShardMirror.Refresh"/>. Null when the shard's directory is
    /// itself what the owner writes, so a replica follows it there.
    /// </summary>
    IShardMirror? Follow(ulong shard, string shardDataPath);

    /// <summary>
    /// Removes what the storage holds for a shard whose last owner held <paramref name="term"/>. The
    /// caller makes sure no one should own it any more. Returns false, removing nothing, when an
    /// owner has opened the shard under a later term. A shard the storage does not hold is not an
    /// error.
    /// <para>
    /// Where the storage fences owners, every owner of <paramref name="term"/> or an earlier one is
    /// refused from here on, whether it has the shard open, is opening it, or has yet to: none of
    /// them brings the shard back. An <see cref="Open"/> under a later term starts a new, empty
    /// shard. A storage whose directories are written directly cannot refuse a late owner.
    /// </para>
    /// </summary>
    bool Delete(ulong shard, long term);
}

/// <summary>
/// A local copy of a shard another node owns (<see cref="IShardStorage.Follow"/>).
/// <b>Unstable before 1.0.</b>
/// <para>
/// It holds only what was read from the storage, so whatever reads it is never ahead of the stored
/// log. One caller at a time, and nothing reads <see cref="Directory"/> while
/// <see cref="Refresh"/> runs. Disposing it removes the copy, unless an
/// <see cref="IShardStorage.Open"/> it was handed to (<see cref="ShardStoreRequest.Mirror"/>) kept
/// it as the store's directory.
/// </para>
/// </summary>
public interface IShardMirror : IDisposable
{
    /// <summary>The copy's shard directory.</summary>
    string Directory { get; }

    /// <summary>The newest LSN of the copy's log; 0 before the first refresh that found the shard.</summary>
    ulong HeadLsn { get; }

    /// <summary>
    /// Fetches what the storage holds beyond the copy, and leaves the directory readable. Blocks.
    /// Returns false when there is nothing to copy yet: no such shard, or one that never opened.
    /// </summary>
    bool Refresh();

    /// <summary>
    /// <see cref="Refresh"/>, off the calling thread: what a shard node calls, so that a replica's
    /// refresh does not hold a thread while it waits on the storage. By default on the .NET thread
    /// pool; a driver whose requests block, as the Azure drivers' do, runs it on threads of its own,
    /// so that many replicas refreshing never starve the pool (road-to-0.6 phase 40). The same rules
    /// as <see cref="Refresh"/>: one at a time, and nothing reads the directory until it completes.
    /// </summary>
    Task<bool> RefreshAsync() => Task.Run(Refresh);
}

/// <summary>A shard read by <see cref="IShardStorage.Read"/>. <b>Unstable before 1.0.</b></summary>
public interface IShardCopy : IDisposable
{
    /// <summary>The shard's directory: <c>log/</c>, <c>deadletter/</c> and the cluster's cursors. Not to be written.</summary>
    string Directory { get; }
}

/// <summary>One shard's stored version of a published file. <b>Unstable before 1.0.</b></summary>
public sealed record StoredShardFile(ulong Shard, byte[] Content);

/// <summary>What <see cref="IShardStorage.Open"/> needs. <b>Unstable before 1.0.</b></summary>
public sealed class ShardStoreRequest
{
    /// <summary>
    /// The file by which a store marks <see cref="IShardStore.Directory"/> as a working copy it made:
    /// what is in such a directory is a copy, and may be removed. A filesystem shard directory never
    /// holds it.
    /// </summary>
    public const string WorkingCopyMarker = "melange.workingcopy";

    /// <summary>The shard to open.</summary>
    public required ulong Shard { get; init; }

    /// <summary>The ownership term: the hub's fencing token for this assignment.</summary>
    public required long Term { get; init; }

    /// <summary>
    /// The node's options. The shard's directory is <c>{Cluster:ShardDataPath}/shard-{Shard}</c>,
    /// and the commit log's durability settings are read from here.
    /// </summary>
    public required MelangeDbOptions Options { get; init; }

    /// <summary>The host's logger factory, or null outside a host.</summary>
    public ILoggerFactory? LoggerFactory { get; init; }

    /// <summary>
    /// A copy of this shard that this storage's <see cref="IShardStorage.Follow"/> made, which the
    /// open may keep rather than fetch again: a replica's promotion. When it is kept,
    /// <see cref="IShardStore.Directory"/> is the copy's directory and the copy is refreshed no
    /// more. The caller still disposes it, once nothing needs what it read.
    /// </summary>
    public IShardMirror? Mirror { get; init; }
}

/// <summary>
/// One shard, open for one owner. <b>Unstable before 1.0.</b>
/// <para>
/// Every relative path is relative to <see cref="Directory"/>, with <c>/</c> as the separator. The
/// owner writes the local file first, exactly as it would with no storage behind it, and then says
/// so; the store reads the file it is told about.
/// </para>
/// <para>
/// A store whose <see cref="LogShipper"/> is null is the directory itself: the engine tells it of
/// nothing and asks it for nothing, and only disposes it.
/// </para>
/// <para>
/// The engine owns the store it is constructed with and disposes it after the commit log.
/// Disposing writes whatever the store still holds back, unless the shard has been taken by
/// another owner.
/// </para>
/// </summary>
public interface IShardStore : IDisposable
{
    /// <summary>The shard's directory: <c>log/</c>, <c>deadletter/</c> and the cluster's cursors.</summary>
    string Directory { get; }

    /// <summary>
    /// Makes the commit log durable somewhere else, or null when the directory is the system of
    /// record and the log's own fsync is what durability means. When it is not null, the storage is
    /// the system of record: nothing in <see cref="Directory"/> is trusted after this store.
    /// </summary>
    IShardLogShipper? LogShipper { get; }

    /// <summary>
    /// A file written rarely that must not be lost: the epoch, lineage, shape history and
    /// originator record. Returns once the storage holds it.
    /// </summary>
    void PublishFile(string relativePath);

    /// <summary>
    /// A file rewritten often: event checkpoints, cursors, borrowed rows. Returns at once; the
    /// storage may hold an older version for a while, and the latest version wins. It never holds a
    /// version until the commit log is durable in the storage through
    /// <paramref name="requiredLsn"/>, so what it holds never refers past the log it holds.
    /// </summary>
    void SaveFile(string relativePath, ulong requiredLsn);

    /// <summary>
    /// The version of a file the storage holds now, which is what the next owner would read, or null
    /// when it holds none. Truncation is held to this rather than to the local file.
    /// </summary>
    byte[]? ReadStoredFile(string relativePath);

    /// <summary>What was just appended to a file that only grows, such as the dead letters.</summary>
    void AppendToFile(string relativePath, ReadOnlyMemory<byte> appended);

    /// <summary>
    /// The snapshot at <c>log/melange.snapshot</c> now captures <paramref name="lsn"/>. Returns once
    /// the storage holds it: the log is truncated behind it next, so a failure must throw.
    /// </summary>
    void PublishSnapshot(ulong lsn);

    /// <summary>
    /// Writes back every saved file the log is durable enough for, without waiting for the store's
    /// own schedule.
    /// </summary>
    void Flush();
}

/// <summary>
/// The commit log's durability, for a store whose system of record is not the local file.
/// <b>Unstable before 1.0.</b> The log never calls <see cref="Ship"/> concurrently.
/// </summary>
public interface IShardLogShipper
{
    /// <summary>
    /// Blocks until the next <see cref="Ship"/> may start, for a driver that bounds how often it
    /// writes. Called before the batch is chosen, so that what is appended while waiting joins it.
    /// </summary>
    void Pace();

    /// <summary>
    /// Makes bytes <c>[from, to)</c> of the log file durable in the storage. They are whole records,
    /// the last of which is <paramref name="lastLsn"/>, and they follow what was shipped before.
    /// Returns once the storage has accepted all of them. A throw means it is unknown whether any of
    /// them arrived; the log poisons itself and ships nothing more.
    /// </summary>
    /// <exception cref="ShardStorageFencedException">Another owner holds the shard.</exception>
    void Ship(SafeFileHandle file, long from, long to, ulong lastLsn);

    /// <summary>
    /// The log no longer needs records at or below <paramref name="baseLsn"/>, all of which have been
    /// shipped and are covered by a published snapshot. The storage may drop what holds only those.
    /// </summary>
    void Truncate(ulong baseLsn);
}
