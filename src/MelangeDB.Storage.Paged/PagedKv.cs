using MelangeDB.Core;
using Microsoft.Extensions.Logging;

namespace MelangeDB.Storage.Paged;

/// <summary>
/// Which of a paged store's two key-value spaces a <see cref="IPagedKv"/> holds: row records, or
/// the out-of-line payloads of large bytes columns (see <see cref="RowBlobSplitter"/>).
/// </summary>
internal enum PagedKvSpace
{
    Main,
    Blob,
}

/// <summary>
/// One key-value space of the paged hot store: the only part of <see cref="PagedHotStore"/> that
/// talks to a storage engine. Everything else the store does (the key directory, secondary
/// indexes, residency, read views, blob splitting) is engine-agnostic and stays in the store, so a
/// different engine is one implementation of this interface.
/// <para>
/// MelangeLog is the only engine shipped since 0.6, and the seam stays anyway: the bake-off's
/// LMDB, RocksDB and ZoneTree adapters implement it, the tests inject flush faults through it, and
/// a next engine would be measured through it the way MelangeLog was. Folding MelangeLog into the
/// store would cost all three and save one interface call per engine call, beside a disk read.
/// </para>
/// <para>
/// Every call is made under the store's own lock, one at a time, so an implementation need not be
/// thread-safe. A key is a 4-byte big-endian table id and the encoded primary key, plus an ordinal
/// byte in the blob space. Most are short, but an engine must take any length the commit log can
/// record (#307): a key it refused would reach the log first and then fail on every replay.
/// </para>
/// </summary>
internal interface IPagedKv : IDisposable
{
    /// <summary>
    /// Reads a value, or null when absent. <paramref name="faulted"/> says the read waited on
    /// storage rather than being served from memory, as best the engine can tell.
    /// </summary>
    byte[]? Read(ReadOnlySpan<byte> key, out bool faulted);

    /// <summary>
    /// Reads <c>keys[i]</c> into <c>values[i]</c> (null when absent), with the reads in flight
    /// together where the engine can do that. Returns how many reads waited on storage.
    /// </summary>
    int ReadMany(ReadOnlySpan<byte[]> keys, Span<byte[]?> values);

    /// <summary>Inserts or overwrites. A value shorter than the previous one reads back at exactly its own length.</summary>
    void Upsert(ReadOnlySpan<byte> key, ReadOnlySpan<byte> value);

    /// <summary>Removes the key. Absent is a no-op.</summary>
    void Delete(ReadOnlySpan<byte> key);

    /// <summary>The memory this space may hold data in (its buffer pool or in-memory log), for statistics.</summary>
    long CapacityBytes { get; }

    /// <summary>
    /// The space's log statistics, <see cref="HotStoreLogStatistics.Space"/> left for the store to
    /// name. Read <b>without</b> the store lock (statistics are), so advisory and possibly a call behind.
    /// </summary>
    HotStoreLogStatistics Statistics { get; }
}

/// <summary>
/// A space that reclaims its own log while the store runs (#287): superseded and deleted records are
/// dropped by copying a segment's live records forward and deleting the segment. The store drives it
/// from one background thread, in bounded steps under the store lock, so writers and readers
/// interleave between steps.
/// </summary>
internal interface ICompactingPagedKv
{
    /// <summary>
    /// <b>Off</b> the store lock, on the compaction thread only: brings the pages the next step will
    /// read into memory, so that step's reads under the lock are copies, not disk waits. Touches only
    /// the segment being compacted, which nothing but a step on this same thread can delete.
    /// </summary>
    void PrepareCompactionStep();

    /// <summary>
    /// Under the store lock: one step of at most about <paramref name="byteBudget"/> bytes copied.
    /// Compacts only while the log exceeds <paramref name="triggerRatio"/> times its live bytes (a
    /// segment with nothing live is deleted regardless). Throws <see cref="InvalidDataException"/>
    /// for a segment it cannot read, which it then leaves alone for good.
    /// </summary>
    CompactionStep Compact(double triggerRatio, long byteBudget);
}

/// <summary>What one <see cref="ICompactingPagedKv.Compact"/> step did, and whether there is more to do now.</summary>
internal readonly record struct CompactionStep(bool MoreWork, long RelocatedBytes, long ReclaimedBytes, int SegmentsDropped);

/// <summary>
/// Opens the key-value spaces of one store. The store is a projection rebuilt from the commit log
/// on every start, so a space always opens <b>empty</b>: files a previous run left for it are
/// stale and are deleted, and the engine's own durability, checkpoints and recovery stay off.
/// </summary>
internal interface IPagedKvFactory
{
    /// <summary>The engine's name, for logs and benchmark labels.</summary>
    string EngineName { get; }

    /// <summary>
    /// Opens <paramref name="space"/> in <paramref name="directory"/>, empty, holding up to
    /// <paramref name="memoryBudgetBytes"/> (a power of two) of data in memory.
    /// <paramref name="hashBucketsHint"/> is the store's index-size estimate, for engines that
    /// size a hash index up front.
    /// </summary>
    IPagedKv Open(string directory, PagedKvSpace space, long memoryBudgetBytes, long hashBucketsHint);
}

/// <summary>The engine the paged store runs on.</summary>
internal static class PagedEngines
{
    /// <summary>MelangeLog, configured from <c>HotStore:MelangeLog:*</c>.</summary>
    public static IPagedKvFactory Default(HotStoreOptions? options = null, ILoggerFactory? loggerFactory = null) =>
        new MelangeLogPagedKvFactory(
            MelangeLogTuning.Default with { ReadMode = options?.MelangeLog.ReadMode ?? MelangeLogReadMode.Mmap },
            logger: loggerFactory?.CreateLogger<MelangeLogPagedKvFactory>());
}
