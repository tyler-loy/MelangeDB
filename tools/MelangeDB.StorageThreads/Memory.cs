using System.Diagnostics;
using MelangeDB.Core;
using Microsoft.Win32.SafeHandles;

namespace MelangeDB.StorageThreads;

/// <summary>
/// A shard storage that keeps nothing but costs what a remote one does: every shipment of the log,
/// published file and snapshot waits out <see cref="Latency"/> on the thread that makes it, as a
/// synchronous request to the service waits. No Docker and no account, so it runs anywhere; what it
/// measures is the engine's threads, not a driver's. It has no replicas to follow.
/// </summary>
internal sealed class MemoryShardStorage(Latency latency, int minAppendMs) : IShardStorage
{
    public ShardStorageKind Kind => ShardStorageKind.FileSystem;

    public IShardStore Open(ShardStoreRequest request)
    {
        var directory = Path.Combine(request.Options.Cluster.ShardDataPath, $"shard-{request.Shard}");
        Directory.CreateDirectory(directory);
        return new MemoryShardStore(directory, new MemoryShipper(latency, minAppendMs), latency);
    }

    public string? ReadIdentity() => null;

    public IReadOnlyList<ulong> ListShards() => [];

    public IReadOnlyList<StoredShardFile> ReadPublishedFiles(string relativePath) => [];

    public ulong? ReserveOriginator(ulong shard, ushort originator) => null;

    public IShardCopy? Read(ulong shard, string scratchDirectory) => null;

    public IShardMirror? Follow(ulong shard, string shardDataPath) => null;

    public bool Delete(ulong shard, long term) => true;

    private sealed class MemoryShardStore(string directory, MemoryShipper shipper, Latency latency) : IShardStore
    {
        public string Directory { get; } = directory;

        public IShardLogShipper? LogShipper => shipper;

        public void PublishFile(string relativePath) => Request();

        public void SaveFile(string relativePath, ulong requiredLsn)
        {
            // Returns at once, as a driver's does; the upload is the driver's own business.
        }

        public byte[]? ReadStoredFile(string relativePath) => null;

        public void AppendToFile(string relativePath, ReadOnlyMemory<byte> appended) => Request();

        public void PublishSnapshot(ulong lsn) => Request();

        public void Flush()
        {
        }

        public void Dispose()
        {
        }

        private void Request()
        {
            Requests.Seen(logWrite: false);
            latency.Wait();
        }
    }

    /// <summary>The log's shipments: one request each, at most one every <c>minAppendMs</c>, as the blob driver paces its appends.</summary>
    private sealed class MemoryShipper(Latency latency, int minAppendMs) : IShardLogShipper
    {
        private long _lastShip;

        public void Pace()
        {
            if (minAppendMs <= 0 || _lastShip == 0)
                return;
            var wait = TimeSpan.FromMilliseconds(minAppendMs) - Stopwatch.GetElapsedTime(_lastShip);
            if (wait > TimeSpan.Zero)
                Thread.Sleep(wait);
        }

        public void Ship(SafeFileHandle file, long from, long to, ulong lastLsn)
        {
            Requests.Seen(logWrite: true);
            latency.Wait();
            _lastShip = Stopwatch.GetTimestamp();
        }

        public void Truncate(ulong baseLsn)
        {
        }
    }
}
