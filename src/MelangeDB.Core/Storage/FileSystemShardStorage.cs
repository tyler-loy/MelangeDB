using System.Globalization;

namespace MelangeDB.Core;

/// <summary>
/// The default shard storage: a directory per shard under <c>Cluster:ShardDataPath</c>, on a
/// filesystem every shard node reaches. <b>Unstable before 1.0.</b>
/// <para>
/// The directory is the system of record, so there is nothing to publish, save or ship: the owner's
/// own file writes and fsyncs are the storage. The fence is the commit log's term segments
/// (road-to-0.4 phase 30), applied when the log opens.
/// </para>
/// </summary>
public sealed class FileSystemShardStorage : IShardStorage
{
    private const string DirectoryPrefix = "shard-";
    private readonly string _root;

    /// <param name="shardDataPath"><c>Cluster:ShardDataPath</c>.</param>
    public FileSystemShardStorage(string shardDataPath)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardDataPath);
        _root = shardDataPath;
    }

    public ShardStorageKind Kind => ShardStorageKind.FileSystem;

    public IShardStore Open(ShardStoreRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        var directory = ShardDirectory(request.Shard);
        Directory.CreateDirectory(directory);
        return new Store(directory);
    }

    /// <summary>None: the same directory may be mounted under different paths, and nothing is written to tell them apart.</summary>
    public string? ReadIdentity() => null;

    public IReadOnlyList<ulong> ListShards()
    {
        if (!Directory.Exists(_root))
            return [];
        var shards = new List<ulong>();
        foreach (var directory in Directory.EnumerateDirectories(_root, DirectoryPrefix + "*"))
        {
            var name = Path.GetFileName(directory);
            if (ulong.TryParse(name.AsSpan(DirectoryPrefix.Length), NumberStyles.None, CultureInfo.InvariantCulture, out var shard))
                shards.Add(shard);
        }

        shards.Sort();
        return shards;
    }

    public IReadOnlyList<StoredShardFile> ReadPublishedFiles(string relativePath)
    {
        ArgumentException.ThrowIfNullOrEmpty(relativePath);
        if (!Directory.Exists(_root))
            return [];
        var files = new List<StoredShardFile>();
        foreach (var directory in Directory.EnumerateDirectories(_root, DirectoryPrefix + "*"))
        {
            if (!ulong.TryParse(Path.GetFileName(directory).AsSpan(DirectoryPrefix.Length), out var shard))
                continue;
            try
            {
                files.Add(new StoredShardFile(shard, File.ReadAllBytes(Path.Combine(directory, relativePath))));
            }
            catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
            {
                // Not there, or being deleted by a reap.
            }
        }

        files.Sort(static (a, b) => a.Shard.CompareTo(b.Shard));
        return files;
    }

    /// <summary>
    /// Nothing to reserve: every node sees every shard's record the moment it is written, which is
    /// what the caller's own check of <see cref="ReadPublishedFiles"/> reads.
    /// </summary>
    public ulong? ReserveOriginator(ulong shard, ushort originator) => null;

    /// <summary>The shard's own directory: nothing is copied, and a reader shares it with the owner.</summary>
    public IShardCopy? Read(ulong shard, string scratchDirectory)
    {
        var directory = ShardDirectory(shard);
        return Directory.Exists(directory) ? new InPlace(directory) : null;
    }

    /// <summary>None: a replica follows the directory the owner writes.</summary>
    public IShardMirror? Follow(ulong shard, string shardDataPath) => null;

    /// <summary>The term is not consulted: the directory is the shard, and nothing in it fences a deletion.</summary>
    public bool Delete(ulong shard, long term)
    {
        var directory = ShardDirectory(shard);
        if (!Directory.Exists(directory))
            return true;

        // The originator record first: a delete interrupted after it leaves a directory that can
        // never hand the retired originator back to the hub as a record (#335).
        var record = Path.Combine(directory, "log", OriginatorRecord.FileName);
        if (File.Exists(record))
            File.Delete(record);
        Directory.Delete(directory, recursive: true);
        return true;
    }

    private string ShardDirectory(ulong shard) => Path.Combine(_root, $"{DirectoryPrefix}{shard}");

    private sealed class InPlace(string directory) : IShardCopy
    {
        public string Directory => directory;

        public void Dispose()
        {
        }
    }

    /// <summary>Nothing to add to the owner's own file I/O.</summary>
    private sealed class Store(string directory) : IShardStore
    {
        public string Directory => directory;

        public IShardLogShipper? LogShipper => null;

        public void PublishFile(string relativePath)
        {
        }

        public void SaveFile(string relativePath, ulong requiredLsn)
        {
        }

        public byte[]? ReadStoredFile(string relativePath)
        {
            try
            {
                return File.ReadAllBytes(Path.Combine(directory, relativePath));
            }
            catch (Exception exception) when (exception is FileNotFoundException or DirectoryNotFoundException)
            {
                return null;
            }
        }

        public void AppendToFile(string relativePath, ReadOnlyMemory<byte> appended)
        {
        }

        public void PublishSnapshot(ulong lsn)
        {
        }

        public void Flush()
        {
        }

        public void Dispose()
        {
        }
    }
}
