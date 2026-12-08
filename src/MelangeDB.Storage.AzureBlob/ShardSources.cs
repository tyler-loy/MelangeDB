using System.Globalization;
using MelangeDB.Core;

namespace MelangeDB.Storage.AzureBlob;

/// <summary>
/// A stopped filesystem cluster's shard directories, read and locked for a push into either Azure
/// driver: every one is read before anything is written, so a running engine, or a log that would not
/// recover, refuses the push with the storage untouched. Disposing releases the locks.
/// </summary>
internal sealed class ShardSources : IDisposable
{
    private ShardSources(string directory, List<ulong> shards, List<ShardDirectoryReader> readers, List<string> skipped)
    {
        Directory = directory;
        Shards = shards;
        Readers = readers;
        Skipped = skipped;
    }

    /// <summary>The directory, as a full path.</summary>
    public string Directory { get; }

    public List<ulong> Shards { get; }

    /// <summary>One reader per shard, in the order of <see cref="Shards"/>.</summary>
    public List<ShardDirectoryReader> Readers { get; }

    /// <summary>Shard directories with no log, which are left out.</summary>
    public List<string> Skipped { get; }

    public static string ShardDirectory(string shardDataPath, ulong shard) =>
        Path.Combine(shardDataPath, $"shard-{shard.ToString(CultureInfo.InvariantCulture)}");

    /// <exception cref="DirectoryNotFoundException"><paramref name="shardDataPath"/> does not exist.</exception>
    /// <exception cref="InvalidOperationException">The directory holds no shard, or one in use, or a working copy.</exception>
    /// <exception cref="InvalidDataException">A shard's log would not recover.</exception>
    public static ShardSources Open(string shardDataPath, long maxRunBytes)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardDataPath);
        var source = Path.GetFullPath(shardDataPath);
        if (!System.IO.Directory.Exists(source))
            throw new DirectoryNotFoundException($"'{source}' does not exist.");
        var candidates = new FileSystemShardStorage(source).ListShards();
        var shards = new List<ulong>();
        var skipped = new List<string>();
        foreach (var shard in candidates)
        {
            // A node's working copy has no log of its own; the reader refuses it by its marker.
            var directory = ShardDirectory(source, shard);
            if (System.IO.Directory.Exists(Path.Combine(directory, "log")) || File.Exists(Path.Combine(directory, ShardStoreRequest.WorkingCopyMarker)))
                shards.Add(shard);
            else
                skipped.Add(directory);
        }

        if (shards.Count == 0)
        {
            var hint = System.IO.Directory.Exists(Path.Combine(source, "log"))
                ? " It looks like one shard's directory: name the directory that holds it."
                : "";
            throw new InvalidOperationException(
                $"'{source}' holds no shard directory with a log (shard-{{k}}/log). Name the directory Cluster:ShardDataPath names.{hint}");
        }

        var readers = new List<ShardDirectoryReader>(shards.Count);
        try
        {
            foreach (var shard in shards)
                readers.Add(ShardDirectoryReader.Open(ShardDirectory(source, shard), maxRunBytes));
            return new ShardSources(source, shards, readers, skipped);
        }
        catch
        {
            foreach (var reader in readers)
                reader.Dispose();
            throw;
        }
    }

    public void Dispose()
    {
        foreach (var reader in Readers)
            reader.Dispose();
    }
}
