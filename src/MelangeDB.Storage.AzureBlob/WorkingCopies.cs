using System.Globalization;
using MelangeDB.Core;

namespace MelangeDB.Storage.AzureBlob;

/// <summary>
/// A node's working copies of shards whose system of record is elsewhere, the same for both Azure
/// drivers: one folder per shard under <c>Cluster:ShardDataPath</c>, marked as the driver's, holding
/// one directory per open or copy of the shard.
/// </summary>
internal static class WorkingCopies
{
    /// <summary>The shard's local folder: the marker, and one directory for each open or copy of it.</summary>
    public static string Root(string shardDataPath, ulong shard) =>
        Path.Combine(shardDataPath, $"shard-{shard.ToString(CultureInfo.InvariantCulture)}");

    /// <summary>
    /// Makes the shard's local folder ready and removes what earlier opens left there: nothing local
    /// is trusted. Only a folder a driver made is touched, so that pointing
    /// <c>Cluster:ShardDataPath</c> at a filesystem cluster's shards refuses rather than deletes them.
    /// <para>
    /// What is still in use stays where the operating system says so, and is left to be removed by a
    /// later open. Where it does not (Linux removes open files), whoever held it keeps writing to
    /// paths under its own directory, which no later open reads.
    /// </para>
    /// </summary>
    /// <param name="storage">The storage as messages name it, such as "Azure Blob shard storage".</param>
    public static void Prepare(string shardDataPath, ulong shard, string storage, params string?[] keep)
    {
        var root = Root(shardDataPath, shard);
        var marker = Path.Combine(root, ShardStoreRequest.WorkingCopyMarker);
        if (Directory.Exists(root))
        {
            if (!File.Exists(marker) && Directory.EnumerateFiles(root, "*", SearchOption.AllDirectories).Any())
            {
                throw new InvalidOperationException(
                    $"'{root}' holds files and is not a working copy of {storage} (it has no " +
                    $"{ShardStoreRequest.WorkingCopyMarker}). It looks like a filesystem shard directory, and opening it would delete it. " +
                    "Point Cluster:ShardDataPath at a node-local directory of its own.");
            }
        }

        Directory.CreateDirectory(root);
        File.WriteAllText(marker, $"{storage}'s working copies. Each open of the shard makes one of its own, from the account.\n");
        var kept = keep.OfType<string>().Select(Path.GetFullPath).ToList();
        foreach (var child in Directory.EnumerateDirectories(root))
        {
            if (!kept.Contains(Path.GetFullPath(child), StringComparer.OrdinalIgnoreCase))
                TryRemove(child);
        }

        foreach (var file in Directory.EnumerateFiles(root))
        {
            if (Path.GetFileName(file) != ShardStoreRequest.WorkingCopyMarker)
                File.Delete(file);
        }
    }

    public static void TryRemove(string directory)
    {
        try
        {
            if (Directory.Exists(directory))
                Directory.Delete(directory, recursive: true);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            // Still open by a former owner on this node; a later open removes it.
        }
    }

    /// <summary>Writes a file of the shard into a local directory, refusing a path that leaves it.</summary>
    public static void WriteLocal(string directory, string relativePath, byte[] content)
    {
        var path = Path.GetFullPath(Path.Combine(directory, relativePath));
        if (!path.StartsWith(Path.GetFullPath(directory) + Path.DirectorySeparatorChar, StringComparison.Ordinal))
            throw new InvalidDataException($"The shard storage names a file outside the shard: '{relativePath}'.");
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.WriteAllBytes(path, content);
    }

    /// <summary>The term in a stored name relative to its shard (<c>log/{term}…</c>, <c>state/{term}-…</c>), or null for a name without one.</summary>
    public static long? TermOf(ReadOnlySpan<char> relativeName)
    {
        var slash = relativeName.IndexOf('/');
        return slash > 0
            && relativeName.Length >= slash + 21
            && long.TryParse(relativeName.Slice(slash + 1, 20), NumberStyles.None, CultureInfo.InvariantCulture, out var term)
                ? term
                : null;
    }
}

/// <summary>A shard read into a scratch directory, removed with it.</summary>
internal sealed class ScratchShardCopy(string directory) : IShardCopy
{
    public string Directory => directory;

    public static void Remove(string directory)
    {
        try
        {
            if (System.IO.Directory.Exists(directory))
                System.IO.Directory.Delete(directory, recursive: true);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            // Scratch left behind; nothing reads it again.
        }
    }

    public void Dispose() => Remove(directory);
}
