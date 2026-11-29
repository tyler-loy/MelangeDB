using System.Text.Json;

namespace MelangeDB.Core;

/// <summary>
/// The AutoInc originator a log's ids are minted under, persisted in the <c>melange.originator</c>
/// sidecar beside <c>melange.epoch</c> (#335). A cluster shard writes it the first time it opens,
/// and from then on the shard's own directory, not the hub's memory, says which prefix its ids
/// carry: a hub that forgot its membership (an in-memory store restarted, a store restored from an
/// older backup, a cluster restored from an archive) learns it back from the shards instead of
/// re-minting originators in whatever order shards happen to be visited, which could hand one
/// shard another's prefix and repeat its ids.
/// <para>
/// A directory without the sidecar has never opened as a shard under this build: a single-node or
/// hub log (originator 0, never recorded), or a shard written before the record existed.
/// </para>
/// </summary>
public static class OriginatorRecord
{
    /// <summary>The sidecar's file name, beside the log.</summary>
    public const string FileName = "melange.originator";

    /// <summary>The originator recorded in <paramref name="logDirectory"/>, or null when nothing is recorded.</summary>
    public static ushort? Read(string logDirectory)
    {
        var path = Path.Combine(logDirectory, FileName);
        return File.Exists(path) ? Parse(File.ReadAllBytes(path), path) : null;
    }

    /// <summary>The originator a record's content holds; <paramref name="path"/> names it when it is damaged.</summary>
    /// <exception cref="InvalidDataException">The content is not a record.</exception>
    internal static ushort Parse(ReadOnlySpan<byte> content, string path)
    {
        try
        {
            var document = JsonSerializer.Deserialize<Document>(content);
            return document is { Originator: > 0 and <= ushort.MaxValue }
                ? (ushort)document.Originator
                : throw new InvalidDataException(Damaged(path));
        }
        catch (JsonException exception)
        {
            throw new InvalidDataException(Damaged(path), exception);
        }
    }

    /// <summary>Records <paramref name="originator"/> atomically and durably — see <see cref="DurableFile"/>.</summary>
    public static void Write(string logDirectory, ushort originator)
    {
        ArgumentOutOfRangeException.ThrowIfZero(originator);
        DurableFile.WriteAllBytes(Path.Combine(logDirectory, FileName), JsonSerializer.SerializeToUtf8Bytes(new Document(originator)));
    }

    private static string Damaged(string path) =>
        $"The originator sidecar '{path}' does not hold an originator between 1 and {ushort.MaxValue}. It records which " +
        "AutoInc prefix this shard's ids carry, so a hub that lost its membership can learn it back; restore it from " +
        "backup rather than deleting it.";

    private sealed record Document(int Originator);
}
