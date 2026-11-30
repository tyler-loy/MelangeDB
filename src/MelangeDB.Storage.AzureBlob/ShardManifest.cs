using System.Text.Json;
using System.Text.Json.Serialization;

namespace MelangeDB.Storage.AzureBlob;

/// <summary>
/// A shard's one pointer: <c>shard-{k}/manifest.json</c>, a block blob replaced only with
/// <c>If-Match</c>. Whatever it does not name is not part of the shard. Only the owner that wrote it
/// last replaces it, and a takeover replaces it, which is what stops every earlier owner from
/// changing it again.
/// </summary>
internal sealed record ShardManifest
{
    public const int CurrentVersion = 1;

    public int Version { get; init; } = CurrentVersion;

    /// <summary>The ownership term of the last takeover.</summary>
    public required long Term { get; init; }

    /// <summary>The incarnation that took the shard last: unique per takeover, so an earlier open of the same term is told apart.</summary>
    public required string Owner { get; init; }

    /// <summary>
    /// A shard that was deleted: nothing else is named, and <see cref="Term"/> is above every term
    /// that owned it, so that an owner of one of those cannot create the shard again. The manifest is
    /// what remains of a deleted shard.
    /// </summary>
    public bool Deleted { get; init; }

    /// <summary>The highest LSN truncation has removed from the stored log.</summary>
    public ulong BaseLsn { get; init; }

    /// <summary>The log's segments, in log order. Only the owner's live one, and the next it has prepared, are unsealed.</summary>
    public List<Segment> Segments { get; init; } = [];

    public SnapshotEntry? Snapshot { get; init; }

    /// <summary>The rarely written files (epoch, lineage, shapes, originator), base64, by their path in the shard directory.</summary>
    public SortedDictionary<string, string> Files { get; init; } = new(StringComparer.Ordinal);

    /// <summary>
    /// The blob prefix holding the owner's often-written files. A takeover copies them into its own
    /// prefix before it points here, so a former owner's later writes land where nobody reads.
    /// </summary>
    public string State { get; init; } = "";

    /// <summary>The append blobs holding the files that only grow (dead letters), in the order written.</summary>
    public List<AppendEntry> Appended { get; init; } = [];

    /// <summary>
    /// Azure Files only: a takeover that holds the manifest's lease and has not committed yet. A
    /// takeover of a lower term that reads it stands down, so two long takeovers cannot keep breaking
    /// each other's leases. Never written by the blob driver.
    /// </summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Claim? Taking { get; init; }

    internal sealed record Segment(string Name, long Term, bool Sealed, ulong? LastLsn)
    {
        /// <summary>Azure Files only: the file's fixed size, set when it was created. Never written by the blob driver.</summary>
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public long? Size { get; init; }
    }

    internal sealed record Claim(long Term, string Owner);

    internal sealed record SnapshotEntry(string Name, ulong Lsn);

    internal sealed record AppendEntry(string Name, string File);

    public byte[] Serialize() => JsonSerializer.SerializeToUtf8Bytes(this);

    public static ShardManifest Parse(ReadOnlySpan<byte> bytes, string name)
    {
        var manifest = JsonSerializer.Deserialize<ShardManifest>(bytes)
            ?? throw new InvalidDataException($"'{name}' is empty.");
        return manifest.Version == CurrentVersion
            ? manifest
            : throw new InvalidDataException($"'{name}' has shard manifest version {manifest.Version}; this build reads version {CurrentVersion}.");
    }
}
