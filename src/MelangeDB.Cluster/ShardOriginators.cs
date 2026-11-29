using MelangeDB.Core;

namespace MelangeDB.Cluster;

/// <summary>
/// A shard could not open under the originator the hub assigned it (#335): its directory records
/// another, or another shard's directory already records the assigned one. <see cref="Report"/> is
/// the record the hub needs to adopt so the next open succeeds.
/// </summary>
internal sealed class OriginatorConflictException(string message, RecordedOriginator report) : InvalidOperationException(message)
{
    public RecordedOriginator Report { get; } = report;
}

/// <summary>
/// The shard side of #335: every shard's directory records the AutoInc originator its ids carry
/// (<see cref="OriginatorRecord"/>), and a shard opens only under that one. The hub's membership
/// store is then never the only copy. A hub that forgot it learns it back from these records, in
/// each node's registration and in the report of any open they refused, instead of minting
/// originators again in first-visit order and handing one shard another's prefix.
/// <para>
/// The records of <em>other</em> shards are read through the shard storage
/// (<see cref="IShardStorage.ReadPublishedFiles"/>), never from this node's directories: with
/// storage elsewhere, a node holds working copies of only the shards it has opened.
/// </para>
/// </summary>
internal static class ShardOriginators
{
    private const string Prefix = "shard-";

    /// <summary>The record's path inside a shard's directory, as the storage names it.</summary>
    public const string RecordPath = "log/" + OriginatorRecord.FileName;

    /// <summary>The log directory of <paramref name="shard"/> under <paramref name="shardDataPath"/>.</summary>
    public static string LogDirectory(string shardDataPath, ShardKey shard) =>
        Path.Combine(shardDataPath, $"{Prefix}{shard.Value}", "log");

    /// <summary><see cref="Claim(IShardStorage, string, ShardKey, ushort, Action{string})"/> for shards in a filesystem.</summary>
    public static void Claim(string shardDataPath, ShardKey shard, ushort assigned) =>
        Claim(
            new FileSystemShardStorage(shardDataPath), Path.Combine(shardDataPath, $"{Prefix}{shard.Value}"), shard, assigned,
            static _ => { });

    /// <summary>
    /// Makes sure <paramref name="shard"/>'s directory records <paramref name="assigned"/> before
    /// its engine opens: confirms a matching record, or writes one into a directory that has none.
    /// A record is written only when no other shard in the storage records the same originator and
    /// none holds its reservation, so no two shards ever mint under one prefix. Throws
    /// <see cref="OriginatorConflictException"/> instead of opening when the records disagree.
    /// </summary>
    /// <param name="storage">Where every shard's record is read from.</param>
    /// <param name="shardDirectory">The opened shard's directory (<see cref="IShardStore.Directory"/>).</param>
    /// <param name="shard">The shard being opened.</param>
    /// <param name="assigned">The originator the hub assigned it.</param>
    /// <param name="publish">Publishes a newly written record to the storage (<see cref="IShardStore.PublishFile"/>), so the next shard to open sees it at once.</param>
    public static void Claim(IShardStorage storage, string shardDirectory, ShardKey shard, ushort assigned, Action<string> publish)
    {
        var logDirectory = Path.Combine(shardDirectory, "log");
        if (OriginatorRecord.Read(logDirectory) is { } recorded)
        {
            if (recorded == assigned)
                return;
            throw new OriginatorConflictException(
                $"{shard}'s directory records AutoInc originator {recorded}, but the hub assigned it {assigned}; " +
                "the membership store has forgotten the originator it minted. The shard stays closed rather than mint ids " +
                $"under another prefix, and the hub adopts originator {recorded} from this node's next heartbeat.",
                new RecordedOriginator(shard, recorded));
        }

        foreach (var other in Inventory(storage))
        {
            if (other.Originator == assigned && other.Shard != shard)
            {
                throw new OriginatorConflictException(
                    $"The hub assigned {shard} AutoInc originator {assigned}, but {other.Shard}'s directory already records it; " +
                    "the membership store has forgotten the originator it minted. The shard stays closed rather than repeat " +
                    $"{other.Shard}'s ids, and the hub hands it a fresh originator from this node's next heartbeat.",
                    other);
            }
        }

        // The check above and the write below are two steps, and another new shard can be between
        // them with the same number. The storage gives it to one of the two.
        if (storage.ReserveOriginator(shard.Value, assigned) is { } holder)
        {
            throw new OriginatorConflictException(
                $"The hub assigned {shard} AutoInc originator {assigned}, but {new ShardKey(holder)} holds it in the shard " +
                "storage; the membership store has forgotten the originator it minted. The shard stays closed rather than " +
                "repeat its ids, and the hub hands it a fresh originator from this node's next heartbeat.",
                new RecordedOriginator(new ShardKey(holder), assigned));
        }

        Directory.CreateDirectory(logDirectory);
        OriginatorRecord.Write(logDirectory, assigned);
        publish(RecordPath);
    }

    /// <summary>Every originator recorded under <paramref name="shardDataPath"/>, for shards in a filesystem.</summary>
    public static List<RecordedOriginator> Inventory(string shardDataPath) => Inventory(new FileSystemShardStorage(shardDataPath));

    /// <summary>
    /// Every originator the storage's shards record. A record that does not parse is left out: its
    /// own open refuses it, loudly. A storage that cannot be read throws.
    /// </summary>
    public static List<RecordedOriginator> Inventory(IShardStorage storage)
    {
        var recorded = new List<RecordedOriginator>();
        foreach (var file in storage.ReadPublishedFiles(RecordPath))
        {
            try
            {
                recorded.Add(new RecordedOriginator(
                    new ShardKey(file.Shard), OriginatorRecord.Parse(file.Content, $"shard {file.Shard}'s {RecordPath}")));
            }
            catch (InvalidDataException)
            {
                // Damaged: not a record anyone can adopt.
            }
        }

        return recorded;
    }
}
