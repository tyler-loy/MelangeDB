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
/// The shard side of #335: every shard directory records the AutoInc originator its ids carry
/// (<see cref="OriginatorRecord"/>), and a shard opens only under that one. The hub's membership
/// store is then never the only copy. A hub that forgot it learns it back from these records, in
/// each node's registration and in the report of any open they refused, instead of minting
/// originators again in first-visit order and handing one shard another's prefix.
/// </summary>
internal static class ShardOriginators
{
    private const string Prefix = "shard-";

    /// <summary>The log directory of <paramref name="shard"/> under <paramref name="shardDataPath"/>.</summary>
    public static string LogDirectory(string shardDataPath, ShardKey shard) =>
        Path.Combine(shardDataPath, $"{Prefix}{shard.Value}", "log");

    /// <summary>
    /// Makes sure <paramref name="shard"/>'s directory records <paramref name="assigned"/> before
    /// its engine opens: confirms a matching record, or writes one into a directory that has none.
    /// A record is written only when no other shard's directory records the same originator,
    /// so no two directories ever mint under one prefix. Throws
    /// <see cref="OriginatorConflictException"/> instead of opening when the records disagree.
    /// </summary>
    public static void Claim(string shardDataPath, ShardKey shard, ushort assigned)
    {
        var logDirectory = LogDirectory(shardDataPath, shard);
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

        foreach (var other in Inventory(shardDataPath))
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

        Directory.CreateDirectory(logDirectory);
        OriginatorRecord.Write(logDirectory, assigned);
    }

    /// <summary>
    /// Every originator recorded under <paramref name="shardDataPath"/>, read from shared storage.
    /// A directory whose record cannot be read is left out: its own open refuses it, loudly.
    /// </summary>
    public static List<RecordedOriginator> Inventory(string shardDataPath)
    {
        var recorded = new List<RecordedOriginator>();
        if (!Directory.Exists(shardDataPath))
            return recorded;
        foreach (var directory in Directory.EnumerateDirectories(shardDataPath, Prefix + "*"))
        {
            if (!ulong.TryParse(Path.GetFileName(directory).AsSpan(Prefix.Length), out var shard))
                continue;
            try
            {
                if (OriginatorRecord.Read(Path.Combine(directory, "log")) is { } originator)
                    recorded.Add(new RecordedOriginator(new ShardKey(shard), originator));
            }
            catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or InvalidDataException)
            {
                // Being deleted by a reap, or damaged: neither is a record anyone can adopt.
            }
        }

        return recorded;
    }
}
