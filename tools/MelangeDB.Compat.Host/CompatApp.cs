using MelangeDB.Cluster;
using Microsoft.Extensions.DependencyInjection;

namespace MelangeDB.Compat.Host;

// ---- The suite's world: two blocks of 8x8 chunks side by side, one shard each. ----
// Blocks this size leave rows 2 to 5 and columns 2 to 5 of a block outside every border band but
// the one between the two blocks (Cluster:BorderBandChunks = 2), so walking between them never
// approaches, and so never creates, a third shard.
// Every table placement the cluster moves between processes is here: Partitioned rows that hand off
// and border-replicate, an AutoInc table (originators), a Replicated table, Global tables, and a
// domain event forwarded from the shards to a handler on the hub. The schema is identical on both
// sides of a mixed cluster: a schema change is a stop-the-fleet deploy (docs/MIGRATION.md), so the
// suite tests a MelangeDB upgrade, never an application one.

/// <summary>The chunk-id encoding: <c>(cx &lt;&lt; 16) | cy</c>, as in the cluster tests and the load tool.</summary>
public static class Chunks
{
    public const int BlockW = 8;

    public const int BlockH = 8;

    public static uint Id(int cx, int cy) => (uint)((cx << 16) | (ushort)cy);

    public static ChunkPosition At(ulong id) => new((int)(id >> 16), (int)(id & 0xFFFF));
}

/// <summary>A player's position: the anchor their handoff follows. <see cref="Seq"/> is the caller's step counter.</summary>
[Table(Public = true, Placement = Placement.Partitioned, ShardBy = nameof(ChunkId))]
public partial struct PlayerPos
{
    [PrimaryKey]
    public Identity PlayerId;

    [Index]
    public uint ChunkId;

    public long Seq;
}

/// <summary>Player-owned state that follows the player on handoff: what a transfer must not lose.</summary>
[Table(Public = true, Placement = Placement.Partitioned, ShardBy = nameof(ChunkId))]
public partial struct Pack
{
    [PrimaryKey]
    public Identity PlayerId;

    [Index]
    public uint ChunkId;

    public long Gold;

    public long LastItem;
}

/// <summary>A row standing still in one chunk: placed in a border band, it is what border batches carry.</summary>
[Table(Public = true, Placement = Placement.Partitioned, ShardBy = nameof(ChunkId))]
public partial struct Beacon
{
    [PrimaryKey]
    public ulong Id;

    [Index]
    public uint ChunkId;

    public long Value;
}

/// <summary>AutoInc ids carry the shard's originator in their top bits: a moved shard must keep minting under its own.</summary>
[Table(Public = true, Placement = Placement.Partitioned, ShardBy = nameof(ChunkId))]
public partial struct Note
{
    [PrimaryKey]
    [AutoInc]
    public ulong Id;

    [Index]
    public uint ChunkId;

    public string Text;
}

/// <summary>Hub truth replicated into every shard engine.</summary>
[Table(Public = true, Placement = Placement.Replicated)]
public partial struct ItemDef
{
    [PrimaryKey]
    public long Id;

    public string Name;
}

/// <summary>Which shard owns each player's rows, on the hub: the session locator reads it, the transfer listener writes it.</summary>
[Table(Public = true, Placement = Placement.Global)]
public partial struct PlayerShardMap
{
    [PrimaryKey]
    public Identity PlayerId;

    public ulong Shard;
}

/// <summary>Written on the hub by the <see cref="NoteWritten"/> handler: proof that a shard's event reached the hub.</summary>
[Table(Public = true, Placement = Placement.Global)]
public partial struct Tally
{
    [PrimaryKey]
    public string Key;

    public long Count;
}

/// <summary>Published by <see cref="CompatReducers.WriteNote"/> on a shard; handled on the hub.</summary>
public sealed record NoteWritten(string Text);

public sealed class CompatReducers
{
    /// <summary>Hub: places the caller (on first connect) and keeps the map current after transfers.</summary>
    [Reducer]
    public void SetPlayerShard(ReducerContext ctx, ulong shard)
    {
        if (ctx.Db.PlayerShardMap.PlayerId.Find(ctx.Caller) is { } existing)
            ctx.Db.PlayerShardMap.Update(existing with { Shard = shard });
        else
            ctx.Db.PlayerShardMap.Insert(new PlayerShardMap { PlayerId = ctx.Caller, Shard = shard });
    }

    /// <summary>One step: the position and its companion move together, in one local transaction.</summary>
    [Reducer]
    public void Move(ReducerContext ctx, uint chunkId, long seq)
    {
        if (ctx.Db.PlayerPos.PlayerId.Find(ctx.Caller) is { } pos)
            ctx.Db.PlayerPos.Update(pos with { ChunkId = chunkId, Seq = seq });
        else
            ctx.Db.PlayerPos.Insert(new PlayerPos { PlayerId = ctx.Caller, ChunkId = chunkId, Seq = seq });

        if (ctx.Db.Pack.PlayerId.Find(ctx.Caller) is { } pack)
            ctx.Db.Pack.Update(pack with { ChunkId = chunkId });
        else
            ctx.Db.Pack.Insert(new Pack { PlayerId = ctx.Caller, ChunkId = chunkId });
    }

    [Reducer]
    public void EarnGold(ReducerContext ctx, long amount)
    {
        var pack = ctx.Db.Pack.PlayerId.Find(ctx.Caller) ?? throw new RejectedException("no pack; Move first");
        ctx.Db.Pack.Update(pack with { Gold = pack.Gold + amount });
    }

    [Reducer]
    public void SetBeacon(ReducerContext ctx, ulong id, uint chunkId, long value)
    {
        if (ctx.Db.Beacon.Id.Find(id) is { } existing)
            ctx.Db.Beacon.Update(existing with { ChunkId = chunkId, Value = value });
        else
            ctx.Db.Beacon.Insert(new Beacon { Id = id, ChunkId = chunkId, Value = value });
    }

    [Reducer]
    public void WriteNote(ReducerContext ctx, uint chunkId, string text)
    {
        ctx.Db.Note.Insert(new Note { ChunkId = chunkId, Text = text });
        ctx.Publish(new NoteWritten(text));
    }

    /// <summary>Hub: a Replicated write. Reads and writes only hub tables, so it runs on the hub.</summary>
    [Reducer]
    public void DefineItem(ReducerContext ctx, long id, string name)
    {
        if (ctx.Db.ItemDef.Id.Find(id) is { } existing)
            ctx.Db.ItemDef.Update(existing with { Name = name });
        else
            ctx.Db.ItemDef.Insert(new ItemDef { Id = id, Name = name });
    }

    /// <summary>
    /// The caller's shard: refuses unless the shard's replica of <see cref="ItemDef"/> holds the item.
    /// It writes the caller's <see cref="Pack"/>, which is what makes it run on the shard.
    /// </summary>
    [Reducer]
    public void RequireItem(ReducerContext ctx, long id, string name)
    {
        var item = ctx.Db.ItemDef.Id.Find(id) ?? throw new RejectedException($"item {id} has not replicated to this shard");
        if (item.Name != name)
            throw new RejectedException($"item {id} is '{item.Name}' on this shard, not '{name}'");
        var pack = ctx.Db.Pack.PlayerId.Find(ctx.Caller) ?? throw new RejectedException("no pack; Move first");
        ctx.Db.Pack.Update(pack with { LastItem = id });
    }

    /// <summary>Hub: counts one handled event.</summary>
    [Reducer]
    public void CountEvent(ReducerContext ctx, string key)
    {
        if (ctx.Db.Tally.Key.Find(key) is { } existing)
            ctx.Db.Tally.Update(existing with { Count = existing.Count + 1 });
        else
            ctx.Db.Tally.Insert(new Tally { Key = key, Count = 1 });
    }
}

public sealed class CompatProducers
{
    /// <summary>Reads the caller's own pack: a producer that runs on the caller's shard.</summary>
    [Producer]
    public long MyGold(ProducerContext ctx) => ctx.Db.Pack.PlayerId.Find(ctx.Caller)?.Gold ?? -1;
}

/// <summary>The rows that follow a player: position and pack.</summary>
public sealed class CompatHandoffSet : IHandoffSet
{
    public void Collect(Identity anchor, ShardKey shard, IDbView shardDb, IHandoffCollector rows)
    {
        if (shardDb.Find<PlayerPos>(anchor) is { } pos)
            rows.Add(pos);
        if (shardDb.Find<Pack>(anchor) is { } pack)
            rows.Add(pack);
    }
}

/// <summary>The position row anchors migration, with hysteresis.</summary>
public sealed class CompatAnchors : IMigrationAnchors
{
    public MigrationAnchor? AnchorOf(MelangeDB.Core.TableSchema table, in RowRef row) => table.Name switch
    {
        nameof(PlayerPos) => new MigrationAnchor((Identity)row.Column(nameof(PlayerPos.PlayerId))!, Immediate: false),
        _ => null,
    };
}

/// <summary>Keeps the hub's session-to-shard map current. Idempotent.</summary>
public sealed class CompatTransferListener(IServiceProvider services) : IShardTransferListener
{
    public void OnTransferred(Identity entity, ShardKey from, ShardKey to) =>
        services.GetRequiredService<MelangeDB.Core.MelangeReducerHost>().Call(nameof(CompatReducers.SetPlayerShard), entity, to.Value);
}

/// <summary>Counts every forwarded <see cref="NoteWritten"/> on the hub, keyed by its text.</summary>
public sealed class NoteWrittenHandler(IServiceProvider services) : IEventHandler<NoteWritten>
{
    public Task HandleAsync(NoteWritten @event, CancellationToken cancellationToken)
    {
        services.GetRequiredService<MelangeDB.Core.MelangeReducerHost>().Call(nameof(CompatReducers.CountEvent), Identity.Hash("compat-events"), @event.Text);
        return Task.CompletedTask;
    }
}
