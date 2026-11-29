using MelangeDB.Cluster;
using MelangeDB.Core;
using Microsoft.Extensions.Options;

namespace MelangeDB.Sample.ClusterHost;

/// <summary>
/// The game's reducers. Where each runs is derived from the tables it touches: <c>Spawn</c>,
/// <c>SetHomeShard</c> and <c>PostNotice</c> touch only Global and Replicated tables, so they run
/// on the hub; <c>Step</c> writes a Partitioned table, so the gateway routes it to the caller's
/// shard node.
/// </summary>
public sealed class WorldReducers(IOptionsMonitor<MelangeDbOptions> options)
{
    /// <summary>Places the caller in block (<paramref name="blockX"/>, <paramref name="blockY"/>): the shard their session attaches to.</summary>
    [Reducer]
    public void Spawn(ReducerContext ctx, int blockX, int blockY)
    {
        var shard = World.ShardOfBlock(blockX, blockY).Value;
        if (ctx.Db.Home.PlayerId.Find(ctx.Caller) is { } home)
            ctx.Db.Home.Update(home with { Shard = shard });
        else
            ctx.Db.Home.Insert(new Home { PlayerId = ctx.Caller, Shard = shard });
    }

    /// <summary>Hub-side: records the caller's new shard after a handoff (the transfer listener calls it).</summary>
    [Reducer]
    public void SetHomeShard(ReducerContext ctx, ulong shard)
    {
        // Inline rather than shared with Spawn: a body that hands ctx to a helper is one the site
        // analysis cannot see through, and it would run on a shard.
        if (ctx.Db.Home.PlayerId.Find(ctx.Caller) is { } home)
            ctx.Db.Home.Update(home with { Shard = shard });
        else
            ctx.Db.Home.Insert(new Home { PlayerId = ctx.Caller, Shard = shard });
    }

    /// <summary>One step onto <paramref name="chunkId"/>, on the shard node that owns the caller's block.</summary>
    [Reducer]
    public void Step(ReducerContext ctx, string name, uint chunkId)
    {
        if (string.IsNullOrWhiteSpace(name))
            throw new RejectedException("An explorer needs a name.");

        // A read of the Replicated table: this node's own copy, which the hub keeps current.
        var notice = "";
        var newest = 0u;
        foreach (var row in ctx.Db.Notice.Iter())
        {
            if (row.Id >= newest)
                (newest, notice) = (row.Id, row.Text);
        }

        var node = options.CurrentValue.Cluster.NodeName;
        if (ctx.Db.Explorer.PlayerId.Find(ctx.Caller) is { } explorer)
        {
            ctx.Db.Explorer.Update(explorer with
            {
                Name = name,
                ChunkId = chunkId,
                Steps = explorer.Steps + 1,
                LastNode = node,
                LastNotice = notice,
            });
        }
        else
        {
            ctx.Db.Explorer.Insert(new Explorer
            {
                PlayerId = ctx.Caller,
                Name = name,
                ChunkId = chunkId,
                Steps = 1,
                LastNode = node,
                LastNotice = notice,
            });
        }
    }

    /// <summary>Pins a notice to the board. Runs on the hub; every shard node gets a read-only copy.</summary>
    [Reducer]
    public void PostNotice(ReducerContext ctx, uint id, string text)
    {
        if (ctx.Db.Notice.Id.Find(id) is { } existing)
            ctx.Db.Notice.Update(existing with { Text = text });
        else
            ctx.Db.Notice.Insert(new Notice { Id = id, Text = text });
    }
}
