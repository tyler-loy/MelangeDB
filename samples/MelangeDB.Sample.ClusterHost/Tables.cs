namespace MelangeDB.Sample.ClusterHost;

/// <summary>
/// A player on the map: the spatial table. Its chunk decides its shard, so it lives on whichever
/// shard node owns that part of the world, and moves with the player across a block boundary.
/// </summary>
[Table(Public = true, Placement = Placement.Partitioned, ShardBy = nameof(ChunkId))]
public partial struct Explorer
{
    [PrimaryKey]
    public Identity PlayerId;

    public string Name;

    [Index]
    public uint ChunkId;

    public int Steps;

    /// <summary>The node that committed the last step: shows which shard node served it.</summary>
    public string LastNode;

    /// <summary>The newest notice this shard node held at the last step, read from its Replicated copy.</summary>
    public string LastNotice;
}

/// <summary>
/// Where each player's session is attached: written on the hub, read by the shard strategy when the
/// gateway picks a player's shard. Projected into Postgres when the hub has a connection string.
/// </summary>
[Table(Public = true, Placement = Placement.Global, Tier = StorageTier.HotWithRelationalBackplane)]
public partial struct Home
{
    [PrimaryKey]
    public Identity PlayerId;

    public ulong Shard;
}

/// <summary>The notice board: written on the hub, a read-only copy on every shard node.</summary>
[Table(Public = true, Placement = Placement.Replicated, Residency = Residency.Resident)]
public partial struct Notice
{
    [PrimaryKey]
    public uint Id;

    public string Text;
}
