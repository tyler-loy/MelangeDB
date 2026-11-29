using MelangeDB.Cluster;
using MelangeDB.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace MelangeDB.Sample.ClusterHost;

/// <summary>
/// The world's geometry, which is the game's knowledge rather than MelangeDB's: a chunk id packs
/// two signed 16-bit chunk coordinates as <c>(cx &lt;&lt; 16) | cy</c>, and a shard is a block of 4
/// by 4 chunks.
/// </summary>
public static class World
{
    public const int BlockWidthChunks = 4;

    public const int BlockHeightChunks = 4;

    public static uint ChunkId(int cx, int cy) => (uint)((cx << 16) | (ushort)cy);

    // Sign-extended both ways, so the world reaches west and south of chunk (0, 0) too.
    public static ChunkPosition ChunkOf(ulong chunkId) => new((short)(chunkId >> 16), (short)(chunkId & 0xFFFF));

    public static ShardKey ShardOfBlock(int blockX, int blockY) => SpatialShardStrategy.ShardOfBlock(blockX, blockY);

    /// <summary>
    /// Registers the spatial strategy and what migrates with a player. A session's shard is the
    /// caller's <see cref="Home"/> row on the hub, or block (0, 0) before their first spawn.
    /// </summary>
    public static IServiceCollection AddWorld(this IServiceCollection services)
    {
        services.AddSingleton<IShardStrategy>(static provider => new SpatialShardStrategy(
            provider.GetRequiredService<SchemaRegistry>(),
            new SpatialGeometry
            {
                BlockWidthChunks = BlockWidthChunks,
                BlockHeightChunks = BlockHeightChunks,
                DecodeChunk = ChunkOf,
            },
            static session => new ShardKey(
                session.HubDb.Find<Home>(session.Identity)?.Shard ?? ShardOfBlock(0, 0).Value),
            provider.GetRequiredService<IOptionsMonitor<MelangeDbOptions>>()));
        services.AddSingleton<IHandoffSet, ExplorerHandoffSet>();
        services.AddSingleton<IMigrationAnchors, ExplorerAnchors>();
        services.AddSingleton<IShardTransferListener>(static provider => new HomeTransferListener(provider));
        return services;
    }

    /// <summary>The rows that move with a player: just their explorer.</summary>
    private sealed class ExplorerHandoffSet : IHandoffSet
    {
        public void Collect(Identity player, ShardKey shard, IDbView shardDb, IHandoffCollector rows)
        {
            if (shardDb.Find<Explorer>(player) is { } explorer)
                rows.Add(explorer);
        }
    }

    /// <summary>The explorer row anchors its player's migration, with hysteresis at block edges.</summary>
    private sealed class ExplorerAnchors : IMigrationAnchors
    {
        public MigrationAnchor? AnchorOf(TableSchema table, in RowRef row) =>
            table.Name == nameof(Explorer)
                ? new MigrationAnchor((Identity)row.Column(nameof(Explorer.PlayerId))!, Immediate: false)
                : null;
    }

    /// <summary>Keeps <see cref="Home"/> current after a handoff, so the gateway attaches the player where they now are.</summary>
    private sealed class HomeTransferListener(IServiceProvider services) : IShardTransferListener
    {
        public void OnTransferred(Identity entity, ShardKey from, ShardKey to) =>
            services.GetRequiredService<MelangeReducerHost>().Call(nameof(WorldReducers.SetHomeShard), entity, to.Value);
    }
}
