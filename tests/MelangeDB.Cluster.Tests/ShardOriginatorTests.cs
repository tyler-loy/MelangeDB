using MelangeDB.Core;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// A shard's directory, not the hub's memory, is the source of truth for its AutoInc originator
/// (#335). A hub that forgot its membership (an in-memory store restarted, a cluster restored from
/// an archive that does not carry the membership file) mints originators again in first-visit
/// order; asked for in the other order, it would hand each shard the other's prefix, and each would
/// then mint ids the other already used.
/// </summary>
public sealed class ShardOriginatorTests
{
    private const string BackupOwnerRole = "melange-backup-owner";

    [Fact]
    public async Task A_hub_that_forgot_its_membership_learns_each_shards_originator_back_from_its_directory()
    {
        var root = Directory.CreateTempSubdirectory("melange-originators-").FullName;
        static void InMemory(IServiceCollection services) =>
            services.AddSingleton<IMembershipStore, InMemoryMembershipStore>();

        Dictionary<ulong, ushort> before;
        await using (var first = await ClusterFixture.StartAsync(shardNodes: 2, dataRoot: root, configureHub: InMemory))
        {
            first.KeepData = true;
            await SpawnAsync(first, 93);
            await SpawnAsync(first, 94);
            before = OriginatorsOf(first, 93, 94);
            Assert.Equal(OriginatorRecord.Read(Path.Combine(root, "shards", "shard-93", "log")), before[93]);
        }

        await using var second = await ClusterFixture.StartAsync(shardNodes: 2, dataRoot: root, configureHub: InMemory);
        await AssertEachShardKeptItsOriginatorAsync(second, before);
    }

    [Fact]
    public async Task A_cluster_restored_from_an_archive_keeps_every_shards_originator()
    {
        var scratch = Directory.CreateTempSubdirectory("melange-originators-backup-").FullName;
        var archive = Path.Combine(scratch, "cluster.mbak");
        try
        {
            Dictionary<ulong, ushort> before;
            var fixture = await ClusterFixture.StartAsync(
                shardNodes: 2,
                extraSettings: new Dictionary<string, string?> { ["MelangeDb:Backup:Enabled"] = "true" });
            await using (fixture)
            {
                await SpawnAsync(fixture, 95);
                await SpawnAsync(fixture, 96);
                before = OriginatorsOf(fixture, 95, 96);

                using var http = new HttpClient();
                http.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue(
                    "Bearer", TestTokens.For("operator", role: BackupOwnerRole));
                var response = await http.GetAsync(
                    new Uri($"http://127.0.0.1:{fixture.GatewayUri.Port}/melange/backup"), TestContext.Current.CancellationToken);
                Assert.True(response.IsSuccessStatusCode);
                await File.WriteAllBytesAsync(archive, await response.Content.ReadAsByteArrayAsync(TestContext.Current.CancellationToken), TestContext.Current.CancellationToken);
            }

            // The restore carries each shard's record. It does not carry the hub's membership
            // file, so the restored hub starts with an empty store.
            var restoreRoot = Path.Combine(scratch, "restored");
            MelangeBackup.Restore(archive, restoreRoot);
            Assert.Equal(before[95], OriginatorRecord.Read(Path.Combine(restoreRoot, "shards", "shard-95", "log")));
            Assert.Equal(before[96], OriginatorRecord.Read(Path.Combine(restoreRoot, "shards", "shard-96", "log")));
            Assert.False(File.Exists(Path.Combine(restoreRoot, "hub", FileMembershipStore.FileName)));

            var newRoot = Path.Combine(scratch, "reborn");
            Directory.CreateDirectory(Path.Combine(newRoot, "hub"));
            Directory.Move(Path.Combine(restoreRoot, "hub"), Path.Combine(newRoot, "hub", "log"));
            Directory.Move(Path.Combine(restoreRoot, "shards"), Path.Combine(newRoot, "shards"));
            await using var reborn = await ClusterFixture.StartAsync(shardNodes: 2, dataRoot: newRoot);
            await AssertEachShardKeptItsOriginatorAsync(reborn, before);
        }
        finally
        {
            try
            {
                Directory.Delete(scratch, recursive: true);
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }
    }

    [Fact]
    public async Task A_new_shard_is_never_handed_an_originator_a_directory_records()
    {
        var root = Directory.CreateTempSubdirectory("melange-originators-new-").FullName;
        static void InMemory(IServiceCollection services) =>
            services.AddSingleton<IMembershipStore, InMemoryMembershipStore>();

        Dictionary<ulong, ushort> before;
        await using (var first = await ClusterFixture.StartAsync(shardNodes: 1, dataRoot: root, configureHub: InMemory))
        {
            first.KeepData = true;
            await SpawnAsync(first, 97);
            before = OriginatorsOf(first, 97);
        }

        // The forgetful store would mint the new shard the first originator again, which shard
        // 97's ids already carry. The registration's records raised the store's high-water mark.
        await using var second = await ClusterFixture.StartAsync(shardNodes: 1, dataRoot: root, configureHub: InMemory);
        await SpawnAsync(second, 98);
        var fresh = OriginatorsOf(second, 98)[98];
        Assert.NotEqual(before[97], fresh);
        Assert.Equal(fresh, OriginatorRecord.Read(Path.Combine(root, "shards", "shard-98", "log")));
    }

    /// <summary>
    /// Visits the shards in the opposite order to the first life, writes on each again, and checks
    /// that each kept its originator and that no id repeats across them.
    /// </summary>
    private static async Task AssertEachShardKeptItsOriginatorAsync(ClusterFixture cluster, Dictionary<ulong, ushort> before)
    {
        foreach (var shard in before.Keys.OrderDescending())
            await SpawnAsync(cluster, shard);

        Assert.Equal(before, OriginatorsOf(cluster, [.. before.Keys]));
        var ids = new List<ulong>();
        foreach (var (shard, originator) in before)
        {
            var mobs = MobsIn(cluster, shard);
            Assert.Equal(4, mobs.Count);
            Assert.All(mobs, mob => Assert.Equal(originator, (ushort)(mob.Id >> 47)));
            ids.AddRange(mobs.Select(static m => m.Id));
        }

        Assert.Equal(ids.Count, ids.Distinct().Count());
    }

    private static async Task SpawnAsync(ClusterFixture cluster, ulong shard)
    {
        await cluster.EnsureShardOwnedAsync(shard);
        for (var i = 0; i < 2; i++)
            await cluster.Coordinator.ExecuteOnShardAsync(new ShardKey(shard), nameof(ClusterReducers.SpawnMob), ClusterFixture.Caller, [(uint)shard, 10], TestContext.Current.CancellationToken);
    }

    private static Dictionary<ulong, ushort> OriginatorsOf(ClusterFixture cluster, params ulong[] shards) =>
        shards.ToDictionary(static s => s, s => cluster.Hub.Membership.GetAssignment(new ShardKey(s))!.Originator);

    private static List<Mob> MobsIn(ClusterFixture cluster, ulong shard) =>
        [.. cluster.ShardOf(shard).Engine.CommittedView.Scan<Mob>()];
}
