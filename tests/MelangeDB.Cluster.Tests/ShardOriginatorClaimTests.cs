using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// The node's half of #335: a shard opens only under the originator its directory records, and
/// records one only when no other shard's directory already has it.
/// </summary>
public sealed class ShardOriginatorClaimTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("melange-claim-").FullName;

    public void Dispose()
    {
        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (IOException)
        {
        }
    }

    [Fact]
    public void The_first_open_records_the_assignment_and_later_opens_confirm_it()
    {
        ShardOriginators.Claim(_root, new ShardKey(4), 3);
        Assert.Equal((ushort)3, OriginatorRecord.Read(ShardOriginators.LogDirectory(_root, new ShardKey(4))));

        ShardOriginators.Claim(_root, new ShardKey(4), 3);
        Assert.Equal([new RecordedOriginator(new ShardKey(4), 3)], ShardOriginators.Inventory(_root));
    }

    [Fact]
    public void A_record_that_disagrees_with_the_assignment_refuses_the_open_and_reports_itself()
    {
        ShardOriginators.Claim(_root, new ShardKey(4), 3);

        var conflict = Assert.Throws<OriginatorConflictException>(() => ShardOriginators.Claim(_root, new ShardKey(4), 1));

        Assert.Equal(new RecordedOriginator(new ShardKey(4), 3), conflict.Report);
        Assert.Contains("records AutoInc originator 3, but the hub assigned it 1", conflict.Message);
        Assert.Equal((ushort)3, OriginatorRecord.Read(ShardOriginators.LogDirectory(_root, new ShardKey(4))));
    }

    [Fact]
    public void A_new_shard_handed_an_originator_another_directory_records_is_refused_and_records_nothing()
    {
        ShardOriginators.Claim(_root, new ShardKey(4), 3);

        var conflict = Assert.Throws<OriginatorConflictException>(() => ShardOriginators.Claim(_root, new ShardKey(5), 3));

        Assert.Equal(new RecordedOriginator(new ShardKey(4), 3), conflict.Report);
        Assert.Null(OriginatorRecord.Read(ShardOriginators.LogDirectory(_root, new ShardKey(5))));
    }

    [Fact]
    public void The_inventory_skips_what_is_not_a_readable_shard_record()
    {
        ShardOriginators.Claim(_root, new ShardKey(4), 3);
        Directory.CreateDirectory(Path.Combine(_root, "shard-x", "log"));
        Directory.CreateDirectory(Path.Combine(_root, "shard-6", "log"));
        File.WriteAllText(Path.Combine(_root, "shard-6", "log", OriginatorRecord.FileName), "not json");
        Directory.CreateDirectory(Path.Combine(_root, "shard-7", "log"));

        Assert.Equal([new RecordedOriginator(new ShardKey(4), 3)], ShardOriginators.Inventory(_root));
        Assert.Empty(ShardOriginators.Inventory(Path.Combine(_root, "missing")));
        Assert.Throws<InvalidDataException>(() => ShardOriginators.Claim(_root, new ShardKey(6), 9));
    }
}
