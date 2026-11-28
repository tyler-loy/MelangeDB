using Xunit;

namespace MelangeDB.CodeGen.Tests;

/// <summary>
/// The 0.3 rename of <c>StorageTier.Relational</c> to <c>HotWithRelationalBackplane</c>. The old name
/// was an error-level obsolete alias from 0.3 to 0.5 and is gone in 0.6; the shared value must still
/// generate the backplane tier, so an assembly compiled against 0.2 keeps meaning the same thing.
/// </summary>
public class StorageTierRenameTests
{
    [Fact]
    public void The_old_name_no_longer_exists()
    {
        var result = GeneratorTestHost.RunGenerator("""
            using MelangeDB;

            [Table(Tier = StorageTier.Relational)]
            public partial struct Registration
            {
                [PrimaryKey][AutoInc] public long Id;
            }
            """);

        Assert.Single(result.Errors, d => d.Id == "CS0117");
    }

    [Fact]
    public void Value_one_is_still_the_backplane_tier()
    {
        Assert.Equal(StorageTier.HotWithRelationalBackplane, (StorageTier)1);
    }

    [Fact]
    public void The_backplane_tier_generates_under_its_new_name()
    {
        var result = GeneratorTestHost.RunGenerator("""
            using MelangeDB;

            [Table(Tier = StorageTier.HotWithRelationalBackplane)]
            public partial struct Registration
            {
                [PrimaryKey][AutoInc] public long Id;
            }
            """);

        Assert.Empty(result.Errors);
        var (_, table) = Assert.Single(result.GeneratedSources, s => s.HintName.EndsWith("Registration.Table.g.cs", StringComparison.Ordinal));
        Assert.Contains("tier: global::MelangeDB.StorageTier.HotWithRelationalBackplane,", table, StringComparison.Ordinal);
    }
}
