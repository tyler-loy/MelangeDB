using Xunit;

namespace MelangeDB.CodeGen.Tests;

/// <summary>
/// <c>Conflate</c> at compile time (road-to-0.6 phase 37): it reaches the table's registration and
/// the schema manifest, both client emitters carry it from the manifest, and MELANGE0033 warns
/// where no client could subscribe to the table.
/// </summary>
public class ConflateTests
{
    private const string Source = """
        using MelangeDB;

        [Table(Public = true, Conflate = true)]
        public partial struct Ship
        {
            [PrimaryKey] public long Id;
            [Index] public int Sector;
            public float X;
        }

        [Table(Public = true)]
        public partial struct Port
        {
            [PrimaryKey] public long Id;
        }
        """;

    [Fact]
    public void Conflate_reaches_the_registration()
    {
        var result = GeneratorTestHost.RunGenerator(Source);
        Assert.Empty(result.MelangeDiagnostics);
        Assert.Empty(result.Errors);
        var (_, ship) = Assert.Single(result.GeneratedSources, s => s.HintName.EndsWith("Ship.Table.g.cs", StringComparison.Ordinal));
        Assert.Contains("conflate: true", ship, StringComparison.Ordinal);

        // A table that does not conflate generates exactly what it always did.
        var (_, port) = Assert.Single(result.GeneratedSources, s => s.HintName.EndsWith("Port.Table.g.cs", StringComparison.Ordinal));
        Assert.DoesNotContain("conflate", port, StringComparison.Ordinal);
    }

    [Fact]
    public void The_manifest_says_which_tables_conflate_and_omits_the_field_otherwise()
    {
        var manifest = GeneratorTestHost.ExportManifest(Source);
        Assert.Single(AllIndexesOf(manifest, "\"conflate\": true"));

        // Right after the table's type, before its columns.
        var ship = manifest.IndexOf("\"name\": \"Ship\"", StringComparison.Ordinal);
        var columns = manifest.IndexOf("\"columns\"", ship, StringComparison.Ordinal);
        var flag = manifest.IndexOf("\"conflate\": true", StringComparison.Ordinal);
        Assert.InRange(flag, ship, columns);

        // A manifest that conflates nothing has no such field at all, so its hash is unchanged.
        Assert.DoesNotContain("conflate", GeneratorTestHost.ExportManifest(Source.Replace(", Conflate = true", "", StringComparison.Ordinal)), StringComparison.Ordinal);
    }

    [Fact]
    public void Both_client_emitters_carry_it_from_the_manifest()
    {
        var model = ManifestParser.Parse(GeneratorTestHost.ExportManifest(Source));
        var ship = Assert.Single(model.Tables.Items, static t => t.TableName == "Ship");
        var port = Assert.Single(model.Tables.Items, static t => t.TableName == "Port");
        Assert.True(ship.Conflate);
        Assert.False(port.Conflate);

        Assert.Contains("public bool Conflated => true;", ClientEmitter.EmitTable(ship), StringComparison.Ordinal);
        Assert.Contains("public bool Conflated => false;", ClientEmitter.EmitTable(port), StringComparison.Ordinal);

        var typescript = TypeScriptEmitter.Emit(model);
        Assert.Single(AllIndexesOf(typescript, "conflated: true,"));
        Assert.True(typescript.IndexOf("conflated: true,", StringComparison.Ordinal) > typescript.IndexOf("ShipCodec", StringComparison.Ordinal));
    }

    [Fact]
    public void The_generated_client_bindings_compile_with_it()
    {
        var result = GeneratorTestHost.RunClientGenerator(GeneratorTestHost.ExportManifest(Source));
        Assert.Empty(result.Errors);
    }

    [Theory]
    [InlineData("Conflate = true", "public long Value;", "not Public")]
    [InlineData("Conflate = true, Scheduled = nameof(Timers.Fire)", "public ScheduleAt At;", "a Scheduled table, which is always private")]
    public void Melange0033_warns_on_a_table_no_client_can_subscribe_to(string attribute, string column, string why)
    {
        var result = GeneratorTestHost.RunGenerator($$"""
            using MelangeDB;

            [Table({{attribute}})]
            public partial struct Tick
            {
                [PrimaryKey] public long Id;
                {{column}}
            }

            public sealed class Timers
            {
                [Reducer]
                public void Fire(ReducerContext ctx, Tick tick) { }
            }
            """);
        Assert.Empty(result.Errors);
        var diagnostic = Assert.Single(result.MelangeDiagnostics, static d => d.Id == "MELANGE0033");
        Assert.Equal(Microsoft.CodeAnalysis.DiagnosticSeverity.Warning, diagnostic.Severity);
        Assert.Contains(why, diagnostic.GetMessage(), StringComparison.Ordinal);

        // A warning, and the flag is dropped: the table still generates, without conflation.
        var (_, table) = Assert.Single(result.GeneratedSources, s => s.HintName.EndsWith("Tick.Table.g.cs", StringComparison.Ordinal));
        Assert.DoesNotContain("conflate: true", table, StringComparison.Ordinal);
    }

    private static List<int> AllIndexesOf(string text, string value)
    {
        var found = new List<int>();
        for (var at = text.IndexOf(value, StringComparison.Ordinal); at >= 0; at = text.IndexOf(value, at + 1, StringComparison.Ordinal))
            found.Add(at);
        return found;
    }
}
