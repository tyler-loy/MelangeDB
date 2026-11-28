using Xunit;

namespace MelangeDB.Core.Tests;

/// <summary>
/// The originator record (#335): the AutoInc prefix a shard directory's ids carry, written beside
/// its log and carried by every backup, so a restored cluster's shards still say which prefix is
/// theirs when the hub that minted it no longer remembers.
/// </summary>
public class OriginatorRecordTests : IDisposable
{
    private readonly List<string> _roots = [];

    public void Dispose()
    {
        foreach (var root in _roots)
        {
            try
            {
                Directory.Delete(root, recursive: true);
            }
            catch (IOException)
            {
            }
        }
    }

    private string TempDir()
    {
        var dir = Directory.CreateTempSubdirectory("melange-originator-record-").FullName;
        _roots.Add(dir);
        return dir;
    }

    private MelangeEngine Boot(string logDirectory, ushort originator = 0) =>
        new(
            new MelangeDbOptions
            {
                CommitLog = { Path = logDirectory },
                HotStore = { Path = Path.Combine(TempDir(), "hot") },
            },
            EngineHarness.GeneratedRegistry(typeof(Player)),
            originator: originator);

    private static void Seed(MelangeEngine engine, string name) =>
        engine.Invoke("Seed", EngineHarness.Caller, ctx =>
            ctx.Db.Insert(new Player { Id = Identity.Hash(name), RoomId = 1, X = 0, Y = 0, Name = name }));

    [Fact]
    public void Offline_and_online_backups_carry_the_record_through_a_restore()
    {
        var origin = Path.Combine(TempDir(), "log");
        Directory.CreateDirectory(origin);
        OriginatorRecord.Write(origin, 5);
        var online = Path.Combine(TempDir(), "online.mbak");
        using (var engine = Boot(origin, originator: 5))
        {
            Seed(engine, "a");
            using var stream = File.Create(online);
            MelangeBackup.CreateOnline(engine, stream);
        }

        var offline = Path.Combine(TempDir(), "offline.mbak");
        MelangeBackup.Create(origin, offline);

        foreach (var archive in new[] { offline, online })
        {
            var restored = Path.Combine(TempDir(), "restored");
            MelangeBackup.Restore(archive, restored);
            Assert.Equal((ushort)5, OriginatorRecord.Read(restored));
            Assert.Contains(OriginatorRecord.FileName, Assert.Single(MelangeBackup.CheckRestore(restored).Engines).Sidecars);
        }
    }

    [Fact]
    public void A_directory_that_recorded_nothing_restores_with_nothing_recorded()
    {
        var origin = Path.Combine(TempDir(), "log");
        using (var engine = Boot(origin))
            Seed(engine, "a");
        var archive = Path.Combine(TempDir(), "world.mbak");
        MelangeBackup.Create(origin, archive);

        var restored = Path.Combine(TempDir(), "restored");
        MelangeBackup.Restore(archive, restored);

        Assert.Null(OriginatorRecord.Read(restored));
        Assert.False(File.Exists(Path.Combine(restored, OriginatorRecord.FileName)));
    }

    [Theory]
    [InlineData("not json")]
    [InlineData("{\"Originator\":0}")]
    [InlineData("{\"Originator\":70000}")]
    [InlineData("null")]
    public void A_damaged_record_is_a_loud_failure(string content)
    {
        var directory = TempDir();
        File.WriteAllText(Path.Combine(directory, OriginatorRecord.FileName), content);
        var refused = Assert.Throws<InvalidDataException>(() => OriginatorRecord.Read(directory));
        Assert.Contains("restore it from backup", refused.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Originator_zero_is_never_recorded()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => OriginatorRecord.Write(TempDir(), 0));
    }
}
