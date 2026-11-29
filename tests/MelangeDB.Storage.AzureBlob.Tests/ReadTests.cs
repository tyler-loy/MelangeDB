using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// Reading a shard while its owner writes it, as the hub's cluster backup does. Every read must be
/// a shard that would boot: a prefix of the history, with no gap, holding at least what had been
/// acknowledged when the read began.
/// </summary>
[Collection(AzuriteCollection.Name)]
public sealed class ReadTests(AzuriteFixture azurite) : IDisposable
{
    private const ulong Shard = 1;
    private AzureCluster? _cluster;

    private AzureCluster Cluster => _cluster ??= new AzureCluster(azurite)
    {
        Tune = tuning => tuning.MaxAppendsPerSegment = 4,
    };

    public void Dispose() => _cluster?.Dispose();

    [Fact]
    public async Task Reads_taken_while_the_owner_writes_rolls_and_truncates_are_each_a_whole_prefix()
    {
        var ct = TestContext.Current.CancellationToken;
        var owner = Cluster.Node("a").Open(Shard, term: 1);
        var reader = Cluster.Node("b");
        var acknowledged = 0;
        using var stop = new CancellationTokenSource();
        var writer = Task.Factory.StartNew(
            () =>
            {
                for (var i = 0; !stop.IsCancellationRequested; i++)
                {
                    owner.Add(Name(i));
                    Volatile.Write(ref acknowledged, i + 1);
                    if (i % 17 == 16)
                        owner.Engine.TakeSnapshot();
                }
            },
            ct,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);

        try
        {
            var previous = 0;
            for (var round = 0; round < 25; round++)
            {
                SpinWait.SpinUntil(() => Volatile.Read(ref acknowledged) > previous + 3 || writer.IsCompleted);
                var before = Volatile.Read(ref acknowledged);
                using var copy = reader.Storage.Read(Shard, Path.Combine(Cluster.Root, "scratch"))!;
                var names = Names(copy.Directory);
                Assert.True(names.Count >= before, $"Read {round} holds {names.Count} rows; {before} were acknowledged before it began.");
                Assert.Equal(Enumerable.Range(0, names.Count).Select(Name), names);
                previous = before;
            }
        }
        finally
        {
            await stop.CancelAsync();
            await writer;
        }

        // The owner was never fenced, and nothing is left in the scratch directory.
        owner.Add(Name(acknowledged));
        Assert.Empty(Directory.EnumerateFileSystemEntries(Path.Combine(Cluster.Root, "scratch")));
    }

    [Theory]
    [InlineData("read")]
    [InlineData("snapshot")]
    [InlineData("measured")]
    [InlineData("downloaded")]
    public void A_snapshot_truncation_and_rolls_at_any_step_of_a_read_leave_it_whole(string step)
    {
        var owner = Cluster.Node("a").Open(Shard, term: 1);
        var written = 0;
        void Add(int count)
        {
            for (var i = 0; i < count; i++)
                owner.Add(Name(written++));
            owner.Azure.AwaitPreparation();
        }

        Add(7);
        owner.Engine.TakeSnapshot();
        Add(3); // Into a segment with the next one already prepared.
        var before = written;
        var reader = Cluster.Node("b");
        var fired = false;
        reader.Azure.ReadStep = reached =>
        {
            if (reached != step || fired)
                return;
            fired = true;
            Add(6);
            owner.Engine.TakeSnapshot();
            Add(6);
        };

        using var copy = reader.Storage.Read(Shard, Path.Combine(Cluster.Root, "scratch"))!;

        Assert.True(fired, $"The read never reached '{step}'.");
        var names = Names(copy.Directory);
        Assert.True(names.Count >= before);
        Assert.Equal(Enumerable.Range(0, names.Count).Select(Name), names);
    }

    [Fact]
    public void An_owner_that_moves_on_to_the_next_segment_between_two_measurements_leaves_no_gap()
    {
        var owner = Cluster.Node("a").Open(Shard, term: 1);
        var written = 0;
        void Add(int count)
        {
            for (var i = 0; i < count; i++)
                owner.Add(Name(written++));
            owner.Azure.AwaitPreparation();
        }

        // Three appends of a segment's four: the next is prepared and named, and still empty.
        Add(3);
        var segments = owner.Azure.Manifest.Segments.Count;
        Assert.Equal(2, segments);
        var reader = Cluster.Node("b");
        var measured = 0;
        reader.Azure.ReadStep = reached =>
        {
            if (reached == "measured" && measured++ == 0)
                Add(4); // Fills the first segment and appends to the second.
        };

        using var copy = reader.Storage.Read(Shard, Path.Combine(Cluster.Root, "scratch"))!;

        var names = Names(copy.Directory);
        Assert.Equal(Enumerable.Range(0, names.Count).Select(Name), names);
        Assert.True(names.Count >= 3);
    }

    [Fact]
    public void What_the_owner_has_not_stored_is_not_read()
    {
        var a = Cluster.Node("a");
        a.FsyncPolicy = FsyncPolicy.Interval;
        a.FsyncIntervalMs = 600_000;
        var owner = a.Open(Shard, term: 1);
        owner.Add(Name(0));
        owner.Engine.ShipThrough(owner.Engine.Log.HeadLsn);
        owner.Add(Name(1)); // Acknowledged, and only on the owner's disk.
        owner.Write("replica.cursor", "2"); // Saved for a log the storage does not have yet.
        owner.Store.Flush();

        using var copy = Cluster.Node("b").Storage.Read(Shard, Path.Combine(Cluster.Root, "scratch"))!;

        Assert.Equal([Name(0)], Names(copy.Directory));
        Assert.False(File.Exists(Path.Combine(copy.Directory, "replica.cursor")));
    }

    [Fact]
    public void A_shard_the_storage_does_not_hold_is_not_read()
    {
        var a = Cluster.Node("a");
        var scratch = Path.Combine(Cluster.Root, "scratch");
        Assert.Null(a.Storage.Read(Shard, scratch));
        a.Open(Shard, term: 1).Dispose();
        a.Storage.Delete(Shard, 1);
        Assert.Null(a.Storage.Read(Shard, scratch));
    }

    private static string Name(int index) => $"row-{index:D6}";

    /// <summary>The rows of a copy, read by the ordinary recovery an engine runs over a directory.</summary>
    private List<string> Names(string shardDirectory)
    {
        var root = Path.Combine(Cluster.Root, "check", Guid.NewGuid().ToString("N"));
        var log = Path.Combine(root, "log");
        Directory.CreateDirectory(log);
        foreach (var file in Directory.EnumerateFiles(Path.Combine(shardDirectory, "log")))
            File.Copy(file, Path.Combine(log, Path.GetFileName(file)));
        var options = new MelangeDbOptions
        {
            HotStore = { Path = Path.Combine(root, "hot") },
            CommitLog = { Path = log },
            Telemetry = { Enabled = false },
        };
        using var engine = new MelangeEngine(options, new SchemaRegistry(new MelangeDB.Generated.MelangeModel().Tables()));
        var schema = engine.Schema.Get(typeof(Item));
        return [.. engine.HotStore.Scan(schema.Id)
            .Select(pair => ((Item)RowSerializer.Deserialize(schema, pair.Value.Span.ToArray())).Name)
            .Order(StringComparer.Ordinal)];
    }
}
