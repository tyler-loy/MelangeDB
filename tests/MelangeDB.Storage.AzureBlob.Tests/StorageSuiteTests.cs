using System.Buffers.Binary;
using System.Text;
using Azure.Storage.Blobs.Specialized;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// What every shard storage driver does (road-to-0.6 phase 39), run against both: an owner's
/// commits, files and snapshots are what the next owner, on another node, opens.
/// </summary>
public abstract class StorageSuite
{
    /// <summary>A node. Every node of one test reaches the same storage.</summary>
    internal abstract Node NewNode(string name);

    /// <summary>Leaves a partly written record at the end of the shard's live log, as a writer that died mid-write does.</summary>
    internal abstract void Tear(Owner last, ulong shard);

    /// <summary>How many pieces the shard's stored log is in.</summary>
    internal abstract int Segments(Owner owner);

    [Fact]
    public void Commits_survive_a_reopen_on_another_node()
    {
        using var a = NewNode("a");
        using var b = NewNode("b");
        Guid epoch;
        using (var first = a.Open(7, term: 1))
        {
            for (var i = 0; i < 5; i++)
                first.Add($"a{i}");
            epoch = first.Engine.Log.EpochId;
        }

        using (var second = b.Open(7, term: 2))
        {
            Assert.Equal(["a0", "a1", "a2", "a3", "a4"], second.Names());
            Assert.Equal(epoch, second.Engine.Log.EpochId);
            second.Add("b0");
            Assert.Equal(6UL, second.Engine.Log.HeadLsn);
        }

        using var third = a.Open(7, term: 3);
        Assert.Equal(["a0", "a1", "a2", "a3", "a4", "b0"], third.Names());

        // AutoInc ids carry on rather than repeat.
        third.Add("c0");
        var ids = third.Engine.HotStore.Scan(third.Engine.Schema.Get(typeof(Item)).Id)
            .Select(pair => ((Item)RowSerializer.Deserialize(third.Engine.Schema.Get(typeof(Item)), pair.Value.ToArray())).Id)
            .ToList();
        Assert.Equal(7, ids.Distinct().Count());
    }

    [Fact]
    public void A_lower_term_is_refused()
    {
        using var a = NewNode("a");
        using var b = NewNode("b");
        using (var owner = a.Open(1, term: 5))
            owner.Add("kept");

        Assert.Throws<StaleTermException>(() => b.Open(1, term: 4));
    }

    [Fact]
    public void A_torn_tail_is_cut_and_the_log_carries_on()
    {
        using var a = NewNode("a");
        using var b = NewNode("b");
        var first = a.Open(2, term: 1);
        for (var i = 0; i < 3; i++)
            first.Add($"a{i}");
        first.Dispose();
        Tear(first, 2);

        using (var second = b.Open(2, term: 2))
        {
            Assert.Equal(["a0", "a1", "a2"], second.Names());
            second.Add("b0");
        }

        using var third = a.Open(2, term: 3);
        Assert.Equal(["a0", "a1", "a2", "b0"], third.Names());
        Assert.Equal(4UL, third.Engine.Log.HeadLsn);
    }

    [Fact]
    public void The_log_rolls_into_more_segments_and_reads_back_as_one()
    {
        using var a = NewNode("a");
        using var b = NewNode("b");
        var expected = new List<string>();
        var segments = 0;
        for (var term = 1; term <= 3; term++)
        {
            using var owner = (term % 2 == 1 ? a : b).Open(3, term);
            Assert.Equal(expected, owner.Names());
            for (var i = 0; i < 8; i++)
            {
                expected.Add($"t{term}-{i}");
                owner.Add($"t{term}-{i}");
            }

            segments = Segments(owner);
        }

        Assert.True(segments > 1, $"The log stayed in {segments} segment(s).");
        using var last = a.Open(3, term: 4);
        Assert.Equal(expected.Order(StringComparer.Ordinal), last.Names());
    }

    [Fact]
    public void Truncation_behind_a_snapshot_keeps_every_row()
    {
        using var a = NewNode("a");
        using var b = NewNode("b");
        var expected = new List<string>();
        using (var owner = a.Open(4, term: 1))
        {
            for (var round = 0; round < 3; round++)
            {
                for (var i = 0; i < 7; i++)
                {
                    expected.Add($"r{round}-{i}");
                    owner.Add($"r{round}-{i}");
                }

                Assert.NotNull(owner.Engine.TakeSnapshot());
            }

            owner.Add("tail");
            expected.Add("tail");
            Assert.True(owner.Engine.Log.BaseLsn > 0, "Nothing was truncated.");
        }

        using (var second = b.Open(4, term: 2))
        {
            Assert.Equal(expected.Order(StringComparer.Ordinal), second.Names());
            Assert.True(second.Engine.Log.BaseLsn > 0);
            Assert.NotNull(second.Engine.TakeSnapshot());
        }

        using var third = a.Open(4, term: 3);
        Assert.Equal(expected.Order(StringComparer.Ordinal), third.Names());
    }

    [Fact]
    public void A_snapshot_of_a_shard_whose_log_was_wholly_truncated_reopens()
    {
        using var a = NewNode("a");
        using var b = NewNode("b");
        Guid epoch;
        using (var owner = a.Open(5, term: 1))
        {
            owner.Add("one");
            owner.Add("two");
            owner.Engine.TakeSnapshot();
            epoch = owner.Engine.Log.EpochId;
        }

        using var second = b.Open(5, term: 2);
        Assert.Equal(["one", "two"], second.Names());
        Assert.Equal(epoch, second.Engine.Log.EpochId);
        Assert.Equal(2UL, second.Engine.Log.HeadLsn);
        second.Add("three");
        Assert.Equal(3UL, second.Engine.Log.HeadLsn);
    }

    [Fact]
    public void Every_small_file_is_there_for_the_next_owner()
    {
        using var a = NewNode("a");
        using var b = NewNode("b");
        Guid epoch;
        using (var owner = a.Open(6, term: 1, beforeEngine: directory =>
        {
            var log = Path.Combine(directory, "log");
            Directory.CreateDirectory(log);
            OriginatorRecord.Write(log, 42);
            new EpochLineage([new EpochAncestor(Guid.Parse("11111111-2222-3333-4444-555555555555"), 0)]).Save(log);
        }))
        {
            owner.Add("row");
            epoch = owner.Engine.Log.EpochId;
            owner.Write("events.cursor", $"{epoch}|1");
            owner.Write("replica.cursor", "17");
            owner.Write("border-from-3.cursor", $"{epoch}|1|2");
            owner.Write("borrowed.sidecar", "{\"borrowed\":true}");
            owner.Write("log/melange.events.json", "{\"handler\":{\"Lsn\":1}}");
            owner.Write("replica.cursor", "18"); // The latest version wins.
            AppendDeadLetter(owner, "first");
        }

        using (var second = b.Open(6, term: 2))
        {
            Assert.Equal(epoch, second.Engine.Log.EpochId);
            Assert.Equal((ushort)42, OriginatorRecord.Read(Path.Combine(second.Directory, "log")));
            Assert.Single(second.Engine.Lineage.Ancestors);
            Assert.True(File.Exists(Path.Combine(second.Directory, "log", "melange.shape")));
            Assert.Equal($"{epoch}|1", second.Read("events.cursor"));
            Assert.Equal("18", second.Read("replica.cursor"));
            Assert.Equal($"{epoch}|1|2", second.Read("border-from-3.cursor"));
            Assert.Equal("{\"borrowed\":true}", second.Read("borrowed.sidecar"));
            Assert.Equal("{\"handler\":{\"Lsn\":1}}", second.Read("log/melange.events.json"));
            AppendDeadLetter(second, "second");
        }

        // A file the new owner does not rewrite stays; the dead letters accumulate.
        using var third = a.Open(6, term: 3);
        Assert.Equal("18", third.Read("replica.cursor"));
        Assert.Equal($"first{Environment.NewLine}second{Environment.NewLine}", third.Read("deadletter/melange.deadletter.ndjson"));
    }

    [Fact]
    public void Shards_are_listed_and_deleted()
    {
        using var a = NewNode("a");
        foreach (var shard in new ulong[] { 3, 1, 2 })
        {
            using var owner = a.Open(shard, term: 1);
            owner.Add($"row-{shard}");
        }

        Assert.Equal([1UL, 2UL, 3UL], a.Storage.ListShards());

        Assert.True(a.Storage.Delete(2, 1));
        Assert.True(a.Storage.Delete(9, 1)); // Not there: not an error.

        Assert.Equal([1UL, 3UL], a.Storage.ListShards());
        using var again = a.Open(2, term: 3); // A visit again is a new shard, under a later term.
        Assert.Empty(again.Names());
        Assert.Equal(0UL, again.Engine.Log.HeadLsn);
    }

    [Fact]
    public void Every_shards_published_files_are_read_by_a_node_that_opened_none_of_them()
    {
        using var a = NewNode("a");
        using var b = NewNode("b");
        using var first = a.Open(11, term: 1, beforeEngine: directory => WriteOriginator(directory, 4));
        using var second = a.Open(12, term: 1, beforeEngine: directory => WriteOriginator(directory, 5));
        using var third = a.Open(13, term: 1); // Records none.

        var files = b.Storage.ReadPublishedFiles("log/" + OriginatorRecord.FileName);

        Assert.Equal([11UL, 12UL], files.Select(static f => f.Shard));
        Assert.Equal(["{\"Originator\":4}", "{\"Originator\":5}"], files.Select(static f => Encoding.UTF8.GetString(f.Content)));

        // Nothing was fenced or opened by reading.
        first.Add("still-mine");
        second.Add("still-mine");
    }

    private static void WriteOriginator(string directory, ushort originator)
    {
        var log = Path.Combine(directory, "log");
        Directory.CreateDirectory(log);
        OriginatorRecord.Write(log, originator);
    }

    private static void AppendDeadLetter(Owner owner, string line)
    {
        var path = Path.Combine(owner.Directory, "deadletter", "melange.deadletter.ndjson");
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        var text = line + Environment.NewLine;
        File.AppendAllText(path, text);
        owner.Engine.NotifyFileAppended(path, Encoding.UTF8.GetBytes(text));
    }

    /// <summary>A frame claiming more bytes than follow it.</summary>
    internal static byte[] PartialRecord()
    {
        var bytes = new byte[8 + 5];
        BinaryPrimitives.WriteUInt32LittleEndian(bytes, 100);
        BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(4), 0xDEADBEEF);
        return bytes;
    }
}

/// <summary>The suite over the filesystem driver: one directory every node shares.</summary>
public sealed class FileSystemStorageSuiteTests : StorageSuite, IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("melange-fsstore-").FullName;

    internal override Node NewNode(string name)
    {
        var shared = Path.Combine(_root, "shards");
        return new Node(new FileSystemShardStorage(shared), Path.Combine(_root, name), shared);
    }

    internal override void Tear(Owner last, ulong shard)
    {
        var log = Path.Combine(last.Directory, "log");
        var live = LogSegments.Load(log).ActiveSegment.File;
        using var stream = new FileStream(Path.Combine(log, live), FileMode.Append, FileAccess.Write);
        stream.Write(PartialRecord());
    }

    // The filesystem driver's segments are the ownership terms' (road-to-0.4 phase 30).
    internal override int Segments(Owner owner) => LogSegments.Load(Path.Combine(owner.Directory, "log")).SealedSegments.Count + 1;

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
}

/// <summary>The suite over Azure Blob storage on Azurite: each node a working directory of its own.</summary>
[Collection(AzuriteCollection.Name)]
public sealed class AzureBlobStorageSuiteTests : StorageSuite, IDisposable
{
    private readonly AzuriteFixture _azurite;
    private AzureCluster? _cluster;

    public AzureBlobStorageSuiteTests(AzuriteFixture azurite) => _azurite = azurite;

    private AzureCluster Cluster => _cluster ??= new AzureCluster(_azurite)
    {
        // Rolls well inside each test.
        Tune = tuning => tuning.MaxAppendsPerSegment = 3,
    };

    internal override Node NewNode(string name) => Cluster.Node(name);

    internal override void Tear(Owner last, ulong shard)
    {
        // The last segment the manifest names: the one the dead owner was appending to, or the next.
        var live = last.Azure.Manifest.Segments[^1];
        Cluster.Container.GetAppendBlobClient(live.Name).AppendBlock(new MemoryStream(PartialRecord()), cancellationToken: TestContext.Current.CancellationToken);
    }

    internal override int Segments(Owner owner) => owner.Azure.Manifest.Segments.Count;

    [Fact]
    public async Task Every_node_of_one_place_reads_one_identity_and_another_place_another()
    {
        var nodes = Enumerable.Range(0, 6).Select(i => NewNode($"n{i}")).ToList();
        using var other = new AzureCluster(_azurite); // Another container.
        Cluster.Prefix = "elsewhere";
        using var prefixed = NewNode("prefixed"); // The same container, under a prefix.
        Cluster.Prefix = "";
        try
        {
            using var start = new ManualResetEventSlim();
            var reads = nodes
                .Select(node => Task.Factory.StartNew(
                    () =>
                    {
                        start.Wait();
                        return node.Storage.ReadIdentity()!;
                    },
                    TestContext.Current.CancellationToken,
                    TaskCreationOptions.LongRunning,
                    TaskScheduler.Default))
                .ToList();
            start.Set(); // Racing to create it.
            var identities = await Task.WhenAll(reads);

            var identity = Assert.Single(identities.Distinct());
            Assert.Equal(identity, nodes[0].Storage.ReadIdentity());
            Assert.NotEqual(identity, other.Node("a").Storage.ReadIdentity());
            Assert.NotEqual(identity, prefixed.Storage.ReadIdentity());

            // It is not a shard: nothing that lists shards sees it.
            Assert.Empty(nodes[0].Storage.ListShards());
        }
        finally
        {
            nodes.ForEach(static n => n.Dispose());
        }
    }

    [Fact]
    public void An_originator_is_reserved_by_one_shard_and_stays_reserved()
    {
        using var a = NewNode("a");
        using var b = NewNode("b");

        Assert.Null(a.Storage.ReserveOriginator(1, 5));
        Assert.Null(b.Storage.ReserveOriginator(1, 5)); // The same shard asking again, from another node.
        Assert.Equal(1UL, b.Storage.ReserveOriginator(2, 5));
        Assert.Null(b.Storage.ReserveOriginator(2, 6));

        // A reaped shard's originator is not given out again: ids minted under it outlive it.
        a.Open(1, term: 1).Dispose();
        Assert.True(a.Storage.Delete(1, 1));
        Assert.Equal(1UL, b.Storage.ReserveOriginator(3, 5));
    }

    [Fact]
    public async Task Of_many_shards_reserving_one_originator_at_once_exactly_one_gets_it()
    {
        var nodes = Enumerable.Range(0, 4).Select(i => NewNode($"n{i}")).ToList();
        try
        {
            for (ushort originator = 1; originator <= 5; originator++)
            {
                using var start = new ManualResetEventSlim();
                var claims = Enumerable.Range(0, 8)
                    .Select(i => Task.Factory.StartNew(
                        () =>
                        {
                            start.Wait();
                            return (Shard: (ulong)(100 + i), Holder: nodes[i % nodes.Count].Storage.ReserveOriginator((ulong)(100 + i), originator));
                        },
                        TestContext.Current.CancellationToken,
                        TaskCreationOptions.LongRunning,
                        TaskScheduler.Default))
                    .ToList();
                start.Set();
                var results = await Task.WhenAll(claims);

                var winner = Assert.Single(results, static r => r.Holder is null).Shard;
                Assert.All(results.Where(r => r.Shard != winner), r => Assert.Equal(winner, r.Holder));
            }
        }
        finally
        {
            nodes.ForEach(static n => n.Dispose());
        }
    }

    public void Dispose() => _cluster?.Dispose();
}
