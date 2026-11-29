using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// Reading a shard from Azure Files while its owner writes it, as the hub's cluster backup does. Every
/// read must be a shard that would boot: a prefix of the history, with no gap, holding at least what
/// had been acknowledged when the read began.
/// </summary>
public sealed class FilesReadTests : IDisposable
{
    private const ulong Shard = 1;
    private FilesCluster? _cluster;

    private FilesCluster Cluster => _cluster ??= new FilesCluster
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

        Assert.Equal(0, reader.Files.DamagedReads);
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
            owner.Files.AwaitPreparation();
        }

        Add(7);
        owner.Engine.TakeSnapshot();
        Add(3);
        var before = written;
        var reader = Cluster.Node("b");
        var fired = false;
        reader.Files.ReadStep = reached =>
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
    public void An_owner_that_moves_on_to_the_next_segment_between_two_reads_leaves_no_gap()
    {
        var owner = Cluster.Node("a").Open(Shard, term: 1);
        var written = 0;
        void Add(int count)
        {
            for (var i = 0; i < count; i++)
                owner.Add(Name(written++));
            owner.Files.AwaitPreparation();
        }

        Add(3);
        Assert.Equal(2, owner.Files.Manifest.Segments.Count);
        var reader = Cluster.Node("b");
        var measured = 0;
        reader.Files.ReadStep = reached =>
        {
            if (reached == "measured" && measured++ == 0)
                Add(4);
        };

        using var copy = reader.Storage.Read(Shard, Path.Combine(Cluster.Root, "scratch"))!;

        var names = Names(copy.Directory);
        Assert.Equal(Enumerable.Range(0, names.Count).Select(Name), names);
        Assert.True(names.Count >= 3);
        Assert.Equal(0, reader.Files.DamagedReads); // A gap would have been read as damage, and read again.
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
        owner.Add(Name(1));
        owner.Write("replica.cursor", "2");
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

/// <summary>
/// Deleting a shard on Azure Files (a reap) while someone may still be writing it, or about to. Every
/// owner of the reaped term or an earlier one is refused for good, an owner of a later term keeps its
/// data, and a shard key visited again starts empty.
/// </summary>
public sealed class FilesDeleteTests : IDisposable
{
    private const ulong Shard = 1;
    private FilesCluster? _cluster;

    private FilesCluster Cluster => _cluster ??= new FilesCluster();

    public void Dispose() => _cluster?.Dispose();

    [Fact]
    public void An_owner_of_the_reaped_term_that_had_not_opened_yet_cannot_bring_the_shard_back()
    {
        var a = Cluster.Node("a");
        using (var owner = a.Open(Shard, term: 3))
            owner.Add("gone");

        Assert.True(a.Storage.Delete(Shard, 3));

        var b = Cluster.Node("b");
        var refused = Assert.Throws<StaleTermException>(() => b.Open(Shard, term: 3));
        Assert.Throws<StaleTermException>(() => b.Open(Shard, term: 1));
        Assert.True(refused.LogTerm > 3);
        Assert.Empty(b.Storage.ListShards());

        using var again = b.Open(Shard, term: refused.LogTerm + 1);
        Assert.Empty(again.Names());
        Assert.Equal(0UL, again.Engine.Log.HeadLsn);
        again.Add("new");
        Assert.Equal([Shard], b.Storage.ListShards());
    }

    [Fact]
    public void A_live_owner_of_a_deleted_shard_is_refused_and_leaves_nothing_a_reader_sees()
    {
        var a = Cluster.Node("a");
        var old = a.Open(Shard, term: 1, beforeEngine: static directory =>
        {
            Directory.CreateDirectory(Path.Combine(directory, "log"));
            OriginatorRecord.Write(Path.Combine(directory, "log"), 9);
        });
        old.Add("gone");

        Assert.True(Cluster.Node("b").Storage.Delete(Shard, 1));

        Assert.False(old.TryAdd("stale"));
        old.Write("replica.cursor", "4");
        old.Store.Flush();
        old.Dispose();
        Assert.Empty(a.Storage.ListShards());
        Assert.Empty(a.Storage.ReadPublishedFiles("log/" + OriginatorRecord.FileName));
        using var again = a.Open(Shard, term: 5);
        Assert.Empty(again.Names());
        Assert.Null(again.Read("replica.cursor"));
    }

    [Fact]
    public void No_write_is_accepted_once_the_shard_is_a_tombstone_even_before_its_files_are_gone()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        old.Add("before");
        bool? accepted = null;
        b.Files.DeleteStep = step =>
        {
            if (step == "deleted")
                accepted = old.TryAdd("during");
        };

        Assert.True(b.Storage.Delete(Shard, 1));

        Assert.False(accepted);
    }

    [Theory]
    [InlineData("read")]
    [InlineData("leased")]
    [InlineData("sealed")]
    [InlineData("materialized")]
    [InlineData("state-copied")]
    [InlineData("segment-created")]
    public void A_late_takeover_that_meets_a_delete_at_any_step_is_refused(string step)
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        using (var owner = a.Open(Shard, term: 2))
        {
            owner.Add("gone");
            owner.Write("replica.cursor", "1");
        }

        var fired = false;
        b.Files.TakeoverStep = reached =>
        {
            if (reached != step || fired)
                return;
            fired = true;
            Assert.True(a.Storage.Delete(Shard, 2));
        };

        Assert.Throws<StaleTermException>(() => b.Open(Shard, term: 2));

        Assert.True(fired, $"The takeover never reached '{step}'.");
        Assert.Empty(a.Storage.ListShards());
    }

    [Fact]
    public void An_owner_whose_takeover_committed_before_the_delete_is_fenced_by_it()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        a.Open(Shard, term: 2).Dispose();
        var late = b.Open(Shard, term: 2);

        Assert.True(a.Storage.Delete(Shard, 2));

        Assert.False(late.TryAdd("stale"));
        Assert.Empty(a.Storage.ListShards());
    }

    [Fact]
    public void A_shard_opened_under_a_later_term_is_not_deleted()
    {
        var a = Cluster.Node("a");
        a.Open(Shard, term: 1).Dispose();
        var next = Cluster.Node("b").Open(Shard, term: 2);
        next.Add("kept");

        Assert.False(a.Storage.Delete(Shard, 1));

        next.Add("kept-too");
        next.Dispose();
        using var last = a.Open(Shard, term: 3);
        Assert.Equal(["kept", "kept-too"], last.Names());
    }

    [Fact]
    public void A_shard_being_taken_under_a_later_term_is_not_deleted()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        using (var owner = a.Open(Shard, term: 1))
            owner.Add("kept");
        bool? deleted = null;
        b.Files.TakeoverStep = step =>
        {
            if (step == "sealed" && deleted is null)
                deleted = a.Storage.Delete(Shard, 1); // The claim says term 2 is taking it.
        };

        using var next = b.Open(Shard, term: 2);

        Assert.False(deleted);
        next.Add("kept-too");
        Assert.Equal(["kept", "kept-too"], next.Names());
    }

    [Fact]
    public void A_takeover_that_commits_while_a_delete_is_deciding_keeps_the_shard()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        using (var owner = a.Open(Shard, term: 1))
            owner.Add("kept");
        Owner? next = null;
        var tries = 0;
        a.Files.DeleteStep = step =>
        {
            if (step == "sealed" && next is null)
            {
                tries++;
                next = b.Open(Shard, term: 2);
            }
        };

        Assert.False(a.Storage.Delete(Shard, 1));

        Assert.Equal(1, tries);
        next!.Add("kept-too");
        Assert.Equal(["kept", "kept-too"], next.Names());
    }

    [Fact]
    public void A_shard_created_again_while_the_delete_is_cleaning_up_keeps_everything()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        using (var owner = a.Open(Shard, term: 1))
        {
            owner.Add("gone");
            Assert.NotNull(owner.Engine.TakeSnapshot());
        }

        a.Files.DeleteStep = step =>
        {
            if (step != "deleted")
                return;
            using var reborn = b.Open(Shard, term: 7);
            reborn.Add("new");
            reborn.Write("replica.cursor", "5");
            Assert.NotNull(reborn.Engine.TakeSnapshot());
            reborn.Add("newer");
        };

        Assert.True(a.Storage.Delete(Shard, 1));

        using var last = a.Open(Shard, term: 8);
        Assert.Equal(["new", "newer"], last.Names());
        Assert.Equal("5", last.Read("replica.cursor"));
    }

    [Fact]
    public void Deleting_twice_finishes_what_the_first_left_and_leaves_only_the_tombstone()
    {
        var a = Cluster.Node("a");
        using (var owner = a.Open(Shard, term: 1))
        {
            owner.Add("gone");
            Assert.NotNull(owner.Engine.TakeSnapshot());
            owner.Write("replica.cursor", "1");
            owner.Engine.NotifyFileAppended(Path.Combine(owner.Directory, "deadletter", "melange.deadletter.ndjson"), "letter\n"u8.ToArray());
        }

        a.Files.DeleteStep = static step =>
        {
            if (step == "deleted")
                throw new InvalidOperationException("The deleting node stopped here.");
        };
        Assert.Throws<InvalidOperationException>(() => a.Storage.Delete(Shard, 1));
        a.Files.DeleteStep = null;

        Assert.True(a.Storage.Delete(Shard, 1));

        Assert.Equal([$"shard-{Shard}/manifest"], Cluster.Files($"shard-{Shard}"));
    }
}
