using System.Diagnostics;
using System.Diagnostics.Metrics;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// Faults between the Azure Files driver and the share: lost replies, a busy service, dropped
/// connections, hangs, and outages past the deadline. No acknowledged commit is lost, none is applied
/// twice, and no fault fences an owner that still holds its shard. A duplicate would break the log's
/// LSN sequence, which reading it back checks.
/// </summary>
public sealed class FilesFaultInjectionTests : IDisposable
{
    private FilesCluster? _cluster;

    private FilesCluster Cluster => _cluster ??= new FilesCluster { Tune = tuning => tuning.MaxAppendsPerSegment = 3 };

    public void Dispose() => _cluster?.Dispose();

    [Theory]
    [InlineData(FileCall.Write, Fault.LostReply)]
    [InlineData(FileCall.Write, Fault.Busy)]
    [InlineData(FileCall.Write, Fault.Dropped)]
    [InlineData(FileCall.Create, Fault.LostReply)]
    [InlineData(FileCall.Create, Fault.Busy)]
    [InlineData(FileCall.Rename, Fault.LostReply)]
    [InlineData(FileCall.Rename, Fault.Dropped)]
    [InlineData(FileCall.Lease, Fault.LostReply)]
    [InlineData(FileCall.Lease, Fault.Busy)]
    [InlineData(FileCall.Resize, Fault.LostReply)]
    [InlineData(FileCall.Read, Fault.Dropped)]
    [InlineData(FileCall.Delete, Fault.LostReply)]
    [InlineData(FileCall.Directory, Fault.LostReply)]
    public void Every_other_call_of_a_kind_failing_once_loses_and_repeats_nothing(FileCall kind, Fault fault)
    {
        var a = Cluster.Node("a");
        var count = 0;
        var injected = 0;
        a.ShareFaults!.Decide = (call, _) =>
        {
            if (call != kind || Interlocked.Increment(ref count) % 2 == 0)
                return Fault.None;
            Interlocked.Increment(ref injected);
            return fault;
        };

        var expected = Workload(a, term: 1);
        a.ShareFaults.Decide = null;
        Assert.True(injected > 0, $"No {kind} call was made.");

        // The takeover meets the same faults.
        var b = Cluster.Node("b");
        count = 0;
        b.ShareFaults!.Decide = (call, _) => call == kind && Interlocked.Increment(ref count) % 2 != 0 ? fault : Fault.None;
        using var next = b.Open(1, term: 2);
        Assert.Equal(expected, next.Names());
        Assert.Equal("2", next.Read("replica.cursor"));
        Assert.Equal("letter\nletter\nletter\n", next.Read("deadletter/melange.deadletter.ndjson"));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void A_storm_of_faults_on_every_kind_of_call_loses_nothing(int seed)
    {
        Cluster.FailureTimeoutMs = 20_000;
        var a = Cluster.Node("a");
        var random = new Random(seed);
        var gate = new Lock();
        Fault Storm()
        {
            lock (gate)
            {
                return random.Next(100) switch
                {
                    < 8 => Fault.Busy,
                    < 14 => Fault.Dropped,
                    < 22 => Fault.LostReply,
                    _ => Fault.None,
                };
            }
        }

        a.ShareFaults!.Decide = (_, _) => Storm();
        var expected = Workload(a, term: 1);

        var b = Cluster.Node("b");
        b.ShareFaults!.Decide = (_, _) => Storm();
        using (var second = b.Open(1, term: 2))
        {
            Assert.Equal(expected, second.Names());
            second.Add("zz-second");
            expected.Add("zz-second");
        }

        b.ShareFaults.Decide = null;
        using var third = Cluster.Node("c").Open(1, term: 3);
        Assert.Equal(expected, third.Names());
    }

    [Fact]
    public void A_hung_call_is_given_up_on_and_retried_within_the_deadline()
    {
        Cluster.FailureTimeoutMs = 4_000;
        var a = Cluster.Node("a");
        using var owner = a.Open(1, term: 1);
        var hung = 0;
        a.ShareFaults!.Decide = (call, _) => call == FileCall.Write && Interlocked.Increment(ref hung) == 1 ? Fault.Hang : Fault.None;

        owner.Add("through");

        a.ShareFaults.Decide = null;
        Assert.True(hung >= 2, "The hung write was not retried.");
        owner.Dispose();
        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Equal(["through"], next.Names());
    }

    [Fact]
    public void A_download_of_many_ranges_arrives_whole_when_one_range_is_dropped()
    {
        var owner = Cluster.Node("a").Open(1, term: 1);
        var pad = new string('p', 1_000);
        for (var batch = 0; batch < 25; batch++)
        {
            owner.Engine.Invoke("seed", Identity.Hash("ranges"), ctx =>
            {
                for (var i = 0; i < 1_000; i++)
                    ctx.Db.Item.Insert(new Item { Name = $"{batch:D3}-{i:D4}-{pad}" });
            });
        }

        owner.Engine.TakeSnapshot();
        owner.Add("after the snapshot");
        owner.Dispose();

        var b = Cluster.Node("b");
        var ranged = 0;
        var dropped = 0;
        b.ShareFaults!.Decide = (call, path) =>
            call == FileCall.Read && path.Contains("/snapshot/", StringComparison.Ordinal)
                && Interlocked.Increment(ref ranged) == 3 && Interlocked.Increment(ref dropped) == 1
                ? Fault.Dropped
                : Fault.None;
        var next = b.Open(1, term: 2);

        Assert.Equal(1, dropped);
        Assert.True(ranged > 25_000 * 1_000 / ShardShare.RangeBytes, $"Only {ranged} ranged reads of the snapshot.");
        var names = next.Names();
        Assert.Equal(25_001, names.Count);
        Assert.Contains("after the snapshot", names);
        Assert.Contains($"024-0999-{pad}", names);
    }

    [Fact]
    public void An_outage_past_the_deadline_fails_the_commit_and_poisons_the_log_until_reopened()
    {
        Cluster.FailureTimeoutMs = 500;
        var a = Cluster.Node("a");
        var owner = a.Open(1, term: 1);
        owner.Add("kept");
        a.ShareFaults!.Decide = (_, _) => Fault.Busy;

        var started = Stopwatch.GetTimestamp();
        var failed = Assert.Throws<CommitOutcomeUnknownException>(() => owner.Add("refused"));

        Assert.IsType<ShardStorageUnavailableException>(failed.InnerException);
        Assert.InRange(Stopwatch.GetElapsedTime(started).TotalMilliseconds, 400 * AzureCluster.TimeScale, 10_000 * AzureCluster.TimeScale);
        a.ShareFaults.Decide = null;
        var after = Assert.ThrowsAny<InvalidOperationException>(() => owner.Add("after"));
        Assert.IsNotType<TransientRejectionException>(after); // Not fenced: nobody else has the shard.
        Assert.Contains("shard storage did not confirm", after.Message, StringComparison.Ordinal);
        owner.Dispose();

        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Equal(["kept"], next.Names());
    }

    [Theory]
    [InlineData(FsyncPolicy.Interval)]
    [InlineData(FsyncPolicy.OnCommit)]
    public void Closing_a_shard_whose_storage_is_out_waits_for_it_once_not_once_a_file(FsyncPolicy policy)
    {
        Cluster.FailureTimeoutMs = 1_000;
        var a = Cluster.Node("a");
        a.FsyncPolicy = policy;
        a.FsyncIntervalMs = 600_000;
        var owner = a.Open(1, term: 1);
        owner.Add("kept");
        owner.Engine.ShipThrough(owner.Engine.Log.HeadLsn);
        if (policy == FsyncPolicy.Interval)
            owner.Add("unshipped");
        for (var i = 0; i < 6; i++)
            owner.Write($"border-from-{i}.cursor", "1");
        a.ShareFaults!.Decide = (_, _) => Fault.Busy;
        if (policy == FsyncPolicy.OnCommit)
            Assert.Throws<CommitOutcomeUnknownException>(() => owner.Add("refused"));

        var started = Stopwatch.GetTimestamp();
        owner.Dispose();

        var deadline = TimeSpan.FromMilliseconds(1_000 * AzureCluster.TimeScale);
        var limit = (policy == FsyncPolicy.Interval ? 1.7 : 0.7) * deadline;
        Assert.True(Stopwatch.GetElapsedTime(started) < limit, $"Closing took {Stopwatch.GetElapsedTime(started).TotalSeconds:F1}s.");
        a.ShareFaults.Decide = null;
    }

    [Fact]
    public void Writes_their_retries_and_what_is_given_up_on_are_measured()
    {
        const ulong shard = 4343; // A tag of this test's own: the meter is process-wide.
        var appends = new List<double>();
        var sizes = new List<long>();
        var retried = new System.Collections.Concurrent.ConcurrentBag<string>();
        var abandoned = new System.Collections.Concurrent.ConcurrentBag<string>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = static (instrument, l) =>
        {
            if (instrument.Meter.Name == "MelangeDB" && instrument.Name.StartsWith("melange.storage.", StringComparison.Ordinal))
                l.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<double>((_, value, tags, _) =>
        {
            if (tags[0].Value is ulong tagged && tagged == shard)
            {
                lock (appends)
                    appends.Add(value);
            }
        });
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            if (instrument.Name == "melange.storage.append.size" && tags[0].Value is ulong tagged && tagged == shard)
            {
                lock (sizes)
                    sizes.Add(value);
            }
            else if (instrument.Name == "melange.storage.retries")
            {
                retried.Add((string)tags[0].Value!);
            }
            else if (instrument.Name == "melange.storage.unavailable")
            {
                abandoned.Add((string)tags[0].Value!);
            }
        });
        listener.Start();
        Cluster.FailureTimeoutMs = 500;
        var a = Cluster.Node("a");
        using var owner = a.Open(shard, term: 1);
        var calls = 0;
        a.ShareFaults!.Decide = (call, path) =>
            call == FileCall.Write && path.Contains("/log/", StringComparison.Ordinal) && Interlocked.Increment(ref calls) == 1 ? Fault.Busy : Fault.None;

        owner.Add("one");
        owner.Add("two");

        Assert.Equal(2, appends.Count);
        Assert.All(appends, static value => Assert.True(value > 0));
        Assert.Equal(2, sizes.Count);
        Assert.All(sizes, static size => Assert.True(size > 0));
        Assert.Contains("append", retried);

        a.ShareFaults.Decide = (_, _) => Fault.Busy;
        Assert.Throws<CommitOutcomeUnknownException>(() => owner.Add("three"));
        Assert.Contains("append", abandoned);
        Assert.Equal(2, appends.Count);
        a.ShareFaults.Decide = null;
    }

    [Fact]
    public void A_write_the_service_refuses_outright_is_reported_as_the_storage_being_out_of_reach()
    {
        var a = Cluster.Node("a");
        using var owner = a.Open(1, term: 1);
        owner.Add("kept");
        a.ShareFaults!.Decide = (call, _) => call == FileCall.Write ? Fault.Refused : Fault.None;

        var failed = Assert.Throws<CommitOutcomeUnknownException>(() => owner.Add("refused"));

        Assert.IsType<ShardStorageUnavailableException>(failed.InnerException);
        a.ShareFaults.Decide = null;
        var b = Cluster.Node("b");
        b.ShareFaults!.Decide = (_, _) => Fault.Refused;
        var unreadable = Assert.Throws<ShardStorageUnavailableException>(() => b.Open(2, term: 1));
        Assert.NotNull(unreadable.InnerException);
        b.ShareFaults.Decide = null;
    }

    [Fact]
    public void A_commit_whose_write_arrived_but_was_never_answered_is_there_once()
    {
        Cluster.FailureTimeoutMs = 500;
        var a = Cluster.Node("a");
        var owner = a.Open(1, term: 1);
        owner.Add("kept");
        var landed = 0;
        a.ShareFaults!.Decide = (call, path) => call switch
        {
            FileCall.Write when path.Contains("/log/", StringComparison.Ordinal) =>
                Interlocked.Increment(ref landed) == 1 ? Fault.LostReply : Fault.Dropped,
            FileCall.Read => Fault.Dropped,
            _ => Fault.None,
        };

        Assert.Throws<CommitOutcomeUnknownException>(() => owner.Add("unknown"));

        a.ShareFaults.Decide = null;
        owner.Dispose();
        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Equal(["kept", "unknown"], next.Names());
    }

    [Fact]
    public void Records_larger_than_one_write_are_written_last_piece_first_and_reassembled()
    {
        var a = Cluster.Node("a");
        a.Files.Tuning.MaxWriteBytes = 64;
        var count = 0;
        a.ShareFaults!.Decide = (call, path) =>
            call == FileCall.Write && path.Contains("/log/", StringComparison.Ordinal) && Interlocked.Increment(ref count) % 3 == 0
                ? Fault.LostReply
                : Fault.None;
        var names = Enumerable.Range(0, 6).Select(i => $"{i}-{new string('x', 300)}").ToList();
        using (var owner = a.Open(1, term: 1))
        {
            foreach (var name in names)
                owner.Add(name);
        }

        Assert.True(count > names.Count * 3);
        a.ShareFaults.Decide = null;
        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Equal(names, next.Names());
    }

    [Fact]
    public void An_owner_that_dies_part_way_through_a_large_record_leaves_a_log_that_ends_before_it()
    {
        // Its last pieces are written, its first, holding the frame header, is not: the segment's
        // data ends at that header, still zeros, and the record was never acknowledged.
        Cluster.FailureTimeoutMs = 500;
        var a = Cluster.Node("a");
        a.Files.Tuning.MaxWriteBytes = 64;
        var owner = a.Open(1, term: 1);
        owner.Add("kept");
        var writes = 0;
        a.ShareFaults!.Decide = (call, path) =>
            call == FileCall.Write && path.Contains("/log/", StringComparison.Ordinal) && Interlocked.Increment(ref writes) > 3
                ? Fault.Dropped
                : Fault.None;

        Assert.Throws<CommitOutcomeUnknownException>(() => owner.Add(new string('y', 400)));

        a.ShareFaults.Decide = null;
        owner.Files.Abandon();
        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Equal(["kept"], next.Names());
        next.Add("after");
        Assert.Equal(["after", "kept"], next.Names());
    }

    [Fact]
    public void A_manifest_write_cut_off_part_way_leaves_the_version_before_for_the_next_owner()
    {
        Assert.SkipWhen(FilesTestShare.Real, "Tearing a write needs the in-memory share.");
        Cluster.FailureTimeoutMs = 500;
        var owner = Cluster.Node("a").Open(1, term: 1);
        owner.Add("kept");
        owner.Engine.TakeSnapshot();
        Cluster.Fake!.Tear = (path, _, data) => path.EndsWith("/manifest", StringComparison.Ordinal) ? data.Length / 2 : null;

        owner.Add("written"); // Into the segment: no manifest change.
        Assert.ThrowsAny<Exception>(() => owner.Engine.TakeSnapshot()); // Its manifest write is cut off, every try.
        Assert.Contains(Cluster.Fake.Paths, static p => p.Contains("/snapshot/", StringComparison.Ordinal));

        Cluster.Fake.Tear = null;
        owner.Files.Abandon();
        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Equal(["kept", "written"], next.Names());
    }

    [Fact]
    public void A_saved_file_whose_older_version_could_not_be_removed_is_read_at_its_newest()
    {
        var a = Cluster.Node("a");
        using (var owner = a.Open(1, term: 1))
        {
            owner.Add("row");
            a.ShareFaults!.Decide = (call, path) =>
                call == FileCall.Delete && path.Contains("replica.cursor~", StringComparison.Ordinal) ? Fault.Refused : Fault.None;
            for (var version = 1; version <= 3; version++)
            {
                owner.Write("replica.cursor", $"v{version}");
                owner.Store.Flush();
            }

            a.ShareFaults.Decide = null;
        }

        Assert.Equal(3, Cluster.Files("shard-1/state").Count(static f => f.Contains("replica.cursor~", StringComparison.Ordinal)));
        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Equal("v3", next.Read("replica.cursor"));
        using var copy = Cluster.Node("c").Storage.Read(1, Path.Combine(Cluster.Root, "scratch"))!;
        Assert.Equal("v3", File.ReadAllText(Path.Combine(copy.Directory, "replica.cursor")));
    }

    /// <summary>
    /// Commits, rolls, snapshots with their truncation, small files and dead letters. Returns the
    /// rows, all of which were acknowledged.
    /// </summary>
    private static List<string> Workload(Node node, long term)
    {
        var expected = new List<string>();
        using var owner = node.Open(1, term);
        var letters = Path.Combine(owner.Directory, "deadletter", "melange.deadletter.ndjson");
        for (var round = 0; round < 3; round++)
        {
            for (var i = 0; i < 7; i++)
            {
                var name = $"r{round}-{i}";
                owner.Add(name);
                expected.Add(name);
            }

            owner.Write("replica.cursor", $"{round}");
            owner.Engine.NotifyFileAppended(letters, "letter\n"u8.ToArray());
            owner.Engine.TakeSnapshot();
            owner.Files.AwaitPreparation();
            owner.Store.Flush();
        }

        owner.Add("tail");
        expected.Add("tail");
        return [.. expected.Order(StringComparer.Ordinal)];
    }
}
