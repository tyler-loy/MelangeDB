using System.Diagnostics;
using System.Diagnostics.Metrics;
using Azure.Core;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// Faults between the driver and the service: lost replies, a busy service, dropped connections,
/// hangs, and outages past the deadline. No acknowledged commit is lost, none is applied twice, and
/// no fault fences an owner that still holds its shard. A duplicate append would break the log's LSN
/// sequence, which reading it back checks.
/// </summary>
[Collection(AzuriteCollection.Name)]
public sealed class FaultInjectionTests(AzuriteFixture azurite) : IDisposable
{
    private AzureCluster? _cluster;

    private AzureCluster Cluster => _cluster ??= new AzureCluster(azurite) { Tune = tuning => tuning.MaxAppendsPerSegment = 3 };

    public void Dispose() => _cluster?.Dispose();

    [Theory]
    [InlineData(StorageCall.Append, Fault.LostReply)]
    [InlineData(StorageCall.Append, Fault.Busy)]
    [InlineData(StorageCall.Append, Fault.Dropped)]
    [InlineData(StorageCall.Create, Fault.LostReply)]
    [InlineData(StorageCall.WriteBlob, Fault.LostReply)]
    [InlineData(StorageCall.WriteBlob, Fault.Busy)]
    [InlineData(StorageCall.Seal, Fault.LostReply)]
    [InlineData(StorageCall.Read, Fault.Dropped)]
    [InlineData(StorageCall.Delete, Fault.LostReply)]
    public void Every_other_request_of_a_kind_failing_once_loses_and_repeats_nothing(StorageCall kind, Fault fault)
    {
        var a = Cluster.Node("a");
        var count = 0;
        var injected = 0;
        a.Faults!.Decide = (call, _) =>
        {
            if (call != kind || Interlocked.Increment(ref count) % 2 == 0)
                return Fault.None;
            Interlocked.Increment(ref injected);
            return fault;
        };

        var expected = Workload(a, term: 1);
        a.Faults.Decide = null;
        if (kind is not (StorageCall.Seal or StorageCall.Read))
            Assert.True(injected > 0, $"No {kind} request was made.");

        // The takeover meets the same faults.
        var b = Cluster.Node("b");
        count = 0;
        b.Faults!.Decide = a.Faults.Decide = null;
        b.Faults.Decide = (call, _) => call == kind && Interlocked.Increment(ref count) % 2 != 0 ? fault : Fault.None;
        using var next = b.Open(1, term: 2);
        Assert.Equal(expected, next.Names());
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void A_storm_of_faults_on_every_kind_of_request_loses_nothing(int seed)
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

        a.Faults!.Decide = (_, _) => Storm();
        var expected = Workload(a, term: 1);

        var b = Cluster.Node("b");
        b.Faults!.Decide = (_, _) => Storm();
        using (var second = b.Open(1, term: 2))
        {
            Assert.Equal(expected, second.Names());
            second.Add("zz-second");
            expected.Add("zz-second");
        }

        b.Faults.Decide = null;
        using var third = Cluster.Node("c").Open(1, term: 3);
        Assert.Equal(expected, third.Names());
    }

    [Fact]
    public void A_hung_request_is_given_up_on_and_retried_within_the_deadline()
    {
        Cluster.FailureTimeoutMs = 4_000;
        var a = Cluster.Node("a");
        using var owner = a.Open(1, term: 1);
        var hung = 0;
        a.Faults!.Decide = (call, _) => call == StorageCall.Append && Interlocked.Increment(ref hung) == 1 ? Fault.Hang : Fault.None;

        owner.Add("through");

        a.Faults.Decide = null;
        Assert.True(hung >= 2, "The hung append was not retried.");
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

        // The snapshot is about three ranges long: drop the second ranged read, once.
        var b = Cluster.Node("b");
        var ranged = 0;
        var dropped = 0;
        b.Faults!.Decide = (call, request) =>
            call == StorageCall.Read && request.Uri.Path.Contains("/snapshot/", StringComparison.Ordinal)
                && request.Headers.TryGetValue("x-ms-range", out _) && Interlocked.Increment(ref ranged) == 2
                && Interlocked.Increment(ref dropped) == 1
                ? Fault.Dropped
                : Fault.None;
        var next = b.Open(1, term: 2);

        Assert.Equal(1, dropped);
        Assert.True(ranged > ShardBlobsRanges(25_000 * 1_000), $"Only {ranged} ranged reads of the snapshot.");
        var names = next.Names();
        Assert.Equal(25_001, names.Count);
        Assert.Contains("after the snapshot", names);
        Assert.Contains($"024-0999-{pad}", names);
    }

    /// <summary>At least how many ranges a download of that many bytes takes.</summary>
    private static int ShardBlobsRanges(long bytes) => (int)(bytes / ShardBlobs.DownloadRangeBytes);

    [Fact]
    public void An_outage_past_the_deadline_fails_the_commit_and_poisons_the_log_until_reopened()
    {
        Cluster.FailureTimeoutMs = 500;
        var a = Cluster.Node("a");
        var owner = a.Open(1, term: 1);
        owner.Add("kept");
        a.Faults!.Decide = (_, _) => Fault.Busy;

        var started = Stopwatch.GetTimestamp();
        var failed = Assert.Throws<CommitOutcomeUnknownException>(() => owner.Add("refused"));

        Assert.IsType<ShardStorageUnavailableException>(failed.InnerException);
        Assert.Contains("(503 ServerBusy)", failed.InnerException.Message);
        Assert.InRange(Stopwatch.GetElapsedTime(started).TotalMilliseconds, 400 * AzureCluster.TimeScale, 10_000 * AzureCluster.TimeScale);
        a.Faults.Decide = null;
        var after = Assert.ThrowsAny<InvalidOperationException>(() => owner.Add("after"));
        Assert.IsNotType<TransientRejectionException>(after); // Not fenced: nobody else has the shard.
        Assert.Contains("shard storage did not confirm", after.Message, StringComparison.Ordinal);
        Assert.Contains("'add' was not committed", after.Message, StringComparison.Ordinal);
        owner.Dispose();

        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Equal(["kept"], next.Names()); // It never arrived.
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
        a.Faults!.Decide = (_, _) => Fault.Busy;
        if (policy == FsyncPolicy.OnCommit)
            Assert.Throws<CommitOutcomeUnknownException>(() => owner.Add("refused"));

        var started = Stopwatch.GetTimestamp();
        owner.Dispose();

        // One deadline under Interval, spent shipping the tail. None once a commit has already
        // waited it out. Never one for each of six files.
        var deadline = TimeSpan.FromMilliseconds(1_000 * AzureCluster.TimeScale);
        var limit = (policy == FsyncPolicy.Interval ? 1.7 : 0.7) * deadline;
        Assert.True(Stopwatch.GetElapsedTime(started) < limit, $"Closing took {Stopwatch.GetElapsedTime(started).TotalSeconds:F1}s.");
        a.Faults.Decide = null;
    }

    [Fact]
    public void Appends_their_retries_and_what_is_given_up_on_are_measured()
    {
        const ulong shard = 4242; // A tag of this test's own: the meter is process-wide.
        var appends = new List<(double Value, ulong Shard)>();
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
                    appends.Add((value, tagged));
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
        a.Faults!.Decide = (call, _) => call == StorageCall.Append && Interlocked.Increment(ref calls) == 1 ? Fault.Busy : Fault.None;

        owner.Add("one");
        owner.Add("two");

        Assert.Equal(2, appends.Count);
        Assert.All(appends, static a => Assert.True(a.Value > 0));
        Assert.Equal(2, sizes.Count);
        Assert.All(sizes, static size => Assert.True(size > 0));
        Assert.Contains("append", retried);

        a.Faults.Decide = (_, _) => Fault.Busy;
        Assert.Throws<CommitOutcomeUnknownException>(() => owner.Add("three"));
        Assert.Contains("append", abandoned);
        Assert.Equal(2, appends.Count); // Only what was accepted.
        a.Faults.Decide = null;
    }

    [Fact]
    public void An_append_the_service_refuses_outright_is_reported_as_the_storage_being_out_of_reach()
    {
        var a = Cluster.Node("a");
        using var owner = a.Open(1, term: 1);
        owner.Add("kept");
        a.Faults!.Decide = (call, _) => call == StorageCall.Append ? Fault.Refused : Fault.None;

        var failed = Assert.Throws<CommitOutcomeUnknownException>(() => owner.Add("refused"));

        Assert.IsType<ShardStorageUnavailableException>(failed.InnerException);
        Assert.Contains("(403 AuthorizationFailure)", failed.InnerException.Message); // What a node logs says why.
        a.Faults.Decide = null;
        var b = Cluster.Node("b");
        b.Faults!.Decide = (_, _) => Fault.Refused;
        var unreadable = Assert.Throws<ShardStorageUnavailableException>(() => b.Open(2, term: 1));
        Assert.NotNull(unreadable.InnerException);
        b.Faults.Decide = null;
    }

    [Fact]
    public void A_commit_whose_append_arrived_but_was_never_answered_is_there_once()
    {
        Cluster.FailureTimeoutMs = 500;
        var a = Cluster.Node("a");
        var owner = a.Open(1, term: 1);
        owner.Add("kept");
        var landed = 0;
        a.Faults!.Decide = (call, _) => call switch
        {
            StorageCall.Append => Interlocked.Increment(ref landed) == 1 ? Fault.LostReply : Fault.Dropped,
            StorageCall.Read => Fault.Dropped,
            _ => Fault.None,
        };

        Assert.Throws<CommitOutcomeUnknownException>(() => owner.Add("unknown"));

        a.Faults.Decide = null;
        owner.Dispose();
        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Equal(["kept", "unknown"], next.Names());
    }

    [Fact]
    public void A_batch_larger_than_one_append_is_split_and_reassembled()
    {
        var a = Cluster.Node("a");
        a.Azure.Tuning.MaxAppendBytes = 64;
        var count = 0;
        a.Faults!.Decide = (call, _) => call == StorageCall.Append && Interlocked.Increment(ref count) % 3 == 0 ? Fault.LostReply : Fault.None;
        var names = Enumerable.Range(0, 6).Select(i => $"{i}-{new string('x', 300)}").ToList();
        using (var owner = a.Open(1, term: 1))
        {
            foreach (var name in names)
                owner.Add(name);
        }

        Assert.True(count > names.Count * 3);
        a.Faults.Decide = null;
        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Equal(names, next.Names());
    }

    /// <summary>
    /// Commits, rolls, snapshots with their truncation, small files and dead letters. Returns the
    /// rows, all of which were acknowledged.
    /// </summary>
    private static List<string> Workload(Node node, long term)
    {
        var expected = new List<string>();
        using var owner = node.Open(1, term);
        for (var round = 0; round < 3; round++)
        {
            for (var i = 0; i < 7; i++)
            {
                var name = $"r{round}-{i}";
                owner.Add(name);
                expected.Add(name);
            }

            owner.Write("replica.cursor", $"{round}");
            owner.Engine.TakeSnapshot();
            owner.Azure.AwaitPreparation();
            owner.Store.Flush();
        }

        owner.Add("tail");
        expected.Add("tail");
        return [.. expected.Order(StringComparer.Ordinal)];
    }
}
