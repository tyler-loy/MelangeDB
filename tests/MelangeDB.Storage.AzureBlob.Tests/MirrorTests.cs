using Azure.Core;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// A warm replica on storage elsewhere: a copy on the replica's node that holds only what the
/// account holds, followed as the owner writes, and promoted by sealing the shard and fetching what
/// the copy has not.
/// </summary>
[Collection(AzuriteCollection.Name)]
public sealed class MirrorTests(AzuriteFixture azurite) : IDisposable
{
    private const ulong Shard = 1;
    private AzureCluster? _cluster;

    private AzureCluster Cluster => _cluster ??= new AzureCluster(azurite)
    {
        Tune = tuning => tuning.MaxAppendsPerSegment = 4,
    };

    public void Dispose() => _cluster?.Dispose();

    [Fact]
    public void A_replica_follows_the_owner_through_rolls_and_truncations_without_starting_again()
    {
        var owner = Cluster.Node("a").Open(Shard, term: 1);
        var replica = Cluster.Node("b").Follow(Shard);
        var written = 0;
        void Add(int count)
        {
            for (var i = 0; i < count; i++)
                owner.Add(Name(written++));
            owner.Azure.AwaitPreparation();
        }

        Add(2);
        replica.Catch(owner.Engine.EgressLsn);
        Assert.Equal(Expected(written), replica.Names());
        for (var round = 0; round < 5; round++)
        {
            Add(7);
            replica.Catch(owner.Engine.EgressLsn);
            owner.Engine.TakeSnapshot(); // Truncates behind what the replica already has.
            Add(3);
            replica.Catch(owner.Engine.EgressLsn);
            Assert.Equal(Expected(written), replica.Names());
        }

        Assert.True(owner.Engine.Log.BaseLsn > 0, "Nothing was truncated.");
        Assert.Equal(1, replica.Azure.Starts);
        Assert.Equal(1, replica.Follower.Bootstraps);
        Assert.Equal(owner.Engine.EgressLsn, replica.Mirror.HeadLsn);
    }

    [Fact]
    public void A_replica_that_truncation_passed_starts_again_from_the_snapshot()
    {
        var owner = Cluster.Node("a").Open(Shard, term: 1);
        var replica = Cluster.Node("b").Follow(Shard);
        owner.Add(Name(0));
        replica.Catch(owner.Engine.EgressLsn);
        var written = 1;
        while (written < 30)
        {
            owner.Add(Name(written++));
            owner.Azure.AwaitPreparation();
            if (written % 10 == 0)
                owner.Engine.TakeSnapshot();
        }

        Assert.True(owner.Engine.Log.BaseLsn > replica.Mirror.HeadLsn);
        replica.Catch(owner.Engine.EgressLsn);

        Assert.Equal(2, replica.Azure.Starts);
        Assert.Equal(Expected(written), replica.Names());
    }

    [Fact]
    public void A_replica_is_never_ahead_of_what_the_account_holds()
    {
        var a = Cluster.Node("a");
        a.FsyncPolicy = FsyncPolicy.Interval;
        a.FsyncIntervalMs = 600_000;
        var owner = a.Open(Shard, term: 1);
        owner.Add(Name(0));
        owner.Engine.ShipThrough(owner.Engine.Log.HeadLsn);
        owner.Add(Name(1)); // Only on the owner's disk.
        var replica = Cluster.Node("b").Follow(Shard);

        // A ceiling past the stored log, which the hub never sends, still applies nothing unstored.
        replica.Catch(owner.Engine.Log.HeadLsn);

        Assert.Equal(1UL, replica.Mirror.HeadLsn);
        Assert.Equal(1UL, replica.Follower.AppliedLsn);
        Assert.Equal([Name(0)], replica.Names());
    }

    [Fact]
    public void Promotion_keeps_the_copy_and_fetches_only_what_it_has_not()
    {
        Cluster.Tune = tuning => tuning.MaxAppendsPerSegment = 1000;
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        var written = 0;
        for (var i = 0; i < 6; i++)
            old.Add(Name(written++));
        Assert.NotNull(old.Engine.TakeSnapshot());

        // The snapshot asks for a new segment, prepared in the background; the first batch after it
        // is ready moves there. Waiting puts this record at the start of that segment, so the replica
        // holds part of it, rather than leave where it lands to timing.
        Assert.True(SpinWait.SpinUntil(() => old.Azure.NextSegmentReady, TimeSpan.FromSeconds(10 * AzureCluster.TimeScale)));
        old.Add(Name(written++));
        var replica = b.Follow(Shard);
        replica.Catch(old.Engine.EgressLsn);
        for (var i = 0; i < 3; i++)
            old.Add(Name(written++)); // After the replica's last look.
        old.Write("replica.cursor", "7");
        old.Store.Flush();

        var fetched = new List<string>();
        b.Faults!.Seen = (call, request) =>
        {
            if (call == StorageCall.Read && request.Method == RequestMethod.Get && !request.Uri.Query.Contains("comp=list", StringComparison.Ordinal))
                fetched.Add($"{request.Uri.Path} {(request.Headers.TryGetValue("x-ms-range", out var range) ? range : "")}");
        };
        var next = b.Open(Shard, term: 2, mirror: replica.Mirror, warmStart: replica.Follower.Release);
        b.Faults.Seen = null;

        replica.Mirror.Dispose(); // Kept by the store: nothing is removed.
        Assert.Equal(replica.Mirror.Directory, next.Directory);
        Assert.Equal(7UL, next.Engine.WarmStartedFrom);
        Assert.Equal(Expected(written), next.Names());
        Assert.Equal("7", next.Read("replica.cursor"));
        Assert.DoesNotContain(fetched, static f => f.Contains("/snapshot/", StringComparison.Ordinal));

        // The one segment with data was read from where the copy ended, not from its start.
        var segments = fetched.Where(static f => f.Contains("/log/", StringComparison.Ordinal)).ToList();
        var tail = Assert.Single(segments);
        Assert.DoesNotContain("bytes=0-", tail);

        // It owns the shard: it writes, and the old owner cannot.
        Assert.False(old.TryAdd("stale"));
        next.Add(Name(written++));
        next.Dispose();
        using var last = a.Open(Shard, term: 3);
        Assert.Equal(Expected(written), last.Names());
    }

    [Fact]
    public void A_promoted_copy_boots_cold_too_after_the_account_truncated_past_where_the_copy_started()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        var replica = b.Follow(Shard);
        var written = 0;
        for (var round = 0; round < 3; round++)
        {
            for (var i = 0; i < 9; i++)
            {
                old.Add(Name(written++));
                old.Azure.AwaitPreparation();
            }

            replica.Catch(old.Engine.EgressLsn);
            Assert.NotNull(old.Engine.TakeSnapshot());
        }

        Assert.True(old.Engine.Log.BaseLsn > 0);
        Assert.Equal(1, replica.Azure.Starts);

        // No warm projection to take: the new owner recovers from the copy's own files.
        var next = b.Open(Shard, term: 2, mirror: replica.Mirror);

        Assert.Equal(replica.Mirror.Directory, next.Directory);
        Assert.Null(next.Engine.WarmStartedFrom);
        Assert.Equal(Expected(written), next.Names());
        next.Add(Name(written++));
        Assert.NotNull(next.Engine.TakeSnapshot());
        next.Dispose();
        using var last = a.Open(Shard, term: 3);
        Assert.Equal(Expected(written), last.Names());
    }

    [Fact]
    public void A_copy_that_truncation_passed_is_not_kept_by_a_promotion()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        old.Add(Name(0));
        var replica = b.Follow(Shard);
        replica.Catch(old.Engine.EgressLsn);
        var written = 1;
        while (written < 30)
        {
            old.Add(Name(written++));
            old.Azure.AwaitPreparation();
            if (written % 10 == 0)
                old.Engine.TakeSnapshot();
        }

        var next = b.Open(Shard, term: 2, mirror: replica.Mirror, warmStart: replica.Follower.Release);

        Assert.NotEqual(replica.Mirror.Directory, next.Directory);
        Assert.Null(next.Engine.WarmStartedFrom);
        Assert.Equal(Expected(written), next.Names());
        replica.Mirror.Dispose();
        Assert.False(Directory.Exists(replica.Mirror.Directory));
    }

    [Fact]
    public void A_retried_promotion_that_has_given_the_copy_up_keeps_out_of_the_copys_directory()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        old.Add(Name(0));
        var replica = b.Follow(Shard);
        replica.Catch(old.Engine.EgressLsn);
        var written = 1;
        while (written < 30)
        {
            old.Add(Name(written++));
            old.Azure.AwaitPreparation();
            if (written % 10 == 0)
                old.Engine.TakeSnapshot(); // Truncation passes the copy: it cannot be carried on from.
        }

        // The first attempt fetches the shard whole and then loses the manifest to a change by the
        // old owner, so it is made again.
        var attempts = 0;
        b.Azure.TakeoverStep = step =>
        {
            if (step != "segment-created" || attempts++ != 0)
                return;
            File.WriteAllText(Path.Combine(old.Directory, "log", "melange.note"), "changed");
            old.Store.PublishFile("log/melange.note");
        };

        var next = b.Open(Shard, term: 2, mirror: replica.Mirror);

        Assert.True(attempts > 1, "The takeover was not retried.");
        Assert.NotEqual(replica.Mirror.Directory, next.Directory);
        Assert.Equal(Expected(written), next.Names());
        Assert.Equal([Name(0)], replica.Names()); // The follower's projection is as it was,
        Assert.NotNull(replica.Follower.Release()); // and its copy still reads as what it was built from.
    }

    [Theory]
    [InlineData("read")]
    [InlineData("sealed")]
    [InlineData("materialized")]
    [InlineData("state-copied")]
    [InlineData("segment-created")]
    [InlineData("committed")]
    public void The_old_owner_resumes_at_each_step_of_a_promotion(string step)
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        var acknowledged = new List<string>();
        void Commit(string name)
        {
            if (old.TryAdd(name))
                acknowledged.Add(name);
            old.Azure.AwaitPreparation();
        }

        for (var i = 0; i < 5; i++)
            Commit($"before-{i}");
        var replica = b.Follow(Shard);
        replica.Catch(old.Engine.EgressLsn);
        Commit("unseen");

        var fired = false;
        var takenOver = false;
        b.Azure.TakeoverStep = reached =>
        {
            if (reached == step && !fired)
            {
                fired = true;
                for (var i = 0; i < 4; i++)
                    Commit($"during-{i}"); // Accepted ones are history; the rest are refused.
            }
        };
        var next = b.Open(Shard, term: 2, mirror: replica.Mirror, warmStart: replica.Follower.Release);
        takenOver = true;

        Assert.True(fired && takenOver, $"The promotion never reached '{step}'.");
        Assert.False(old.TryAdd("after"));
        Assert.Equal(acknowledged.Order(StringComparer.Ordinal), next.Names());
        next.Add("new");
        next.Dispose();
        using var last = a.Open(Shard, term: 3);
        Assert.Equal(acknowledged.Append("new").Order(StringComparer.Ordinal), last.Names());
    }

    [Fact]
    public void A_replica_carries_on_across_a_change_of_owner()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var first = a.Open(Shard, term: 1);
        first.Add(Name(0));
        first.Add(Name(1));
        var replica = Cluster.Node("c").Follow(Shard);
        replica.Catch(first.Engine.EgressLsn);

        var second = b.Open(Shard, term: 2);
        second.Add(Name(2));
        replica.Catch(second.Engine.EgressLsn);

        Assert.Equal(Expected(3), replica.Names());
        Assert.Equal(1, replica.Azure.Starts);
    }

    [Fact]
    public void A_copy_that_is_not_kept_is_removed_with_its_mirror()
    {
        var owner = Cluster.Node("a").Open(Shard, term: 1);
        owner.Add(Name(0));
        var replica = Cluster.Node("b").Follow(Shard);
        replica.Catch(owner.Engine.EgressLsn);
        Assert.True(Directory.Exists(replica.Mirror.Directory));

        replica.Dispose();

        Assert.False(Directory.Exists(replica.Mirror.Directory));
    }

    [Fact]
    public void An_owner_that_moves_on_to_the_next_segment_while_a_replica_measures_leaves_no_gap()
    {
        var owner = Cluster.Node("a").Open(Shard, term: 1);
        var written = 0;
        void Add(int count)
        {
            for (var i = 0; i < count; i++)
                owner.Add(Name(written++));
            owner.Azure.AwaitPreparation();
        }

        Add(1);
        var b = Cluster.Node("b");
        var replica = b.Follow(Shard);
        replica.Catch(owner.Engine.EgressLsn);
        Add(2); // Three of the segment's four appends: the next segment is prepared and named.
        var measured = 0;
        b.Faults!.Seen = (_, request) =>
        {
            // Between the two measurements, whichever is taken first.
            if (request.Method == RequestMethod.Head && request.Uri.Path.Contains("/log/", StringComparison.Ordinal) && measured++ == 1)
                Add(4); // Fills the first segment and appends to the second.
        };

        replica.Catch(owner.Engine.EgressLsn);
        b.Faults.Seen = null;
        replica.Catch(owner.Engine.EgressLsn);

        Assert.True(measured > 1);
        Assert.Equal(1, replica.Azure.Starts); // A gap would have started the copy again.
        Assert.Equal(Expected(written), replica.Names());
    }

    [Fact]
    public void A_shard_deleted_and_created_again_is_followed_afresh()
    {
        var a = Cluster.Node("a");
        using (var first = a.Open(Shard, term: 1))
        {
            first.Add("old-1");
            first.Add("old-2");
        }

        var replica = Cluster.Node("b").Follow(Shard);
        replica.Catch(2);
        Assert.True(a.Storage.Delete(Shard, 1));

        // The new shard has truncated exactly the two records the copy has: by LSNs alone the copy
        // could carry on into it. Only the log's epoch says it is another history.
        using (var created = a.Open(Shard, term: 3))
        {
            created.Add("new-1");
            created.Add("new-2");
        }

        var second = a.Open(Shard, term: 4);
        Assert.NotNull(second.Engine.TakeSnapshot());
        Assert.Equal(2UL, second.Azure.Manifest.BaseLsn);
        second.Add("new-3");
        replica.Catch(second.Engine.EgressLsn);

        Assert.Equal(["new-1", "new-2", "new-3"], replica.Names());
        Assert.Equal(2, replica.Azure.Starts);
    }

    [Fact]
    public void A_shard_that_is_not_there_is_not_followed()
    {
        var a = Cluster.Node("a");
        var replica = Cluster.Node("b").Follow(Shard);
        Assert.False(replica.Mirror.Refresh());
        var owner = a.Open(Shard, term: 1);
        owner.Add(Name(0));
        Assert.True(replica.Mirror.Refresh());
        owner.Dispose();

        Assert.True(a.Storage.Delete(Shard, 1));

        Assert.False(replica.Mirror.Refresh());
        Assert.Equal(0UL, replica.Mirror.HeadLsn);
    }

    private static string Name(int index) => $"row-{index:D6}";

    private static List<string> Expected(int count) => [.. Enumerable.Range(0, count).Select(Name)];
}
