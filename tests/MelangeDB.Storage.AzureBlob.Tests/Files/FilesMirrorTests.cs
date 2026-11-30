using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// A warm replica on Azure Files: a copy on the replica's node that holds only what the share holds,
/// followed as the owner writes, and promoted by taking the shard's leases and reading what the copy
/// has not.
/// </summary>
public sealed class FilesMirrorTests : IDisposable
{
    private const ulong Shard = 1;
    private FilesCluster? _cluster;

    private FilesCluster Cluster => _cluster ??= new FilesCluster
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
            owner.Files.AwaitPreparation();
        }

        Add(2);
        replica.Catch(owner.Engine.EgressLsn);
        Assert.Equal(Expected(written), replica.Names());
        for (var round = 0; round < 5; round++)
        {
            Add(7);
            replica.Catch(owner.Engine.EgressLsn);
            owner.Engine.TakeSnapshot();
            Add(3);
            replica.Catch(owner.Engine.EgressLsn);
            Assert.Equal(Expected(written), replica.Names());
        }

        Assert.True(owner.Engine.Log.BaseLsn > 0, "Nothing was truncated.");
        Assert.Equal(1, replica.Files.Starts);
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
            owner.Files.AwaitPreparation();
            if (written % 10 == 0)
                owner.Engine.TakeSnapshot();
        }

        Assert.True(owner.Engine.Log.BaseLsn > replica.Mirror.HeadLsn);
        replica.Catch(owner.Engine.EgressLsn);

        Assert.Equal(2, replica.Files.Starts);
        Assert.Equal(Expected(written), replica.Names());
    }

    [Fact]
    public void A_replica_is_never_ahead_of_what_the_share_holds()
    {
        var a = Cluster.Node("a");
        a.FsyncPolicy = FsyncPolicy.Interval;
        a.FsyncIntervalMs = 600_000;
        var owner = a.Open(Shard, term: 1);
        owner.Add(Name(0));
        owner.Engine.ShipThrough(owner.Engine.Log.HeadLsn);
        owner.Add(Name(1));
        var replica = Cluster.Node("b").Follow(Shard);

        replica.Catch(owner.Engine.Log.HeadLsn);

        Assert.Equal(1UL, replica.Mirror.HeadLsn);
        Assert.Equal(1UL, replica.Follower.AppliedLsn);
        Assert.Equal([Name(0)], replica.Names());
    }

    [Fact]
    public void Promotion_keeps_the_copy_and_reads_only_what_it_has_not()
    {
        Cluster.Tune = tuning => tuning.MaxAppendsPerSegment = 1000;
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        var written = 0;
        for (var i = 0; i < 6; i++)
            old.Add(Name(written++));
        Assert.NotNull(old.Engine.TakeSnapshot());

        Assert.True(SpinWait.SpinUntil(() => old.Files.NextSegmentReady, TimeSpan.FromSeconds(10 * AzureCluster.TimeScale)));
        old.Add(Name(written++));
        var replica = b.Follow(Shard);
        replica.Catch(old.Engine.EgressLsn);
        for (var i = 0; i < 3; i++)
            old.Add(Name(written++));
        old.Write("replica.cursor", "7");
        old.Store.Flush();

        var fetched = new List<(string Path, long Offset)>();
        b.ShareFaults!.Seen = (call, path, offset) =>
        {
            if (call == FileCall.Read)
            {
                lock (fetched)
                    fetched.Add((path, offset));
            }
        };
        var next = b.Open(Shard, term: 2, mirror: replica.Mirror, warmStart: replica.Follower.Release);
        b.ShareFaults.Seen = null;

        replica.Mirror.Dispose();
        Assert.Equal(replica.Mirror.Directory, next.Directory);
        Assert.Equal(7UL, next.Engine.WarmStartedFrom);
        Assert.Equal(Expected(written), next.Names());
        Assert.Equal("7", next.Read("replica.cursor"));
        Assert.DoesNotContain(fetched, static f => f.Path.Contains("/snapshot/", StringComparison.Ordinal));

        // The one segment with data was read from where the copy ended, not from its start.
        var segments = fetched.Where(static f => f.Path.Contains("/log/", StringComparison.Ordinal)).ToList();
        Assert.NotEmpty(segments);
        Assert.All(segments, static f => Assert.True(f.Offset > 0, $"'{f.Path}' was read from its start."));

        Assert.False(old.TryAdd("stale"));
        next.Add(Name(written++));
        next.Dispose();
        using var last = a.Open(Shard, term: 3);
        Assert.Equal(Expected(written), last.Names());
    }

    [Fact]
    public void A_promoted_copy_boots_cold_too_after_the_share_truncated_past_where_the_copy_started()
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
                old.Files.AwaitPreparation();
            }

            replica.Catch(old.Engine.EgressLsn);
            Assert.NotNull(old.Engine.TakeSnapshot());
        }

        Assert.True(old.Engine.Log.BaseLsn > 0);
        Assert.Equal(1, replica.Files.Starts);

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
            old.Files.AwaitPreparation();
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
            old.Files.AwaitPreparation();
            if (written % 10 == 0)
                old.Engine.TakeSnapshot();
        }

        // The first attempt reads the shard whole and then loses the manifest's lease to another
        // takeover of the same term, so it is made again.
        var attempts = 0;
        var other = Cluster.Node("c");
        b.Files.TakeoverStep = step =>
        {
            if (step != "segment-created" || attempts++ != 0)
                return;
            other.Open(Shard, term: 2).Files.Abandon();
        };

        var next = b.Open(Shard, term: 2, mirror: replica.Mirror);

        Assert.True(attempts > 1, "The takeover was not retried.");
        Assert.NotEqual(replica.Mirror.Directory, next.Directory);
        Assert.Equal(Expected(written), next.Names());
        Assert.Equal([Name(0)], replica.Names());
        Assert.NotNull(replica.Follower.Release());
    }

    [Theory]
    [InlineData("read")]
    [InlineData("leased")]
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
            old.Files.AwaitPreparation();
        }

        for (var i = 0; i < 5; i++)
            Commit($"before-{i}");
        var replica = b.Follow(Shard);
        replica.Catch(old.Engine.EgressLsn);
        Commit("unseen");

        var fired = false;
        b.Files.TakeoverStep = reached =>
        {
            if (reached == step && !fired)
            {
                fired = true;
                for (var i = 0; i < 4; i++)
                    Commit($"during-{i}");
            }
        };
        var next = b.Open(Shard, term: 2, mirror: replica.Mirror, warmStart: replica.Follower.Release);

        Assert.True(fired, $"The promotion never reached '{step}'.");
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
        Assert.Equal(1, replica.Files.Starts);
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
    public void An_owner_that_moves_on_to_the_next_segment_while_a_replica_reads_leaves_no_gap()
    {
        var owner = Cluster.Node("a").Open(Shard, term: 1);
        var written = 0;
        void Add(int count)
        {
            for (var i = 0; i < count; i++)
                owner.Add(Name(written++));
            owner.Files.AwaitPreparation();
        }

        Add(1);
        var b = Cluster.Node("b");
        var replica = b.Follow(Shard);
        replica.Catch(owner.Engine.EgressLsn);
        Add(2); // Three of the segment's four batches: the next segment is prepared and named.
        var reads = 0;
        b.ShareFaults!.Seen = (call, path, _) =>
        {
            // Between reading the next segment (last first) and the one before it.
            if (call == FileCall.Read && path.Contains("/log/", StringComparison.Ordinal) && reads++ == 1)
                Add(4); // Fills the first segment and writes to the second.
        };

        replica.Catch(owner.Engine.EgressLsn);
        b.ShareFaults.Seen = null;
        replica.Catch(owner.Engine.EgressLsn);

        Assert.True(reads > 1);
        Assert.Equal(0, replica.Files.DamagedReads); // A gap would have been read as damage, and read again.
        Assert.Equal(1, replica.Files.Starts);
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

        using (var created = a.Open(Shard, term: 3))
        {
            created.Add("new-1");
            created.Add("new-2");
        }

        var second = a.Open(Shard, term: 4);
        Assert.NotNull(second.Engine.TakeSnapshot());
        Assert.Equal(2UL, second.Files.Manifest.BaseLsn);
        second.Add("new-3");
        replica.Catch(second.Engine.EgressLsn);

        Assert.Equal(["new-1", "new-2", "new-3"], replica.Names());
        Assert.Equal(2, replica.Files.Starts);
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
