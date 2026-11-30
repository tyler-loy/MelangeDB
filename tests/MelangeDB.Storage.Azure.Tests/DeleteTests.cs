using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.Azure.Tests;

/// <summary>
/// Deleting a shard (a reap) while someone may still be writing it, or about to. Every owner of the
/// reaped term or an earlier one is refused for good, an owner of a later term keeps its data, and a
/// shard key visited again starts empty.
/// </summary>
[Collection(AzuriteCollection.Name)]
public sealed class DeleteTests(AzuriteFixture azurite) : IDisposable
{
    private const ulong Shard = 1;
    private AzureCluster? _cluster;

    private AzureCluster Cluster => _cluster ??= new AzureCluster(azurite);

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

        // The key visited again: its term is raised past the tombstone, as the hub raises a term a
        // log refused (#314), and it is a new, empty shard.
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
    public void No_append_is_accepted_once_the_shard_is_a_tombstone_even_before_its_blobs_are_gone()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        old.Add("before");
        bool? accepted = null;
        b.Azure.DeleteStep = step =>
        {
            if (step == "deleted")
                accepted = old.TryAdd("during");
        };

        Assert.True(b.Storage.Delete(Shard, 1));

        // Acknowledged and then removed is the one thing a delete must not do to a commit.
        Assert.False(accepted);
    }

    [Theory]
    [InlineData("read")]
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
        b.Azure.TakeoverStep = reached =>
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
    public void A_takeover_that_commits_while_a_delete_is_deciding_keeps_the_shard()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        using (var owner = a.Open(Shard, term: 1))
            owner.Add("kept");
        Owner? next = null;
        a.Azure.DeleteStep = step =>
        {
            if (step == "sealed" && next is null)
                next = b.Open(Shard, term: 2);
        };

        Assert.False(a.Storage.Delete(Shard, 1));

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

        a.Azure.DeleteStep = step =>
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
    public async Task Deleting_twice_finishes_what_the_first_left_and_leaves_only_the_tombstone()
    {
        var a = Cluster.Node("a");
        using (var owner = a.Open(Shard, term: 1))
        {
            owner.Add("gone");
            Assert.NotNull(owner.Engine.TakeSnapshot());
            owner.Write("replica.cursor", "1");
        }

        a.Azure.DeleteStep = static step =>
        {
            if (step == "deleted")
                throw new InvalidOperationException("The deleting node stopped here.");
        };
        Assert.Throws<InvalidOperationException>(() => a.Storage.Delete(Shard, 1));
        a.Azure.DeleteStep = null;

        Assert.True(a.Storage.Delete(Shard, 1));

        var left = new List<string>();
        await foreach (var blob in Cluster.Container.GetBlobsAsync(
            global::Azure.Storage.Blobs.Models.BlobTraits.None, global::Azure.Storage.Blobs.Models.BlobStates.None,
            $"shard-{Shard}/", TestContext.Current.CancellationToken))
        {
            left.Add(blob.Name);
        }

        Assert.Equal([$"shard-{Shard}/manifest.json"], left);
    }
}
