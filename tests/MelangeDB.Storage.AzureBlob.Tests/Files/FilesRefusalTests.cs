using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// What a node logs when the share turns it down: the message of the exception it gets, so the
/// service's status and error code have to be in it, and a full share has to be named as one. And the
/// segment size, which is what an open shard takes of the share before it holds any data.
/// </summary>
public sealed class FilesRefusalTests : IDisposable
{
    private const string Full = "the share 'fake-share' is full; raise its provisioned size (403 ShareSizeLimitReached)";
    private FilesCluster? _cluster;

    private FilesCluster Cluster => _cluster ??= new FilesCluster();

    public void Dispose() => _cluster?.Dispose();

    [Fact]
    public void A_full_share_refuses_an_open_and_the_message_says_the_share_is_full()
    {
        Assert.SkipWhen(FilesTestShare.Real, "Filling a share needs the in-memory one.");
        var a = Cluster.Node("a");
        Assert.NotNull(a.Storage.ReadIdentity());
        Cluster.Fake!.Capacity = Cluster.Fake.Used;

        var refused = Assert.Throws<ShardStorageUnavailableException>(() => a.Open(1, term: 1));

        Assert.Contains("opened shard 1", refused.Message);
        Assert.Contains(Full, refused.Message);
    }

    [Fact]
    public void An_owner_whose_next_segment_does_not_fit_stops_says_why_and_loses_nothing_it_was_told_had_committed()
    {
        // Writes go into space a segment already has, so commits land until the owner needs a new one.
        Assert.SkipWhen(FilesTestShare.Real, "Filling a share needs the in-memory one.");
        Cluster.Tune = tuning => tuning.MaxSegmentBytes = 4096;
        var a = Cluster.Node("a");
        var owner = a.Open(1, term: 1);
        owner.Add("before");
        owner.Files.AwaitPreparation();
        Cluster.Fake!.Capacity = Cluster.Fake.Used;

        var acknowledged = new List<string> { "before" };
        CommitOutcomeUnknownException? failed = null;
        for (var i = 0; i < 1_000 && failed is null; i++)
        {
            try
            {
                owner.Add($"row-{i:D4}");
                acknowledged.Add($"row-{i:D4}");
            }
            catch (CommitOutcomeUnknownException unknown)
            {
                failed = unknown;
            }
        }

        Assert.NotNull(failed);
        Assert.True(acknowledged.Count > 2, "Nothing was written into the segments the owner already had.");
        var unavailable = Assert.IsType<ShardStorageUnavailableException>(failed.InnerException);
        Assert.Contains(Full, unavailable.Message);

        Cluster.Fake.Capacity = null; // Raised.
        owner.Files.Abandon();
        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Empty(acknowledged.Except(next.Names()));
    }

    [Fact]
    public void Every_refusal_a_node_logs_carries_the_services_status_and_error_code()
    {
        Cluster.FailureTimeoutMs = 500;
        var a = Cluster.Node("a");
        var owner = a.Open(1, term: 1);
        owner.Add("kept");

        a.ShareFaults!.Decide = (call, _) => call == FileCall.Write ? Fault.Refused : Fault.None;
        var write = Assert.Throws<CommitOutcomeUnknownException>(() => owner.Add("refused"));
        Assert.Contains("refused a write to", write.InnerException!.Message);
        Assert.Contains("(403 AuthorizationFailure)", write.InnerException.Message);
        a.ShareFaults.Decide = null;

        var b = Cluster.Node("b");
        b.ShareFaults!.Decide = (_, _) => Fault.Busy;
        var outage = Assert.Throws<ShardStorageUnavailableException>(() => b.Storage.ReadIdentity());
        Assert.Contains("(503 ServerBusy)", outage.Message);
        b.ShareFaults.Decide = (_, _) => Fault.Refused;
        Assert.Contains("(403 AuthorizationFailure)", Assert.Throws<ShardStorageUnavailableException>(() => b.Storage.ReadIdentity()).Message);
        Assert.Contains("(403 AuthorizationFailure)", Assert.Throws<ShardStorageUnavailableException>(() => b.Open(2, term: 1)).Message);
        b.ShareFaults.Decide = null;

        var c = Cluster.Node("c");
        var replica = c.Follow(1);
        c.ShareFaults!.Decide = (_, _) => Fault.Refused;
        var follow = Assert.Throws<ShardStorageUnavailableException>(() => replica.Mirror.Refresh());
        Assert.Contains("followed shard 1", follow.Message);
        Assert.Contains("(403 AuthorizationFailure)", follow.Message);
        c.ShareFaults.Decide = null;
        owner.Files.Abandon();
    }

    [Fact]
    public void Segments_are_created_at_the_configured_size_and_a_size_out_of_range_is_refused()
    {
        Assert.Equal(16L * 1024 * 1024, new ClusterOptions().AzureFiles.SegmentBytes);

        var options = Cluster.Options();
        options.AzureFiles.SegmentBytes = 2L * 1024 * 1024;
        var node = new Node(new AzureFilesShardStorage(options, null, new FaultyShare(Cluster.Backing)), Path.Combine(Cluster.Root, "sized"), Path.Combine(Cluster.Root, "sized", "shards"));
        using (node)
        {
            using var owner = node.Open(1, term: 1);
            owner.Add("row");
            Assert.All(owner.Files.Manifest.Segments, static s => Assert.Equal(2L * 1024 * 1024, s.Size));
        }

        foreach (var size in new[] { 1000L, 3L << 30 })
        {
            var refused = Assert.Throws<InvalidOperationException>(() => new AzureFilesShardStorage(
                new ClusterOptions { AzureFiles = { ServiceUri = "https://account.file.core.windows.net", SegmentBytes = size } }));
            Assert.Contains("Cluster:AzureFiles:SegmentBytes", refused.Message);
        }
    }
}
