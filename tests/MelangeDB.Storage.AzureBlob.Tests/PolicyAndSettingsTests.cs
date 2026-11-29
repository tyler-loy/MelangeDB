using System.Diagnostics;
using System.Text;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// <c>CommitLog:FsyncPolicy</c> over shard storage, the rules for what may refer past the stored log,
/// what happens to commits lost under <c>Interval</c>, and the settings the driver refuses.
/// </summary>
[Collection(AzuriteCollection.Name)]
public sealed class PolicyAndSettingsTests(AzuriteFixture azurite) : IDisposable
{
    private AzureCluster? _cluster;

    private AzureCluster Cluster => _cluster ??= new AzureCluster(azurite);

    public void Dispose() => _cluster?.Dispose();

    [Fact]
    public void Under_on_commit_appends_are_at_least_the_minimum_interval_apart()
    {
        Cluster.MinAppendIntervalMs = 300;
        using var owner = Cluster.Node("a").Open(1, term: 1);
        owner.Add("first");

        var started = Stopwatch.GetTimestamp();
        for (var i = 0; i < 3; i++)
            owner.Add($"paced-{i}");

        Assert.True(Stopwatch.GetElapsedTime(started) >= TimeSpan.FromMilliseconds(850), "The appends were not paced.");
    }

    [Fact]
    public async Task Under_interval_commits_do_not_wait_and_are_appended_once_per_interval()
    {
        var ct = TestContext.Current.CancellationToken;
        var a = Cluster.Node("a");
        a.FsyncPolicy = FsyncPolicy.Interval;
        a.FsyncIntervalMs = 400;
        var appends = 0;
        a.Faults!.Decide = (call, _) =>
        {
            if (call == StorageCall.Append)
                Interlocked.Increment(ref appends);
            return Fault.None;
        };
        using var owner = a.Open(1, term: 1);

        for (var i = 0; i < 50; i++)
            owner.Add($"{i:D2}");

        Assert.Equal(50UL, owner.Engine.Log.DurableLsn);
        var deadline = Stopwatch.StartNew();
        while (owner.Engine.EgressLsn < 50 && deadline.Elapsed < TimeSpan.FromSeconds(30))
            await Task.Delay(20, ct);
        Assert.Equal(50UL, owner.Engine.EgressLsn);
        Assert.InRange(appends, 1, 10);
    }

    [Fact]
    public void Commits_lost_under_interval_are_gone_the_epoch_is_kept_and_their_lsns_are_used_again()
    {
        // The road-to-0.6 phase 39 question: what does a holder of lost commits see? The new owner
        // keeps the log's epoch and numbers on from what was stored, so a cursor of (epoch, LSN)
        // alone cannot tell lost history from new. In a cluster, nothing resumes against a shard's
        // log: clients come through the gateway, which refuses Resume and re-subscribes them when an
        // attachment is lost (ClusterAzureBlobTests), and what other nodes keep is held to the stored
        // log (EgressLsn).
        Cluster.FailureTimeoutMs = 300;
        var a = Cluster.Node("a");
        a.FsyncPolicy = FsyncPolicy.Interval;
        a.FsyncIntervalMs = 60_000;
        var old = a.Open(1, term: 1);
        old.Add("stored");
        old.Engine.ShipThrough(old.Engine.Log.HeadLsn);
        old.Add("lost-1");
        old.Add("lost-2");
        var epoch = old.Engine.Log.EpochId;
        var seen = old.Engine.Log.DurableLsn; // What a subscriber may have been sent.
        Assert.Equal(3UL, seen);
        Assert.Equal(1UL, old.Engine.EgressLsn); // What another node may have been sent.

        // The process dies before the interval: nothing more reaches the storage.
        a.Faults!.Decide = (_, _) => Fault.Dropped;
        old.Dispose();

        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Equal(["stored"], next.Names());
        Assert.Equal(epoch, next.Engine.Log.EpochId);
        Assert.True(next.Engine.Log.HeadLsn < seen);
        next.Add("new-1");
        next.Add("new-2");
        next.Add("new-3");
        var reused = next.Engine.Log.ReadFrom(2).First();
        Assert.Equal(2UL, reused.Lsn);
        Assert.Equal("add", reused.ReducerName);
        Assert.True(next.Engine.Log.HeadLsn > seen); // A Resume from LSN 3 would now be accepted.
    }

    [Fact]
    public void A_saved_file_is_not_stored_until_the_stored_log_reaches_what_it_refers_to()
    {
        var a = Cluster.Node("a");
        a.FsyncPolicy = FsyncPolicy.Interval;
        a.FsyncIntervalMs = 60_000;
        using var owner = a.Open(1, term: 1);
        owner.Add("one");
        owner.Write("replica.cursor", "saved-at-1");

        owner.Store.Flush();
        Assert.Null(owner.Store.ReadStoredFile("replica.cursor"));

        owner.Engine.ShipThrough(1);
        owner.Store.Flush();
        Assert.Equal("saved-at-1", Encoding.UTF8.GetString(owner.Store.ReadStoredFile("replica.cursor")!));
    }

    [Fact]
    public async Task A_file_saved_over_and_over_is_uploaded_at_most_once_an_interval_and_never_starves()
    {
        var ct = TestContext.Current.CancellationToken;
        Cluster.Tune = tuning => tuning.FileUploadInterval = TimeSpan.FromMilliseconds(200);
        var a = Cluster.Node("a");
        a.FsyncPolicy = FsyncPolicy.Interval;
        a.FsyncIntervalMs = 20; // The stored log is always a little behind the head.
        var uploads = 0;
        a.Faults!.Decide = (call, request) =>
        {
            if (call == StorageCall.WriteBlob && request.Uri.Path.EndsWith("replica.cursor", StringComparison.Ordinal))
                Interlocked.Increment(ref uploads);
            return Fault.None;
        };
        using var owner = a.Open(1, term: 1);

        var running = Stopwatch.StartNew();
        var saves = 0;
        while (running.Elapsed < TimeSpan.FromSeconds(2))
        {
            owner.Add($"{saves}");
            owner.Write("replica.cursor", $"{++saves}");
            await Task.Delay(5, ct);
        }

        Assert.True(owner.Store.ReadStoredFile("replica.cursor") is not null, "The file was never uploaded.");
        Assert.InRange(uploads, 2, (int)(running.Elapsed.TotalMilliseconds / 200) + 2);
    }

    [Fact]
    public void Rolling_after_a_snapshot_lets_truncation_delete_whole_segments()
    {
        using var owner = Cluster.Node("a").Open(1, term: 1);
        for (var round = 0; round < 3; round++)
        {
            for (var i = 0; i < 4; i++)
                owner.Add($"{round}-{i}");
            owner.Engine.TakeSnapshot();
            owner.Azure.AwaitPreparation();
        }

        owner.Add("tail");
        owner.Engine.TakeSnapshot();

        var manifest = owner.Azure.Manifest;
        var stored = Cluster.Container
            .GetBlobs(BlobTraits.None, BlobStates.None, "shard-1/", TestContext.Current.CancellationToken)
            .Select(static b => b.Name)
            .ToList();
        Assert.Equal(manifest.Segments.Select(static s => s.Name).Order(), stored.Where(static n => n.Contains("/log/")).Order());
        Assert.Single(stored, static n => n.Contains("/snapshot/"));
        Assert.True(manifest.BaseLsn >= 8, $"The base is {manifest.BaseLsn}.");
    }

    [Fact]
    public void Prefixes_keep_clusters_apart_in_one_container()
    {
        Cluster.Prefix = "west/";
        using var west = Cluster.Node("west").Open(1, term: 1);
        west.Add("west");
        Cluster.Prefix = "east";
        var east = Cluster.Node("east");
        using var other = east.Open(1, term: 1);

        Assert.Empty(other.Names());
        Assert.Equal([1UL], east.Storage.ListShards());
        Assert.Contains(
            Cluster.Container.GetBlobs(BlobTraits.None, BlobStates.None, null, TestContext.Current.CancellationToken),
            static b => b.Name == "west/shard-1/manifest.json");
    }

    [Theory]
    [InlineData(FsyncPolicy.OsBuffered, true)]
    [InlineData(FsyncPolicy.OnCommit, false)]
    public void Durability_settings_with_no_meaning_over_storage_are_refused_before_anything_is_taken(FsyncPolicy policy, bool groupCommit)
    {
        var a = Cluster.Node("a");
        using var held = a.Open(1, term: 1);
        var options = a.CreateOptions();
        options.CommitLog.FsyncPolicy = policy;
        options.CommitLog.GroupCommit = groupCommit;

        Assert.Throws<InvalidOperationException>(() => a.Storage.Open(new ShardStoreRequest { Shard = 1, Term = 2, Options = options }));

        held.Add("still the owner");
    }

    [Fact]
    public void A_directory_that_is_not_a_working_copy_is_never_emptied()
    {
        var a = Cluster.Node("a");
        var existing = Path.Combine(a.ShardDataPath, "shard-1", "log");
        Directory.CreateDirectory(existing);
        var file = Path.Combine(existing, "melange.log");
        File.WriteAllText(file, "a filesystem cluster's shard");

        var refused = Assert.Throws<InvalidOperationException>(() => a.Open(1, term: 1));

        Assert.Contains("working copy", refused.Message);
        Assert.Equal("a filesystem cluster's shard", File.ReadAllText(file));
    }

    [Theory]
    [InlineData("", "")]
    [InlineData("https://account.blob.core.windows.net", "UseDevelopmentStorage=true")]
    public void Settings_that_name_no_account_or_two_are_refused(string uri, string connectionString)
    {
        var cluster = new ClusterOptions { AzureBlob = { ServiceUri = uri, ConnectionString = connectionString } };

        var refused = Assert.Throws<InvalidOperationException>(() => new AzureBlobShardStorage(cluster));

        Assert.Contains("Cluster:AzureBlob:ServiceUri", refused.Message);
    }

    [Fact]
    public void The_policy_watching_every_request_sees_the_creates_and_refuses_an_unconditional_one()
    {
        // The guard every Azure test runs under: a create without a condition resets a sealed
        // segment, undoing the fence. Here it is shown to see the driver's creates, and to catch one.
        var a = Cluster.Node("a");
        var expected = 0;
        using (var owner = a.Open(1, term: 1))
        {
            for (var i = 0; i < 4; i++)
                owner.Add($"{i}");
            owner.Write("replica.cursor", "1");
            owner.Engine.TakeSnapshot();
            owner.Azure.AwaitPreparation();
            owner.Store.Flush();
            var path = Path.Combine(owner.Directory, "deadletter", "melange.deadletter.ndjson");
            owner.Engine.NotifyFileAppended(path, Encoding.UTF8.GetBytes("letter\n"));
            owner.Store.Flush();
            expected = a.Faults!.Creates;
        }

        Assert.True(expected >= 5, $"Only {expected} creates were seen.");
        using (var next = Cluster.Node("b").Open(1, term: 2))
        {
            next.Add("after");
        }

        Assert.Empty(a.Faults.Unconditional);
        var probe = new FaultPolicy();
        var client = new Azure.Storage.Blobs.BlobClientOptions();
        client.AddPolicy(probe, Azure.Core.HttpPipelinePosition.PerRetry);
        var blob = new Azure.Storage.Blobs.BlobServiceClient(azurite.ConnectionString, client)
            .GetBlobContainerClient(Cluster.Container.Name)
            .GetAppendBlobClient("unconditional");
        Assert.ThrowsAny<Exception>(() => blob.Create(new AppendBlobCreateOptions(), TestContext.Current.CancellationToken));
        Assert.Single(probe.Unconditional);
    }
}
