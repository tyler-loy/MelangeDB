using System.Diagnostics;
using System.Text;
using Azure.Storage.Files.Shares.Models;
using MelangeDB.Core;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// <c>CommitLog:FsyncPolicy</c> over Azure Files, what may refer past the stored log, the settings the
/// driver refuses, and the checks every Files test runs under.
/// </summary>
public sealed class FilesPolicyAndSettingsTests : IDisposable
{
    private FilesCluster? _cluster;

    private FilesCluster Cluster => _cluster ??= new FilesCluster();

    public void Dispose() => _cluster?.Dispose();

    [Fact]
    public void Under_on_commit_writes_are_at_least_the_minimum_interval_apart()
    {
        Cluster.MinAppendIntervalMs = 300;
        using var owner = Cluster.Node("a").Open(1, term: 1);
        owner.Add("first");

        var started = Stopwatch.GetTimestamp();
        for (var i = 0; i < 3; i++)
            owner.Add($"paced-{i}");

        Assert.True(Stopwatch.GetElapsedTime(started) >= TimeSpan.FromMilliseconds(850), "The writes were not paced.");
    }

    [Fact]
    public void The_minimum_interval_defaults_to_20_ms()
    {
        Assert.Equal(20, new ClusterOptions().AzureFiles.MinAppendIntervalMs);
        Assert.Equal("melange-shards", new ClusterOptions().AzureFiles.Share);
    }

    [Fact]
    public async Task Under_interval_commits_do_not_wait_and_are_written_once_per_interval()
    {
        var ct = TestContext.Current.CancellationToken;
        var a = Cluster.Node("a");
        a.FsyncPolicy = FsyncPolicy.Interval;
        a.FsyncIntervalMs = 400;
        var writes = 0;
        a.ShareFaults!.Seen = (call, path, _) =>
        {
            if (call == FileCall.Write && path.Contains("/log/", StringComparison.Ordinal))
                Interlocked.Increment(ref writes);
        };
        using var owner = a.Open(1, term: 1);

        for (var i = 0; i < 50; i++)
            owner.Add($"{i:D2}");

        Assert.Equal(50UL, owner.Engine.Log.DurableLsn);
        var deadline = Stopwatch.StartNew();
        while (owner.Engine.EgressLsn < 50 && deadline.Elapsed < TimeSpan.FromSeconds(30))
            await Task.Delay(20, ct);
        Assert.Equal(50UL, owner.Engine.EgressLsn);
        Assert.InRange(writes, 1, 10);
    }

    [Fact]
    public void Commits_lost_under_interval_are_gone_the_epoch_is_kept_and_their_lsns_are_used_again()
    {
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
        var seen = old.Engine.Log.DurableLsn;
        Assert.Equal(3UL, seen);
        Assert.Equal(1UL, old.Engine.EgressLsn);

        a.ShareFaults!.Decide = (_, _) => Fault.Dropped;
        old.Dispose();

        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Equal(["stored"], next.Names());
        Assert.Equal(epoch, next.Engine.Log.EpochId);
        Assert.True(next.Engine.Log.HeadLsn < seen);
        next.Add("new-1");
        next.Add("new-2");
        next.Add("new-3");
        Assert.Equal(2UL, next.Engine.Log.ReadFrom(2).First().Lsn);
        Assert.True(next.Engine.Log.HeadLsn > seen);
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
        a.FsyncIntervalMs = 20;
        var uploads = 0;
        a.ShareFaults!.Seen = (call, path, _) =>
        {
            if (call == FileCall.Rename && path.Contains("replica.cursor~", StringComparison.Ordinal))
                Interlocked.Increment(ref uploads);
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

        // Each version replaced the one before: one is left.
        owner.Store.Flush();
        Assert.Single(Cluster.Files("shard-1/state"), static f => f.Contains("replica.cursor~", StringComparison.Ordinal));
    }

    [Fact]
    public void Rolling_after_a_snapshot_lets_truncation_delete_whole_segments()
    {
        Cluster.Tune = tuning => tuning.MaxAppendsPerSegment = 4;
        using var owner = Cluster.Node("a").Open(1, term: 1);
        for (var round = 0; round < 3; round++)
        {
            for (var i = 0; i < 4; i++)
                owner.Add($"{round}-{i}");
            owner.Engine.TakeSnapshot();
            owner.Files.AwaitPreparation();
        }

        owner.Add("tail");
        owner.Engine.TakeSnapshot();

        var manifest = owner.Files.Manifest;
        var stored = Cluster.Files("shard-1");
        Assert.Equal(
            manifest.Segments.Select(s => s.Name[Cluster.Under.Length..]).Order(StringComparer.Ordinal),
            stored.Where(static n => n.Contains("/log/", StringComparison.Ordinal)).Order(StringComparer.Ordinal));
        Assert.Single(stored, static n => n.Contains("/snapshot/", StringComparison.Ordinal));
        Assert.True(manifest.BaseLsn >= 8, $"The base is {manifest.BaseLsn}.");
    }

    [Fact]
    public void A_batch_larger_than_a_segment_gets_a_segment_of_its_own_size()
    {
        Cluster.Tune = tuning => tuning.MaxSegmentBytes = 4096;
        using (var owner = Cluster.Node("a").Open(1, term: 1))
        {
            owner.Add("small");
            owner.Add(new string('b', 10_000));
            owner.Add("after");
            Assert.Contains(owner.Files.Manifest.Segments, static s => s.Size > 4096);
        }

        using var next = Cluster.Node("b").Open(1, term: 2);
        Assert.Equal(["after", new string('b', 10_000), "small"], next.Names());
    }

    [Fact]
    public void Prefixes_keep_clusters_apart_in_one_share()
    {
        Cluster.Prefix = "west/";
        using var west = Cluster.Node("west").Open(1, term: 1);
        west.Add("west");
        Cluster.Prefix = "east";
        var east = Cluster.Node("east");
        using var other = east.Open(1, term: 1);

        Assert.Empty(other.Names());
        Assert.Equal([1UL], east.Storage.ListShards());
        Cluster.Prefix = "";
        Assert.Contains("west/shard-1/manifest", Cluster.Files());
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
    [InlineData("", "", "melange-shards")]
    [InlineData("https://account.file.core.windows.net", "DefaultEndpointsProtocol=https;AccountName=a;AccountKey=a2V5;EndpointSuffix=core.windows.net", "melange-shards")]
    public void Settings_that_name_no_account_or_two_are_refused(string uri, string connectionString, string share)
    {
        var cluster = new ClusterOptions { AzureFiles = { ServiceUri = uri, ConnectionString = connectionString, Share = share } };

        var refused = Assert.Throws<InvalidOperationException>(() => new AzureFilesShardStorage(cluster));

        Assert.Contains("Cluster:AzureFiles:ServiceUri", refused.Message);
    }

    [Fact]
    public void Settings_with_no_share_are_refused()
    {
        var cluster = new ClusterOptions { AzureFiles = { ServiceUri = "https://account.file.core.windows.net", Share = " " } };

        var refused = Assert.Throws<InvalidOperationException>(() => new AzureFilesShardStorage(cluster));

        Assert.Contains("Cluster:AzureFiles:Share", refused.Message);
    }

    [Fact]
    public void A_share_on_the_nfs_protocol_is_refused_before_anything_is_written()
    {
        var share = new FakeShare { Protocol = ShareProtocols.Nfs };
        var storage = new AzureFilesShardStorage(Cluster.Options(), null, share);

        var refused = Assert.Throws<InvalidOperationException>(() => storage.ReadIdentity());

        Assert.Contains("NFS", refused.Message);
        Assert.Empty(share.Paths);
    }

    [Fact]
    public void A_share_that_does_not_exist_is_refused_and_never_created()
    {
        var share = new FakeShare { Exists = false };
        var storage = new AzureFilesShardStorage(Cluster.Options(), null, share);
        var options = Cluster.Node("a").CreateOptions();

        Assert.Contains("does not exist", Assert.Throws<InvalidOperationException>(() => storage.ReadIdentity()).Message);
        Assert.Throws<InvalidOperationException>(() => storage.Open(new ShardStoreRequest { Shard = 1, Term = 1, Options = options }));
    }

    [Fact]
    public void The_checks_under_every_test_see_the_creates_and_catch_a_create_over_a_file_and_a_write_without_a_lease()
    {
        // The guards every Files test runs under: a create over a file empties it, and a write
        // without a lease ID lands after a break. Here they are shown to see the driver's calls, and
        // to catch each.
        var a = Cluster.Node("a");
        int expected;
        using (var owner = a.Open(1, term: 1))
        {
            for (var i = 0; i < 4; i++)
                owner.Add($"{i}");
            owner.Write("replica.cursor", "1");
            owner.Engine.TakeSnapshot();
            owner.Files.AwaitPreparation();
            owner.Store.Flush();
            owner.Engine.NotifyFileAppended(Path.Combine(owner.Directory, "deadletter", "melange.deadletter.ndjson"), "letter\n"u8.ToArray());
            owner.Store.Flush();
            expected = a.ShareFaults!.Creates;
        }

        Assert.True(expected >= 5, $"Only {expected} creates were seen.");
        using (var next = Cluster.Node("b").Open(1, term: 2))
            next.Add("after");
        Assert.Empty(a.ShareFaults.Broken);

        var probe = new FakeShare();
        var checks = new FaultyShare(probe);
        var ct = TestContext.Current.CancellationToken;
        checks.CreateFile("segment", 16, ct);
        checks.AcquireLease("segment", Guid.NewGuid().ToString("D"), ct);
        checks.BreakLease("segment", ct);
        checks.Write("segment", 0, new byte[] { 1 }, null, ct);
        checks.CreateFile("segment", 16, ct);
        Assert.Equal(3, checks.Broken.Count); // From the requests: two creates not under a temporary name, a write without a lease.
        Assert.Equal(2, probe.Violations.Count); // From the share: a write without the lease, a create over a file.
    }
}

/// <summary>
/// The manifest's two slots: a write torn part way, and a read that meets a write, each spoil at most
/// the slot written, and a reader finds the version before.
/// </summary>
public sealed class ManifestSlotsTests
{
    private const string Path = "manifest";
    private readonly FakeShare _share = new();
    private readonly ShardShare _shard;
    private readonly string _lease = Guid.NewGuid().ToString("D");

    public ManifestSlotsTests()
    {
        _shard = new ShardShare(_share, TimeSpan.FromSeconds(1), NullLogger.Instance);
        _share.CreateFile(Path, ManifestSlots.FileBytes, CancellationToken.None);
        _share.AcquireLease(Path, _lease, CancellationToken.None);
        Write(slot: 0, sequence: 1, term: 1);
    }

    private static ShardManifest Manifest(long term) => new() { Term = term, Owner = $"owner-{term}" };

    private void Write(int slot, long sequence, long term) =>
        _shard.WriteManifest(Path, slot, ManifestSlots.Encode(sequence, Manifest(term).Serialize()), _lease);

    [Fact]
    public void The_newest_whole_slot_is_read()
    {
        Write(slot: 1, sequence: 2, term: 2);
        Assert.Equal(2, _shard.TryReadManifest(Path, stable: true)!.Manifest.Term);
        Write(slot: 0, sequence: 3, term: 3);
        var read = _shard.TryReadManifest(Path, stable: true)!;
        Assert.Equal((3L, 3L, 0), (read.Manifest.Term, read.Sequence, read.Slot));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(10)]
    [InlineData(ManifestSlots.HeaderBytes)]
    [InlineData(ManifestSlots.HeaderBytes + 5)]
    public void A_write_torn_part_way_leaves_the_version_before(int applied)
    {
        _share.Tear = (_, _, data) => Math.Min(applied, data.Length - 1);
        Assert.ThrowsAny<Exception>(() => Write(slot: 1, sequence: 2, term: 2));
        _share.Tear = null;

        Assert.Equal(1, _shard.TryReadManifest(Path, stable: true)!.Manifest.Term);

        // The writer tries again with the same bytes, and the new version is whole.
        Write(slot: 1, sequence: 2, term: 2);
        Assert.Equal(2, _shard.TryReadManifest(Path, stable: true)!.Manifest.Term);
    }

    [Fact]
    public void A_torn_write_over_an_older_version_of_the_same_slot_is_not_read_as_either()
    {
        Write(slot: 1, sequence: 2, term: 2);
        Write(slot: 0, sequence: 3, term: 3);
        _share.Tear = (_, _, data) => data.Length / 2; // Half of version 4 over version 2.
        Assert.ThrowsAny<Exception>(() => Write(slot: 1, sequence: 4, term: 444));
        _share.Tear = null;

        Assert.Equal(3, _shard.TryReadManifest(Path, stable: true)!.Manifest.Term);
    }

    [Fact]
    public void A_read_that_meets_a_write_reads_again_and_finds_a_whole_version()
    {
        var reads = new FaultyShare(_share);
        var reader = new ShardShare(reads, TimeSpan.FromSeconds(1), NullLogger.Instance);
        var torn = 0;
        reads.Seen = (call, _, offset) =>
        {
            // Both slots spoilt while the first read is made, as two writes landing during it would.
            if (call == FileCall.Read && torn++ == 0)
            {
                _share.Corrupt(Path, ManifestSlots.Offset(0) + 30, [0xFF, 0xFF]);
                _share.Corrupt(Path, ManifestSlots.Offset(1), [0xFF]);
            }
            else if (call == FileCall.Read && torn == 3)
            {
                Write(slot: 1, sequence: 2, term: 2); // Whole by the time the read is made again.
            }
        };

        Assert.Equal(2, reader.TryReadManifest(Path, stable: false)!.Manifest.Term);
    }

    [Fact]
    public void A_manifest_with_no_whole_slot_under_the_lease_is_damage()
    {
        _share.Corrupt(Path, ManifestSlots.Offset(0) + 30, [0xFF, 0xFF]);
        Assert.Throws<InvalidDataException>(() => _shard.TryReadManifest(Path, stable: true));
    }

    [Fact]
    public void A_manifest_larger_than_the_first_read_is_read_whole()
    {
        var big = new ShardManifest { Term = 9, Owner = "big", Files = new(StringComparer.Ordinal) { ["log/x"] = new string('x', 200_000) } };
        _shard.WriteManifest(Path, 1, ManifestSlots.Encode(2, big.Serialize()), _lease);
        Assert.Equal(200_000, _shard.TryReadManifest(Path, stable: true)!.Manifest.Files["log/x"].Length);
    }
}
