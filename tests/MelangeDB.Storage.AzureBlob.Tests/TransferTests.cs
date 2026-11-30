using Azure.Storage.Blobs.Models;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// Moving shards between a filesystem cluster's directory and the storage (road-to-0.6 phase 39 step
/// 4): <see cref="AzureBlobShardStorage.Push"/> and <see cref="AzureBlobShardStorage.Pull"/>, which
/// <c>melange shards push|pull</c> called until the command left the 0.6.0 tool. A pushed shard must open with every row, the same epoch and
/// originator; a push that stops part way must never leave storage a cluster would run on; a pull must
/// boot.
/// </summary>
[Collection(AzuriteCollection.Name)]
public sealed class TransferTests(AzuriteFixture azurite) : IDisposable
{
    private AzureCluster? _cluster;
    private readonly List<Node> _fileNodes = [];

    private AzureCluster Cluster => _cluster ??= new AzureCluster(azurite)
    {
        // Several appends per segment and several segments per term, so both are exercised.
        Tune = tuning =>
        {
            tuning.MaxAppendBytes = 512;
            tuning.MaxSegmentBytes = 2048;
        },
    };

    public void Dispose()
    {
        foreach (var node in _fileNodes)
            node.Dispose();
        _cluster?.Dispose();
    }

    [Fact]
    public void A_pushed_cluster_opens_with_every_row_its_epoch_its_originator_and_its_files_and_pulls_back()
    {
        var source = Path.Combine(Cluster.Root, "source");
        var fs = FileNode("fs", source);

        // Shard 1: a snapshot and a truncated log. Shard 2: three terms, the first sealed by the
        // second. Shard 3: an empty log, nothing but its identity.
        var one = fs.Open(1, term: 4);
        Add(one, "one", 0, 30);
        Assert.NotNull(one.Engine.TakeSnapshot());
        Add(one, "one", 30, 40);
        var epochOne = one.Engine.Log.EpochId;
        one.Dispose();
        Assert.True(File.Exists(Path.Combine(source, "shard-1", "log", "melange.base")), "The log was not truncated.");

        Write(fs.Open(2, term: 1), "two", 0, 5);
        Write(fs.Open(2, term: 2), "two", 5, 9);
        var two = fs.Open(2, term: 6);
        Add(two, "two", 9, 12);
        var epochTwo = two.Engine.Log.EpochId;
        two.Dispose();
        fs.Open(3, term: 1).Dispose();

        OriginatorRecord.Write(Path.Combine(source, "shard-1", "log"), 7);
        OriginatorRecord.Write(Path.Combine(source, "shard-2", "log"), 8);
        File.WriteAllText(Path.Combine(source, "shard-1", "events.cursor"), "cursor-1");
        Directory.CreateDirectory(Path.Combine(source, "shard-2", "deadletter"));
        File.WriteAllText(Path.Combine(source, "shard-2", "deadletter", "letters.jsonl"), "{\"letter\":1}\n{\"letter\":2}\n");

        var pusher = Cluster.Node("pusher");
        var lines = new List<string>();
        var summary = pusher.Azure.Push(source, lines.Add);

        Assert.Equal([1UL, 2UL, 3UL], summary.Shards.Select(static s => s.Shard));
        Assert.Equal([4L, 6L, 1L], summary.Shards.Select(static s => s.Term));
        Assert.Equal([(ushort?)7, 8, null], summary.Shards.Select(static s => s.Originator));
        Assert.Equal(3, lines.Count);
        Assert.Equal([1UL, 2UL, 3UL], pusher.Storage.ListShards());
        Assert.Equal(summary.Identity, Cluster.Node("other").Storage.ReadIdentity());
        Assert.False(Exists("push.json"));

        // Each opens under its last term on another node: the same history, under the same epoch.
        var azure = Cluster.Node("azure");
        using (var opened = azure.Open(1, term: 4))
        {
            Assert.Equal(Names("one", 0, 40), opened.Names());
            Assert.Equal(epochOne, opened.Engine.Log.EpochId);
            Assert.Equal((ushort)7, OriginatorRecord.Read(Path.Combine(opened.Directory, "log")));
            Assert.Equal("cursor-1", opened.Read("events.cursor"));
            opened.Add("one-after");
        }

        using (var opened = azure.Open(2, term: 7))
        {
            Assert.Equal(Names("two", 0, 12), opened.Names());
            Assert.Equal(epochTwo, opened.Engine.Log.EpochId);
            Assert.Equal("{\"letter\":1}\n{\"letter\":2}\n", opened.Read("deadletter/letters.jsonl"));
        }

        using (var opened = azure.Open(3, term: 1))
            Assert.Empty(opened.Names());
        Assert.Throws<StaleTermException>(() => azure.Open(2, term: 5));

        // The originators are reserved: a new shard is refused them, as after a takeover (#335).
        Assert.Equal(1UL, pusher.Storage.ReserveOriginator(9, 7));
        Assert.Equal(2UL, pusher.Storage.ReserveOriginator(9, 8));

        // And back: a filesystem node opens what the pull wrote, with the commit made on Azure.
        var pulled = Path.Combine(Cluster.Root, "pulled");
        var back = pusher.Azure.Pull(pulled);
        Assert.Equal([1UL, 2UL, 3UL], back.Shards.Select(static s => s.Shard));
        Assert.Empty(Directory.EnumerateDirectories(Cluster.Root, "pulled.pulling-*"));
        var returned = FileNode("returned", pulled);
        using (var opened = returned.Open(1, term: 9))
        {
            Assert.Equal([.. Names("one", 0, 40), "one-after"], opened.Names());
            Assert.Equal(epochOne, opened.Engine.Log.EpochId);
            Assert.Equal((ushort)7, OriginatorRecord.Read(Path.Combine(opened.Directory, "log")));
            Assert.Equal("cursor-1", opened.Read("events.cursor"));
        }

        using (var opened = returned.Open(2, term: 9))
        {
            Assert.Equal(Names("two", 0, 12), opened.Names());
            Assert.Equal("{\"letter\":1}\n{\"letter\":2}\n", opened.Read("deadletter/letters.jsonl"));
        }
    }

    [Fact]
    public void What_a_fenced_owner_wrote_past_its_cut_is_not_pushed()
    {
        // The term-1 owner wrote two records after term 2 sealed its segment at five: they are in the
        // file, past the cut, and never part of the log.
        var source = Path.Combine(Cluster.Root, "source");
        var fs = FileNode("fs", source);
        Write(fs.Open(1, term: 1), "a", 0, 5);
        var stale = Path.Combine(Cluster.Root, "stale");
        CopyDirectory(Path.Combine(source, "shard-1"), Path.Combine(stale, "shard-1"));
        Write(fs.Open(1, term: 2), "b", 0, 3);
        Write(FileNode("paused", stale).Open(1, term: 1), "stale", 0, 2);
        File.Copy(Path.Combine(stale, "shard-1", "log", "melange.log.1"), Path.Combine(source, "shard-1", "log", "melange.log.1"), overwrite: true);

        Cluster.Node("pusher").Azure.Push(source);

        using var opened = Cluster.Node("azure").Open(1, term: 3);
        Assert.Equal([.. Names("a", 0, 5), .. Names("b", 0, 3)], opened.Names());
    }

    [Fact]
    public void A_restored_backups_shard_is_pushed_as_it_was_restored()
    {
        // A restore writes a log with no term (melange.log) and a fresh epoch.
        var fs = FileNode("fs", Path.Combine(Cluster.Root, "original"));
        Write(fs.Open(1, term: 3), "kept", 0, 6);
        var archive = Path.Combine(Cluster.Root, "shard.mbak");
        MelangeBackup.Create(Path.Combine(Cluster.Root, "original", "shard-1", "log"), archive);
        var restored = Path.Combine(Cluster.Root, "restored");
        var summary = MelangeBackup.Restore(archive, Path.Combine(restored, "shard-5", "log"));
        Assert.False(File.Exists(Path.Combine(restored, "shard-5", "log", LogSegments.FileName)));

        var pushed = Cluster.Node("pusher").Azure.Push(restored);

        Assert.Equal(0L, Assert.Single(pushed.Shards).Term);
        using var opened = Cluster.Node("azure").Open(5, term: 1);
        Assert.Equal(Names("kept", 0, 6), opened.Names());
        Assert.Equal(Assert.Single(summary.Engines).NewEpoch, opened.Engine.Log.EpochId);
    }

    [Fact]
    public void A_push_refuses_storage_that_holds_a_shard_and_writes_nothing()
    {
        var source = Path.Combine(Cluster.Root, "source");
        Write(FileNode("fs", source).Open(1, term: 1), "new", 0, 2);
        var a = Cluster.Node("a");
        using (var existing = a.Open(4, term: 1))
            existing.Add("there");

        var refused = Assert.Throws<InvalidOperationException>(() => a.Azure.Push(source));

        Assert.Contains("already holds shard(s) 4", refused.Message);
        Assert.Equal([4UL], a.Storage.ListShards());
        Assert.False(Exists("push.json"));
        Assert.False(Exists("shard-1/manifest.json"));
    }

    [Fact]
    public void A_push_refuses_a_directory_that_is_missing_holds_no_shard_or_is_in_use_and_writes_nothing()
    {
        var a = Cluster.Node("a");
        Assert.Throws<DirectoryNotFoundException>(() => a.Azure.Push(Path.Combine(Cluster.Root, "missing")));

        var source = Path.Combine(Cluster.Root, "source");
        var fs = FileNode("fs", source);
        Write(fs.Open(1, term: 1), "x", 0, 1);
        Write(fs.Open(2, term: 1), "y", 0, 1);
        var pointedAtTheShard = Assert.Throws<InvalidOperationException>(() => a.Azure.Push(Path.Combine(source, "shard-1")));
        Assert.Contains("one shard's directory", pointedAtTheShard.Message);

        // A node's working directory holds copies, not shards.
        var working = Cluster.Node("working");
        using (var copy = working.Open(3, term: 1))
            copy.Add("copied");
        var notAShard = Assert.Throws<InvalidOperationException>(() => a.Azure.Push(working.ShardDataPath));
        Assert.Contains("working copy", notAShard.Message);
        Assert.Equal([3UL], a.Storage.ListShards());
        Assert.Throws<InvalidOperationException>(() => a.Azure.Push(source)); // It holds shard 3 now.
        Cluster.Prefix = "elsewhere";
        a = Cluster.Node("a-elsewhere");

        // A running engine holds a log: what it writes meanwhile would be left behind.
        var running = fs.Open(2, term: 2);
        var inUse = Assert.Throws<InvalidOperationException>(() => a.Azure.Push(source));
        Assert.Contains("running engine", inUse.Message);
        Assert.False(Exists("elsewhere/push.json"));
        Assert.Empty(a.Storage.ListShards());
        running.Dispose();

        a.Azure.Push(source);
        using var opened = Cluster.Node("b").Open(1, term: 1);
        Assert.Equal(["x-000000"], opened.Names());
    }

    [Fact]
    public void A_push_that_stops_part_way_leaves_storage_no_node_registers_on_and_is_finished_by_running_it_again()
    {
        var source = Path.Combine(Cluster.Root, "source");
        var fs = FileNode("fs", source);
        for (ulong shard = 1; shard <= 3; shard++)
            Write(fs.Open(shard, term: 2), $"s{shard}", 0, 12);
        OriginatorRecord.Write(Path.Combine(source, "shard-2", "log"), 5);

        // Shard 2's blobs arrive, its originator is reserved, and its manifest does not.
        var pusher = Cluster.Node("pusher");
        pusher.Faults!.Decide = (call, request) =>
            call == StorageCall.WriteBlob && request.Uri.Path.EndsWith("/shard-2/manifest.json", StringComparison.Ordinal)
                ? Fault.Refused
                : Fault.None;
        Assert.ThrowsAny<Exception>(() => pusher.Azure.Push(source));
        pusher.Faults.Decide = null;

        // Shard 1 is whole, and the storage says the push is unfinished: a node cannot read its
        // identity, so it never registers, and nothing pulls from it.
        var node = Cluster.Node("node");
        Assert.Equal([1UL], node.Storage.ListShards());
        var unread = Assert.Throws<ShardStorageUnavailableException>(() => node.Storage.ReadIdentity());
        Assert.Contains("has not finished", unread.Message);
        var unpulled = Assert.Throws<InvalidOperationException>(() => node.Azure.Pull(Path.Combine(Cluster.Root, "pulled")));
        Assert.Contains("has not finished", unpulled.Message);

        // Another directory is not taken for the one the push started from.
        var other = Path.Combine(Cluster.Root, "other");
        Write(FileNode("other", other).Open(1, term: 2), "o", 0, 1);
        Assert.Contains("unfinished push", Assert.Throws<InvalidOperationException>(() => pusher.Azure.Push(other)).Message);

        // Nor is the same directory once a shard that arrived has moved on since.
        var kept = Path.Combine(Cluster.Root, "kept-shard-1");
        CopyDirectory(Path.Combine(source, "shard-1"), kept);
        var moved = fs.Open(1, term: 2);
        Add(moved, "s1", 12, 13);
        moved.Dispose();
        Assert.Contains("is not", Assert.Throws<InvalidOperationException>(() => pusher.Azure.Push(source)).Message);
        Directory.Delete(Path.Combine(source, "shard-1"), recursive: true);
        CopyDirectory(kept, Path.Combine(source, "shard-1"));

        // Run again, it stops in the middle of shard 3's log this time, leaving part of a segment.
        var appends = 0;
        pusher.Faults.Decide = (call, request) =>
            call == StorageCall.Append && request.Uri.Path.Contains("/shard-3/", StringComparison.Ordinal) && ++appends == 3
                ? Fault.Refused
                : Fault.None;
        Assert.ThrowsAny<Exception>(() => pusher.Azure.Push(source));
        pusher.Faults.Decide = null;
        Assert.Equal([1UL, 2UL], node.Storage.ListShards());
        Assert.Throws<ShardStorageUnavailableException>(() => node.Storage.ReadIdentity());

        // And once more: it finishes, keeping what arrived whole and writing the rest.
        var summary = pusher.Azure.Push(source);

        Assert.Equal([true, true, false], summary.Shards.Select(static s => s.AlreadyThere));
        Assert.False(Exists("push.json"));
        Assert.Equal(summary.Identity, node.Storage.ReadIdentity());
        var azure = Cluster.Node("azure");
        for (ulong shard = 1; shard <= 3; shard++)
        {
            using var opened = azure.Open(shard, term: 3);
            Assert.Equal(Names($"s{shard}", 0, 12), opened.Names());
        }

        // Nothing the stopped attempts wrote is left: every log blob is one a manifest names.
        foreach (var shard in new[] { 2, 3 })
        {
            var manifest = ShardManifest.Parse(
                Cluster.Container.GetBlobClient($"shard-{shard}/manifest.json").DownloadContent(TestContext.Current.CancellationToken).Value.Content.ToArray(),
                "manifest");
            var named = manifest.Segments.Select(static s => s.Name).ToHashSet();
            Assert.All(BlobNames($"shard-{shard}/log/"), name => Assert.Contains(name, named));
        }

        Assert.Equal(2UL, pusher.Storage.ReserveOriginator(9, 5));
    }

    [Fact]
    public void A_shard_some_node_opens_while_the_push_runs_leaves_the_push_unfinished()
    {
        var source = Path.Combine(Cluster.Root, "source");
        Write(FileNode("fs", source).Open(1, term: 1), "row", 0, 3);
        var pusher = Cluster.Node("pusher");
        var intruder = Cluster.Node("intruder");
        var opened = false;
        pusher.Faults!.Seen = (call, request) =>
        {
            if (opened || call != StorageCall.WriteBlob || !request.Uri.Path.EndsWith("/shard-1/manifest.json", StringComparison.Ordinal))
                return;
            opened = true;
            intruder.Open(5, term: 1).Dispose(); // A node left running against the storage.
        };

        var refused = Assert.Throws<InvalidOperationException>(() => pusher.Azure.Push(source));

        Assert.Contains("appeared", refused.Message);
        Assert.True(Exists("push.json"));
        Assert.Throws<ShardStorageUnavailableException>(() => Cluster.Node("node").Storage.ReadIdentity());
    }

    [Fact]
    public void Replies_lost_on_the_way_back_neither_repeat_nor_lose_anything_pushed()
    {
        var source = Path.Combine(Cluster.Root, "source");
        Write(FileNode("fs", source).Open(1, term: 1), "row", 0, 40);
        File.WriteAllText(Path.Combine(source, "shard-1", "replica.cursor"), "9");
        var pusher = Cluster.Node("pusher");
        var calls = 0;
        pusher.Faults!.Decide = (call, _) =>
            call is StorageCall.Append or StorageCall.Create or StorageCall.WriteBlob or StorageCall.Seal && ++calls % 2 == 0
                ? Fault.LostReply
                : Fault.None;

        pusher.Azure.Push(source);
        pusher.Faults.Decide = null;

        Assert.True(calls > 20, $"Only {calls} writes were made.");
        using var opened = Cluster.Node("azure").Open(1, term: 1);
        Assert.Equal(Names("row", 0, 40), opened.Names());
        Assert.Equal("9", opened.Read("replica.cursor"));
    }

    [Fact]
    public void Each_prefix_is_a_storage_of_its_own_and_a_push_keeps_the_identity_it_finds()
    {
        var source = Path.Combine(Cluster.Root, "source");
        Write(FileNode("fs", source).Open(1, term: 1), "row", 0, 3);

        // Nodes that read the identity before the push read the same one after it.
        Cluster.Prefix = "world-a";
        var a = Cluster.Node("a");
        var before = a.Storage.ReadIdentity();
        Assert.Equal(before, a.Azure.Push(source).Identity);
        Assert.Equal(before, Cluster.Node("a2").Storage.ReadIdentity());

        // Another prefix in the same container is another storage: its own identity, which a hub
        // compares to refuse a node pointed at the wrong one, and none of the other's shards.
        Cluster.Prefix = "world-b";
        var b = Cluster.Node("b");
        Assert.Empty(b.Storage.ListShards());
        var other = b.Azure.Push(source).Identity;
        Assert.NotEqual(before, other);
        Assert.Equal(other, Cluster.Node("b2").Storage.ReadIdentity());
        Assert.True(Exists("world-a/cluster.id") && Exists("world-b/cluster.id"));

        using var opened = Cluster.Node("b3").Open(1, term: 1);
        Assert.Equal(Names("row", 0, 3), opened.Names());
    }

    [Fact]
    public async Task Pulls_taken_while_the_owner_writes_each_boot_as_a_whole_prefix()
    {
        var ct = TestContext.Current.CancellationToken;
        var owner = Cluster.Node("a").Open(1, term: 1);
        var reader = Cluster.Node("b");
        var acknowledged = 0;
        using var stop = new CancellationTokenSource();
        var writer = Task.Factory.StartNew(
            () =>
            {
                for (var i = 0; !stop.IsCancellationRequested; i++)
                {
                    owner.Add($"row-{i:D6}");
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
            for (var round = 0; round < 6; round++)
            {
                SpinWait.SpinUntil(() => Volatile.Read(ref acknowledged) > previous + 3 || writer.IsCompleted);
                var before = Volatile.Read(ref acknowledged);
                var pulled = Path.Combine(Cluster.Root, $"pulled-{round}");
                reader.Azure.Pull(pulled);
                using var opened = FileNode($"fs-{round}", pulled).Open(1, term: 2);
                var names = opened.Names();
                Assert.True(names.Count >= before, $"Pull {round} holds {names.Count} rows; {before} were acknowledged before it began.");
                Assert.Equal(Names("row", 0, names.Count), names);
                previous = before;
            }
        }
        finally
        {
            await stop.CancelAsync();
            await writer;
        }

        owner.Add("never fenced");
    }

    [Fact]
    public void A_pull_leaves_a_deleted_shard_out_and_refuses_a_directory_that_is_not_empty()
    {
        var a = Cluster.Node("a");
        using (var kept = a.Open(1, term: 1))
            kept.Add("kept");
        using (var reaped = a.Open(2, term: 1))
            reaped.Add("reaped");
        Assert.True(a.Storage.Delete(2, 1));

        var pulled = Path.Combine(Cluster.Root, "pulled");
        var summary = a.Azure.Pull(pulled);

        Assert.Equal([1UL], summary.Shards.Select(static s => s.Shard));
        Assert.Equal(["shard-1"], Directory.EnumerateDirectories(pulled).Select(Path.GetFileName));
        using (var opened = FileNode("fs", pulled).Open(1, term: 2))
            Assert.Equal(["kept"], opened.Names());

        var refused = Assert.Throws<InvalidOperationException>(() => a.Azure.Pull(pulled));
        Assert.Contains("not an empty directory", refused.Message);
    }

    private static void Add(Owner owner, string prefix, int from, int to)
    {
        for (var i = from; i < to; i++)
            owner.Add($"{prefix}-{i:D6}");
    }

    private static void Write(Owner owner, string prefix, int from, int to)
    {
        Add(owner, prefix, from, to);
        owner.Dispose();
    }

    private static List<string> Names(string prefix, int from, int to) =>
        [.. Enumerable.Range(from, to - from).Select(i => $"{prefix}-{i:D6}")];

    private Node FileNode(string name, string shardDataPath)
    {
        var node = new Node(new FileSystemShardStorage(shardDataPath), Path.Combine(Cluster.Root, "fs-" + name), shardDataPath);
        _fileNodes.Add(node);
        return node;
    }

    private bool Exists(string name) => Cluster.Container.GetBlobClient(name).Exists(TestContext.Current.CancellationToken).Value;

    private List<string> BlobNames(string prefix) =>
        [.. Cluster.Container.GetBlobs(BlobTraits.None, BlobStates.None, prefix, TestContext.Current.CancellationToken).Select(static b => b.Name)];

    private static void CopyDirectory(string from, string to)
    {
        Directory.CreateDirectory(to);
        foreach (var file in Directory.EnumerateFiles(from, "*", SearchOption.AllDirectories))
        {
            var target = Path.Combine(to, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target);
        }
    }
}
