using System.Text;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// The fence, adversarially. Two owners of one shard write at once, and an old owner is paused at
/// every step of a takeover, and of its own writes, then resumed. Every time: every commit the old
/// owner was told had succeeded is in the new owner's history, nothing it attempted after the
/// takeover is, and none of its files is read.
/// </summary>
[Collection(AzuriteCollection.Name)]
public sealed class FenceTests(AzuriteFixture azurite) : IDisposable
{
    private const ulong Shard = 1;
    private AzureCluster? _cluster;

    private AzureCluster Cluster => _cluster ??= new AzureCluster(azurite)
    {
        // Rolls, and so manifest changes, every couple of commits.
        Tune = tuning => tuning.MaxAppendsPerSegment = 2,
    };

    public void Dispose() => _cluster?.Dispose();

    [Fact]
    public void Two_owners_writing_at_once_and_the_old_one_is_refused()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        old.Add("before");

        var next = b.Open(Shard, term: 2); // The old owner is still open.
        Assert.Equal(["before"], next.Names());
        next.Add("new");

        Assert.Throws<CommitOutcomeUnknownException>(() => old.Add("stale"));
        Assert.Throws<TransientRejectionException>(() => old.Add("stale-again"));
        next.Add("new-again");

        old.Dispose();
        next.Dispose();
        var last = a.Open(Shard, term: 3);
        Assert.Equal(["before", "new", "new-again"], last.Names());
    }

    [Fact]
    public void A_former_owner_on_the_same_node_writes_nowhere_the_next_one_reads()
    {
        // The former owner is still running: it has not appended since, so nothing has told it.
        // It writes its snapshot and its cursors by path, and Linux lets the next open remove the
        // files it holds open, so the next one must have a directory of its own.
        var a = Cluster.Node("a");
        var old = a.Open(Shard, term: 1);
        old.Add("before");
        var next = a.Open(Shard, term: 2);
        next.Add("new");
        Assert.NotNull(next.Engine.TakeSnapshot());
        var snapshot = Path.Combine(next.Directory, "log", "melange.snapshot");
        var written = File.ReadAllBytes(snapshot);
        var log = Directory.GetFiles(Path.Combine(next.Directory, "log")).Order(StringComparer.Ordinal).ToList();

        try
        {
            old.Write("replica.cursor", "stale");
            old.Engine.TakeSnapshot(); // Writes the file, then is refused by the storage.
        }
        catch (Exception exception) when (exception is InvalidOperationException or IOException)
        {
            // Whatever is left of its directory is not the next owner's.
        }

        Assert.NotEqual(old.Directory, next.Directory);
        Assert.Equal(written, File.ReadAllBytes(snapshot));
        Assert.Equal(log, Directory.GetFiles(Path.Combine(next.Directory, "log")).Order(StringComparer.Ordinal).ToList());
        Assert.Null(next.Read("replica.cursor"));
        next.Add("newer");
        old.Dispose();
        next.Dispose();
        using var last = a.Open(Shard, term: 3);
        Assert.Equal(["before", "new", "newer"], last.Names());
        Assert.Null(last.Read("replica.cursor"));
    }

    [Fact]
    public void An_earlier_open_of_the_same_term_is_fenced_too()
    {
        var a = Cluster.Node("a");
        var old = a.Open(Shard, term: 3);
        old.Add("before");

        var next = Cluster.Node("b").Open(Shard, term: 3);

        Assert.False(old.TryAdd("stale"));
        next.Add("after");
        Assert.Equal(["after", "before"], next.Names());
    }

    [Theory]
    [InlineData("read", 2)]
    [InlineData("sealed", 2)]
    [InlineData("materialized", 2)]
    [InlineData("state-copied", 2)]
    [InlineData("segment-created", 2)]
    [InlineData("committed", 2)]
    // Without rolls the old owner changes no manifest, so only the seal keeps it out.
    [InlineData("read", 1000)]
    [InlineData("sealed", 1000)]
    [InlineData("materialized", 1000)]
    [InlineData("state-copied", 1000)]
    [InlineData("segment-created", 1000)]
    [InlineData("committed", 1000)]
    public void The_old_owner_resumes_at_each_step_of_a_takeover(string step, int appendsPerSegment)
    {
        Cluster.Tune = tuning => tuning.MaxAppendsPerSegment = appendsPerSegment;
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        var history = new History();
        for (var i = 0; i < 5; i++)
            history.Commit(old, $"before-{i}");
        old.Write("replica.cursor", "1");
        old.Store.Flush();

        var fired = false;
        b.Azure.TakeoverStep = reached =>
        {
            if (reached != step || fired)
                return;
            fired = true;
            Resume(old, history, "during");
        };
        var next = b.Open(Shard, term: 2);
        Assert.True(fired, $"The takeover never reached '{step}'.");
        history.TakenOver = true;

        Resume(old, history, "after");
        next.Write("replica.cursor", "2");
        history.Commit(next, "new");
        AssertHistory(next, history, expectedCursor: "2");
    }

    [Theory]
    [InlineData("append")]
    [InlineData("switch")]
    [InlineData("roll")]
    [InlineData("snapshot-upload")]
    [InlineData("snapshot-commit")]
    [InlineData("delete-snapshot")]
    [InlineData("truncate")]
    [InlineData("delete-truncated")]
    [InlineData("upload-file")]
    [InlineData("append-file")]
    public void A_takeover_while_the_old_owner_is_paused_at_each_of_its_own_writes(string step)
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        var history = new History();
        for (var i = 0; i < 5; i++)
            history.Commit(old, $"before-{i}");
        Assert.NotNull(old.Engine.TakeSnapshot()); // So that a later one has a predecessor to delete.

        Owner? next = null;
        var gate = new Lock();
        old.Azure.BeforeStep = reached =>
        {
            lock (gate)
            {
                if (reached != step || next is not null)
                    return;
                next = b.Open(Shard, term: 2);
                history.TakenOver = true;
                history.Commit(next, "new");
            }
        };

        // Everything an owner writes: commits and their rolls, a snapshot and its truncation, a
        // small file and a dead letter.
        Resume(old, history, "during");
        old.Azure.AwaitPreparation();
        Assert.True(next is not null, $"The old owner never reached '{step}'.");

        Resume(old, history, "after");
        next.Write("replica.cursor", "2");
        history.Commit(next, "newer");
        AssertHistory(next, history, expectedCursor: "2");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_former_owner_that_does_not_yet_know_leaves_nothing_the_next_owner_reads(bool hadDeadLetters)
    {
        // The old owner has not appended since the takeover, so nothing has refused it yet: its
        // file uploads and its dead letters go wherever it still writes them.
        var old = Cluster.Node("a").Open(Shard, term: 1);
        old.Add("row");
        old.Write("replica.cursor", "old-1");
        old.Write("events.cursor", "old-1");
        var deadLetters = Path.Combine(old.Directory, "deadletter", "melange.deadletter.ndjson");
        if (hadDeadLetters)
            old.Engine.NotifyFileAppended(deadLetters, Encoding.UTF8.GetBytes("old-1\n"));
        old.Store.Flush();

        var next = Cluster.Node("b").Open(Shard, term: 2);
        old.Write("replica.cursor", "stale");
        old.Write("borrowed.sidecar", "stale");
        old.Write("events.cursor", "stale");
        old.Store.Flush();
        Assert.False(old.Azure.Fenced); // The files went up, by an owner nothing had refused.
        old.Engine.NotifyFileAppended(deadLetters, Encoding.UTF8.GetBytes("stale\n"));
        old.Store.Flush();
        old.Dispose();
        next.Dispose();

        using var last = Cluster.Node("reader").Open(Shard, term: 3);
        Assert.Equal("old-1", last.Read("replica.cursor"));
        Assert.Equal("old-1", last.Read("events.cursor"));
        Assert.Null(last.Read("borrowed.sidecar"));
        Assert.Equal(hadDeadLetters ? "old-1\n" : null, last.Read("deadletter/melange.deadletter.ndjson"));
    }

    [Theory]
    [InlineData("read")]
    [InlineData("sealed")]
    [InlineData("materialized")]
    [InlineData("segment-created")]
    public void A_lone_commit_during_a_takeover_is_refused_or_kept(string step)
    {
        // Nothing but an append: no manifest changes, so nothing makes the takeover start again, and
        // only the seal, before the takeover reads, keeps an acknowledged commit from being missed.
        Cluster.Tune = tuning => tuning.MaxAppendsPerSegment = 1000;
        var old = Cluster.Node("a").Open(Shard, term: 1);
        old.Add("before");
        var b = Cluster.Node("b");
        bool? acknowledged = null;
        b.Azure.TakeoverStep = reached =>
        {
            if (reached == step && acknowledged is null)
                acknowledged = old.TryAdd("during");
        };

        var next = b.Open(Shard, term: 2);

        // Before the seal it is accepted and must be there; after it, refused.
        Assert.Equal(step == "read", acknowledged);
        Assert.Equal(step == "read" ? ["before", "during"] : ["before"], next.Names());
    }

    [Fact]
    public void A_former_owner_cannot_change_the_manifest()
    {
        var old = Cluster.Node("a").Open(Shard, term: 1);
        old.Add("row");
        var next = Cluster.Node("b").Open(Shard, term: 2);
        var manifest = next.Azure.Manifest;

        // A snapshot needs no append, so nothing refuses the old owner before it tries the manifest.
        Assert.False(old.Azure.Fenced);
        Assert.Throws<ShardStorageFencedException>(() => old.Engine.TakeSnapshot());
        Assert.True(old.Azure.Fenced);

        next.Add("more");
        next.Engine.TakeSnapshot();
        Assert.Equal(manifest.Term, next.Azure.Manifest.Term);
        Assert.Equal(manifest.Owner, next.Azure.Manifest.Owner);
        next.Dispose();
        using var last = Cluster.Node("reader").Open(Shard, term: 3);
        Assert.Equal(["more", "row"], last.Names());
    }

    [Fact]
    public void A_roll_that_commits_between_the_takeovers_read_and_its_write_is_taken_too()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        var history = new History();
        history.Commit(old, "first");
        old.Azure.AwaitPreparation();

        var reads = 0;
        var seen = new HashSet<string>();
        b.Azure.TakeoverStep = reached =>
        {
            if (reached == "read")
            {
                if (++reads != 1)
                    return;

                // What the takeover has just read, and so all it will seal on this attempt.
                seen.UnionWith(old.Azure.Manifest.Segments.Select(static s => s.Name));

                // The old owner rolls past it before the seal.
                for (var i = 0; i < 6; i++)
                {
                    history.Commit(old, $"rolled-{i}");
                    old.Azure.AwaitPreparation();
                }
            }

            if (reached == "materialized" && reads == 1)
            {
                // Sealed segments and all, a segment the takeover never read still takes appends.
                history.Commit(old, "after-the-seal");
            }
        };
        var next = b.Open(Shard, term: 2);

        Assert.True(reads >= 2, "The takeover kept a manifest that had changed under it.");
        Assert.Contains("after-the-seal", history.Acknowledged);
        Assert.Contains(next.Azure.Manifest.Segments, s => !seen.Contains(s.Name));
        history.TakenOver = true;
        history.Commit(old, "stale");
        history.Commit(next, "new");
        AssertHistory(next, history, expectedCursor: null);
    }

    [Fact]
    public void A_truncation_that_commits_during_a_takeover_is_seen_and_nothing_is_lost()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        var history = new History();
        for (var i = 0; i < 9; i++)
            history.Commit(old, $"before-{i}");
        old.Azure.AwaitPreparation();

        var reads = 0;
        b.Azure.TakeoverStep = reached =>
        {
            if (reached == "read")
                reads++;
            if (reached == "sealed" && reads == 1)
            {
                // Nothing new to append, so the snapshot and truncation of the sealed history go
                // through, deleting segments the takeover is about to read.
                Assert.NotNull(old.Engine.TakeSnapshot());
                Assert.True(old.Engine.Log.BaseLsn > 0);
            }
        };
        var next = b.Open(Shard, term: 2);

        Assert.True(reads >= 2, "The takeover did not notice the truncation.");
        Assert.True(next.Engine.Log.BaseLsn > 0);
        history.TakenOver = true;
        history.Commit(next, "new");
        AssertHistory(next, history, expectedCursor: null);
    }

    [Theory]
    [InlineData(FsyncPolicy.OnCommit)]
    [InlineData(FsyncPolicy.Interval)]
    public async Task A_takeover_under_a_writing_owner_keeps_every_acknowledged_commit(FsyncPolicy policy)
    {
        var ct = TestContext.Current.CancellationToken;
        for (var round = 0; round < 4; round++)
        {
            var shard = (ulong)(10 + round);
            var a = Cluster.Node($"a{round}");
            var b = Cluster.Node($"b{round}");
            a.FsyncPolicy = policy;
            a.FsyncIntervalMs = 10;
            var old = a.Open(shard, term: 1);
            var acknowledged = new List<string>();
            var attempted = new List<string>();
            var writer = Task.Run(
                () =>
                {
                    for (var i = 0; i < 500; i++)
                    {
                        var name = $"w{i:D4}";
                        attempted.Add(name);
                        if (!old.TryAdd(name))
                            return;
                        acknowledged.Add(name);
                        if (i % 7 == 6)
                        {
                            try
                            {
                                old.Engine.TakeSnapshot();
                            }
                            catch (Exception exception) when (exception is InvalidOperationException or IOException)
                            {
                                return;
                            }
                        }
                    }
                },
                ct);
            await Task.Delay(100 + (round * 70), ct);

            var next = b.Open(shard, term: 2);
            await writer.WaitAsync(TimeSpan.FromSeconds(60), ct);
            var taken = next.Names();

            // Under OnCommit an acknowledgement is a promise; under Interval the tail may be lost.
            if (policy == FsyncPolicy.OnCommit)
                Assert.Empty(acknowledged.Except(taken));
            Assert.Empty(taken.Except(attempted));

            // A prefix: nothing later is kept while something earlier is lost.
            Assert.Equal(attempted.Take(taken.Count), taken);
            next.Add("z-new");
            next.Dispose();
            var last = Cluster.Node($"reader{round}").Open(shard, term: 3);
            Assert.Equal([.. taken, "z-new"], last.Names());
        }
    }

    [Fact]
    public async Task Takeovers_racing_each_other_leave_one_owner_with_one_history()
    {
        var ct = TestContext.Current.CancellationToken;
        var a = Cluster.Node("a");
        var first = a.Open(Shard, term: 1);
        first.Add("first");
        for (var round = 0; round < 5; round++)
        {
            var b = Cluster.Node($"b{round}");
            var c = Cluster.Node($"c{round}");
            var low = 10 + (round * 2);
            var lower = Task.Run(() => TryOpen(b, low), ct);
            var higher = Task.Run(() => TryOpen(c, low + 1), ct);
            await Task.WhenAll(lower, higher);
            var winner = await higher;
            Assert.NotNull(winner);
            if (await lower is { } loser)
                Assert.False(loser.TryAdd($"loser-{round}"));
            winner.Add($"winner-{round}");
        }

        var last = Cluster.Node("z").Open(Shard, term: 100);
        Assert.Equal(["first", "winner-0", "winner-1", "winner-2", "winner-3", "winner-4"], last.Names());

        static Owner? TryOpen(Node node, long term)
        {
            try
            {
                return node.Open(Shard, term);
            }
            catch (StaleTermException)
            {
                return null;
            }
        }
    }

    /// <summary>What the old owner does whenever it is running: every kind of write it makes.</summary>
    private static void Resume(Owner old, History history, string phase)
    {
        try
        {
            old.Engine.TakeSnapshot();
        }
        catch (Exception exception) when (exception is InvalidOperationException or IOException)
        {
        }

        for (var i = 0; i < 6; i++)
            history.Commit(old, $"{phase}-{i}");
        try
        {
            old.Engine.TakeSnapshot();
        }
        catch (Exception exception) when (exception is InvalidOperationException or IOException)
        {
        }

        old.Write("replica.cursor", $"stale-{phase}");
        var deadLetters = Path.Combine(old.Directory, "deadletter", "melange.deadletter.ndjson");
        old.Engine.NotifyFileAppended(deadLetters, Encoding.UTF8.GetBytes($"stale-{phase}\n"));
        old.Store.Flush();
    }

    private void AssertHistory(Owner next, History history, string? expectedCursor)
    {
        var kept = next.Names();
        Assert.Empty(history.Acknowledged.Except(kept));
        Assert.Empty(kept.Except(history.Attempted));
        Assert.Empty(history.AcknowledgedAfterTakeover);
        next.Dispose();

        var last = Cluster.Node("reader").Open(Shard, term: 50);
        Assert.Equal(kept, last.Names());
        if (expectedCursor is not null)
            Assert.Equal(expectedCursor, last.Read("replica.cursor"));
        var letters = last.Read("deadletter/melange.deadletter.ndjson") ?? "";
        Assert.DoesNotContain("stale-after", letters);
    }

    /// <summary>Every commit any owner attempted, and which were acknowledged.</summary>
    private sealed class History
    {
        private readonly Lock _lock = new();
        private Owner? _first;

        public HashSet<string> Attempted { get; } = [];

        public HashSet<string> Acknowledged { get; } = [];

        /// <summary>Commits the old owner was told succeeded after the new owner had the shard: none, ever.</summary>
        public List<string> AcknowledgedAfterTakeover { get; } = [];

        public bool TakenOver { get; set; }

        public void Commit(Owner owner, string name)
        {
            bool takenOver;
            lock (_lock)
            {
                _first ??= owner;
                takenOver = TakenOver && ReferenceEquals(owner, _first);
                Attempted.Add(name);
            }

            if (!owner.TryAdd(name))
                return;
            lock (_lock)
            {
                Acknowledged.Add(name);
                if (takenOver)
                    AcknowledgedAfterTakeover.Add(name);
            }
        }
    }
}
