using System.Text;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// The lease fence on Azure Files, adversarially. Two owners of one shard write at once, an old owner
/// is paused at every step of a takeover and of its own writes, then resumed, and takeovers race and
/// break each other's leases. Every time: every commit the old owner was told had succeeded is in the
/// new owner's history, nothing it attempted after the takeover is, and none of its files is read.
/// </summary>
public sealed class FilesFenceTests : IDisposable
{
    private const ulong Shard = 1;
    private FilesCluster? _cluster;

    private FilesCluster Cluster => _cluster ??= new FilesCluster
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

        // Its roll, started by that commit, could otherwise reach the manifest between the takeover's
        // break of the lease and its claim, and the old owner would take itself for handed back.
        old.Files.AwaitPreparation();
        var next = b.Open(Shard, term: 2);
        Assert.Equal(["before"], next.Names());
        next.Add("new");

        Assert.Throws<CommitOutcomeUnknownException>(() => old.Add("stale"));
        Assert.Throws<TransientRejectionException>(() => old.Add("stale-again"));
        Assert.True(old.Files.Fenced);
        next.Add("new-again");

        old.Dispose();
        next.Dispose();
        var last = a.Open(Shard, term: 3);
        Assert.Equal(["before", "new", "new-again"], last.Names());
    }

    [Fact]
    public void A_former_owner_on_the_same_node_writes_nowhere_the_next_one_reads()
    {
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
            old.Engine.TakeSnapshot();
        }
        catch (Exception exception) when (exception is InvalidOperationException or IOException)
        {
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
    [InlineData("leased", 2)]
    [InlineData("sealed", 2)]
    [InlineData("materialized", 2)]
    [InlineData("state-copied", 2)]
    [InlineData("segment-created", 2)]
    [InlineData("committed", 2)]
    // Without rolls the old owner changes no manifest, so only the segments' leases keep it out.
    [InlineData("read", 1000)]
    [InlineData("leased", 1000)]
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
        b.Files.TakeoverStep = reached =>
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
        Assert.NotNull(old.Engine.TakeSnapshot());

        Owner? next = null;
        var gate = new Lock();
        old.Files.BeforeStep = reached =>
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

        Resume(old, history, "during");
        old.Files.AwaitPreparation();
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
        var old = Cluster.Node("a").Open(Shard, term: 1);
        old.Add("row");
        old.Write("replica.cursor", "old-1");
        old.Write("events.cursor", "old-1");
        var deadLetters = Path.Combine(old.Directory, "deadletter", "melange.deadletter.ndjson");
        if (hadDeadLetters)
            old.Engine.NotifyFileAppended(deadLetters, Encoding.UTF8.GetBytes("old-1\n"));
        old.Store.Flush();
        old.Files.AwaitPreparation(); // A roll the old owner started would otherwise meet the takeover and fence it.

        var next = Cluster.Node("b").Open(Shard, term: 2);
        old.Write("replica.cursor", "stale");
        old.Write("borrowed.sidecar", "stale");
        old.Write("events.cursor", "stale");
        old.Store.Flush();
        Assert.False(old.Files.Fenced); // The files went up, into its own directory, which nobody reads.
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
    [InlineData("leased")]
    [InlineData("sealed")]
    [InlineData("materialized")]
    [InlineData("segment-created")]
    public void A_lone_commit_during_a_takeover_is_refused_or_kept(string step)
    {
        // Nothing but a write to the live segment: until the takeover holds that segment's lease the
        // write is accepted, and must be read; after, refused.
        Cluster.Tune = tuning => tuning.MaxAppendsPerSegment = 1000;
        var old = Cluster.Node("a").Open(Shard, term: 1);
        old.Add("before");
        var b = Cluster.Node("b");
        bool? acknowledged = null;
        b.Files.TakeoverStep = reached =>
        {
            if (reached == step && acknowledged is null)
                acknowledged = old.TryAdd("during");
        };

        var next = b.Open(Shard, term: 2);

        var accepted = step is "read" or "leased";
        Assert.Equal(accepted, acknowledged);
        Assert.Equal(accepted ? ["before", "during"] : ["before"], next.Names());
    }

    [Fact]
    public void A_former_owner_cannot_change_the_manifest()
    {
        var old = Cluster.Node("a").Open(Shard, term: 1);
        old.Add("row");
        old.Files.AwaitPreparation(); // Its roll, started by that commit, would otherwise meet the takeover and fence it early.
        var next = Cluster.Node("b").Open(Shard, term: 2);
        var manifest = next.Files.Manifest;

        Assert.False(old.Files.Fenced);
        Assert.Throws<ShardStorageFencedException>(() => old.Engine.TakeSnapshot());
        Assert.True(old.Files.Fenced);

        next.Add("more");
        next.Engine.TakeSnapshot();
        Assert.Equal(manifest.Term, next.Files.Manifest.Term);
        Assert.Equal(manifest.Owner, next.Files.Manifest.Owner);
        next.Dispose();
        using var last = Cluster.Node("reader").Open(Shard, term: 3);
        Assert.Equal(["more", "row"], last.Names());
    }

    [Fact]
    public void Rolls_before_the_takeover_holds_the_manifest_are_read_and_a_write_after_it_is_refused()
    {
        // The takeover reads the manifest again once it holds the lease, so it sees every segment the
        // old owner named before; and the old owner cannot name another after.
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        var history = new History();
        history.Commit(old, "first");
        old.Files.AwaitPreparation();

        var seen = new HashSet<string>();
        b.Files.TakeoverStep = reached =>
        {
            if (reached == "read")
            {
                seen.UnionWith(old.Files.Manifest.Segments.Select(static s => s.Name));
                for (var i = 0; i < 6; i++)
                {
                    history.Commit(old, $"rolled-{i}");
                    old.Files.AwaitPreparation();
                }
            }

            if (reached == "materialized")
                history.Commit(old, "after-the-lease");
        };
        var next = b.Open(Shard, term: 2);

        Assert.DoesNotContain("after-the-lease", history.Acknowledged);
        Assert.Contains(next.Files.Manifest.Segments, s => !seen.Contains(s.Name));
        history.TakenOver = true;
        history.Commit(old, "stale");
        history.Commit(next, "new");
        AssertHistory(next, history, expectedCursor: null);
    }

    [Fact]
    public void A_truncation_that_commits_before_the_takeover_holds_the_manifest_is_seen_and_a_write_after_is_refused()
    {
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        var old = a.Open(Shard, term: 1);
        var history = new History();
        for (var i = 0; i < 9; i++)
            history.Commit(old, $"before-{i}");
        old.Files.AwaitPreparation();

        b.Files.TakeoverStep = reached =>
        {
            if (reached == "read")
            {
                Assert.NotNull(old.Engine.TakeSnapshot());
                Assert.True(old.Engine.Log.BaseLsn > 0);
            }

            if (reached == "sealed")
                history.Commit(old, "after-the-lease");
        };
        var next = b.Open(Shard, term: 2);

        Assert.True(next.Engine.Log.BaseLsn > 0);
        Assert.DoesNotContain("after-the-lease", history.Acknowledged);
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

            if (policy == FsyncPolicy.OnCommit)
                Assert.Empty(acknowledged.Except(taken));
            Assert.Empty(taken.Except(attempted));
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
    }

    [Fact]
    public void A_lower_takeover_that_meets_a_higher_ones_claim_stands_down_without_breaking_anything()
    {
        var old = Cluster.Node("a").Open(Shard, term: 1);
        old.Add("before");
        var higher = Cluster.Node("higher");
        var lower = Cluster.Node("lower");
        StaleTermException? refused = null;
        var leases = 0;
        lower.ShareFaults!.Seen = (call, _, _) =>
        {
            if (call == FileCall.Lease)
                Interlocked.Increment(ref leases);
        };
        higher.Files.TakeoverStep = reached =>
        {
            if (reached == "sealed" && refused is null)
                refused = Assert.Throws<StaleTermException>(() => lower.Open(Shard, term: 2));
        };

        using var next = higher.Open(Shard, term: 3);

        Assert.NotNull(refused);
        Assert.Equal(3, refused.LogTerm);
        Assert.Equal(0, leases); // It read the claim and touched nothing.
        Assert.Equal(["before"], next.Names());
        next.Add("after");
    }

    [Fact]
    public void Of_two_long_takeovers_the_lower_one_that_was_overtaken_finds_the_higher_term_and_stops()
    {
        // Each would break the other's leases on every try if nothing told them apart; the claim and
        // the term in the manifest do.
        var old = Cluster.Node("a").Open(Shard, term: 1);
        old.Add("before");
        var lower = Cluster.Node("lower");
        var higher = Cluster.Node("higher");
        Owner? next = null;
        var reads = 0;
        lower.Files.TakeoverStep = reached =>
        {
            if (reached == "read")
                reads++;
            if (reached == "materialized" && next is null)
            {
                next = higher.Open(Shard, term: 3); // Breaks every lease the lower one took.
                next.Add("higher");
            }
        };

        var refused = Assert.Throws<StaleTermException>(() => lower.Open(Shard, term: 2));

        // Its commit was refused, and its next read of the manifest showed term 3 before it touched anything.
        Assert.Equal(3, refused.LogTerm);
        Assert.Equal(1, reads);
        next!.Add("still-mine");
        Assert.Equal(["before", "higher", "still-mine"], next.Names());
    }

    [Fact]
    public void A_stale_takeover_that_breaks_a_newer_owners_lease_makes_it_hand_the_shard_back_and_nothing_is_lost()
    {
        // A takeover reads the manifest, and pauses; meanwhile the hub gives the shard to a later
        // term, whose owner takes it and writes. The stale one resumes and breaks the manifest's
        // lease before it reads the manifest again and stands down. The newer owner can no longer
        // change the manifest: it gives the shard back, and the next term takes everything it was
        // told it had committed.
        Cluster.Tune = tuning => tuning.MaxAppendsPerSegment = 1000; // No roll writes the manifest meanwhile.
        var history = new History();
        var first = Cluster.Node("a").Open(Shard, term: 1);
        history.Commit(first, "one");
        var stale = Cluster.Node("stale");
        Owner? newer = null;
        stale.Files.TakeoverStep = reached =>
        {
            if (reached != "read" || newer is not null)
                return;
            newer = Cluster.Node("newer").Open(Shard, term: 3);
            history.Commit(newer, "three");
        };

        var refused = Assert.Throws<StaleTermException>(() => stale.Open(Shard, term: 2));
        Assert.Equal(3, refused.LogTerm);

        // Its segment's lease is intact, so a commit still lands, and is history.
        history.Commit(newer!, "after-the-break");
        Assert.Contains("after-the-break", history.Acknowledged);

        // The first change to the manifest finds the lease gone with no one else named: hand back.
        var failure = Assert.ThrowsAny<Exception>(() => newer!.Engine.TakeSnapshot());
        Assert.IsType<ShardStorageUnavailableException>(failure, exactMatch: false);
        Assert.True(newer!.Files.HandedBack);
        Assert.False(newer.Files.Fenced);
        var unknown = Assert.Throws<CommitOutcomeUnknownException>(() => newer.Add("handed-back"));
        Assert.IsType<ShardStorageUnavailableException>(unknown.InnerException);
        history.Attempted.Add("handed-back");

        newer.Dispose();
        first.Dispose();
        using var next = Cluster.Node("next").Open(Shard, term: 4);
        Assert.Empty(history.Acknowledged.Except(next.Names()));
        Assert.DoesNotContain("handed-back", next.Names());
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

    private static Owner? TryOpen(Node node, long term)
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

    /// <summary>Every commit any owner attempted, and which were acknowledged.</summary>
    private sealed class History
    {
        private readonly Lock _lock = new();
        private Owner? _first;

        public HashSet<string> Attempted { get; } = [];

        public HashSet<string> Acknowledged { get; } = [];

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
