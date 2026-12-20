using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>The storage suite over Azure Files: each node a working directory of its own.</summary>
public sealed class AzureFilesStorageSuiteTests : StorageSuite, IDisposable
{
    private FilesCluster? _cluster;

    private FilesCluster Cluster => _cluster ??= new FilesCluster
    {
        // Rolls well inside each test.
        Tune = tuning => tuning.MaxAppendsPerSegment = 3,
    };

    internal override Node NewNode(string name) => Cluster.Node(name);

    /// <summary>
    /// What a writer that died part way through leaves in a segment of a fixed size: the later pieces
    /// of a record larger than one write, which are written first, and before them a frame header still
    /// all zeros. Written under the dead owner's lease, as it would have.
    /// </summary>
    internal override void Tear(Owner last, ulong shard)
    {
        var share = new ShardShare(Cluster.Backing, TimeSpan.FromSeconds(30), NullLogger.Instance);
        var live = last.Files.Manifest.Segments[^1];
        var end = share.TryReadSegment(live.Name, 0, live.Size!.Value, Path.Combine(Cluster.Root, "tear"), 1 << 20)!.Value;
        var pieces = new byte[64];
        Array.Fill(pieces, (byte)0x5A);
        Cluster.Backing.Write(live.Name, end + 16, pieces, last.Files.LeaseId, TestContext.Current.CancellationToken);
    }

    internal override int Segments(Owner owner) => owner.Files.Manifest.Segments.Count;

    [Fact]
    public async Task Every_node_of_one_place_reads_one_identity_and_another_place_another()
    {
        var nodes = Enumerable.Range(0, 6).Select(i => NewNode($"n{i}")).ToList();
        using var other = new FilesCluster(); // Another share, or another directory of one.
        Cluster.Prefix = "elsewhere";
        using var prefixed = NewNode("prefixed"); // The same share, under a prefix.
        Cluster.Prefix = "";
        try
        {
            using var start = new ManualResetEventSlim();
            var reads = nodes
                .Select(node => Task.Factory.StartNew(
                    () =>
                    {
                        start.Wait();
                        return node.Storage.ReadIdentity()!;
                    },
                    TestContext.Current.CancellationToken,
                    TaskCreationOptions.LongRunning,
                    TaskScheduler.Default))
                .ToList();
            start.Set(); // Racing to create it.
            var identities = await Task.WhenAll(reads);

            var identity = Assert.Single(identities.Distinct());
            Assert.Equal(identity, nodes[0].Storage.ReadIdentity());
            Assert.NotEqual(identity, other.Node("a").Storage.ReadIdentity());
            Assert.NotEqual(identity, prefixed.Storage.ReadIdentity());
            Assert.Empty(nodes[0].Storage.ListShards());
        }
        finally
        {
            nodes.ForEach(static n => n.Dispose());
        }
    }

    [Fact]
    public void An_originator_is_reserved_by_one_shard_and_stays_reserved()
    {
        using var a = NewNode("a");
        using var b = NewNode("b");

        Assert.Null(a.Storage.ReserveOriginator(1, 5));
        Assert.Null(b.Storage.ReserveOriginator(1, 5));
        Assert.Equal(1UL, b.Storage.ReserveOriginator(2, 5));
        Assert.Null(b.Storage.ReserveOriginator(2, 6));

        a.Open(1, term: 1).Dispose();
        Assert.True(a.Storage.Delete(1, 1));
        Assert.Equal(1UL, b.Storage.ReserveOriginator(3, 5));
    }

    [Fact]
    public async Task Of_many_shards_reserving_one_originator_at_once_exactly_one_gets_it()
    {
        var nodes = Enumerable.Range(0, 4).Select(i => NewNode($"n{i}")).ToList();
        try
        {
            for (ushort originator = 1; originator <= 5; originator++)
            {
                using var start = new ManualResetEventSlim();
                var claims = Enumerable.Range(0, 8)
                    .Select(i => Task.Factory.StartNew(
                        () =>
                        {
                            start.Wait();
                            return (Shard: (ulong)(100 + i), Holder: nodes[i % nodes.Count].Storage.ReserveOriginator((ulong)(100 + i), originator));
                        },
                        TestContext.Current.CancellationToken,
                        TaskCreationOptions.LongRunning,
                        TaskScheduler.Default))
                    .ToList();
                start.Set();
                var results = await Task.WhenAll(claims);

                var winner = Assert.Single(results, static r => r.Holder is null).Shard;
                Assert.All(results.Where(r => r.Shard != winner), r => Assert.Equal(winner, r.Holder));
            }
        }
        finally
        {
            nodes.ForEach(static n => n.Dispose());
        }
    }

    public void Dispose() => _cluster?.Dispose();
}
