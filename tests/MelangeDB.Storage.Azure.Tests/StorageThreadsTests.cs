using Xunit;

namespace MelangeDB.Storage.Azure.Tests;

/// <summary>
/// Road-to-0.6 phase 40, measured on a real account on 2026-11-30: the driver's blocking requests on
/// the .NET thread pool starved it under load. No request of the blob driver's own work may run on a
/// pool thread: saved files' uploads, segment preparations and seals, replicas' refreshes and the
/// helpers of ranged downloads run on the storage's own threads. The Azure Files driver's twin is
/// <see cref="FilesStorageThreadsTests"/>.
/// </summary>
[Collection(AzuriteCollection.Name)]
public sealed class StorageThreadsTests(AzuriteFixture azurite) : IDisposable
{
    private const ulong Shard = 1;
    private const string Storage = "Azure Blob";
    private AzureCluster? _cluster;

    private AzureCluster Cluster => _cluster ??= new AzureCluster(azurite)
    {
        Tune = tuning =>
        {
            tuning.MaxAppendsPerSegment = 4;
            tuning.FileUploadInterval = TimeSpan.FromMilliseconds(50);
        },
    };

    public void Dispose() => _cluster?.Dispose();

    /// <summary>
    /// What the driver does on the thread that calls it, because that caller asked for it and waits
    /// for it: the commit log's shipping (<c>IShardLogShipper.Ship</c>, its appends to the live
    /// segment), a snapshot's publication and the truncation after it, and the manifest writes those
    /// make. Everything else the driver does on its own threads.
    /// </summary>
    private static bool IsCallersOwnWork(StorageThreadsRecorder.Request request) =>
        (request.Kind == nameof(StorageCall.Append) && request.Path.Contains("/log/", StringComparison.Ordinal))
        || request.Path.Contains("/snapshot/", StringComparison.Ordinal)
        || request.Path.EndsWith("/manifest.json", StringComparison.Ordinal)
        || (request.Kind == nameof(StorageCall.Delete) && request.Path.Contains("/log/", StringComparison.Ordinal));

    [Fact]
    public void No_request_of_the_drivers_own_work_runs_on_a_thread_pool_thread()
    {
        var recorder = new StorageThreadsRecorder();
        var a = Cluster.Node("a");
        var b = Cluster.Node("b");
        foreach (var node in new[] { a, b })
        {
            node.Faults!.Seen = (call, request) => recorder.Record(call.ToString(), request.Uri.Path);
            node.Azure.Blobs.RangeBytes = 1024; // Every download of more than this is fanned out.
        }

        var timeout = TimeSpan.FromSeconds(10 * AzureCluster.TimeScale);
        StorageThreadsRecorder.OnCallerThread(() =>
        {
            recorder.Phase = "open";
            var owner = a.Open(Shard, term: 1);

            // Commits, saved files, segment rolls and seals, and snapshots with their truncations.
            recorder.Phase = "commits";
            for (var i = 0; i < 40; i++)
            {
                owner.Add(Name(i));
                owner.Write("cursors/c.cursor", $"{i}");
                if (i % 10 == 9)
                    owner.Engine.TakeSnapshot();
            }

            Assert.True(recorder.WaitFor(r => r.Phase == "commits" && r.Path.Contains("/state/", StringComparison.Ordinal), timeout), "No saved file was uploaded.");
            Assert.True(recorder.WaitFor(r => r.Phase == "commits" && r.Kind == nameof(StorageCall.Seal), timeout), "No segment was sealed.");
            Assert.True(owner.Azure.AwaitPreparation(timeout), "A segment preparation did not finish.");

            // A replica's refreshes, as a shard node starts them.
            recorder.Phase = "replica";
            using var mirror = b.Storage.Follow(Shard, b.ShardDataPath)!;
            Assert.True(mirror.RefreshAsync().Wait(timeout) && mirror.HeadLsn > 0, "The replica did not refresh.");

            // Every shard's published file, read side by side.
            recorder.Phase = "published";
            Assert.NotEmpty(b.Storage.ReadPublishedFiles("log/melange.epoch"));

            // A takeover downloads the shard in ranges.
            recorder.Phase = "takeover";
            var taker = b.Open(Shard, term: 2);
            Assert.Equal(40, taker.Names().Count);
            recorder.Phase = "";
        });

        foreach (var node in new[] { a, b })
            node.Faults!.Seen = null;
        var requests = recorder.Requests.Where(static r => r.Phase.Length > 0).ToList();

        // The rule: nothing on the pool.
        Assert.Empty(requests.Where(static r => r.OnPool).Select(static r => r.ToString()));

        // Uploads, preparations and seals ran on the storage's threads, never the caller's.
        var commits = requests.Where(static r => r.Phase == "commits").ToList();
        Assert.Contains(commits, static r => r.Path.Contains("/state/", StringComparison.Ordinal) && r.OnStorageThread(Storage));
        Assert.Contains(commits, static r => r.Kind == nameof(StorageCall.Create) && r.Path.Contains("/log/", StringComparison.Ordinal) && r.OnStorageThread(Storage));
        Assert.Contains(commits, static r => r.Kind == nameof(StorageCall.Seal) && r.OnStorageThread(Storage));
        Assert.Empty(commits.Where(static r => r.OnCaller && !IsCallersOwnWork(r)).Select(static r => r.ToString()));

        // A refresh made every one of its requests on the storage's threads (as did the owner's
        // uploads meanwhile): the caller only waited.
        var refresh = requests.Where(static r => r.Phase == "replica").ToList();
        Assert.NotEmpty(refresh);
        Assert.All(refresh, static r => Assert.True(r.OnStorageThread(Storage), r.ToString()));
    }

    /// <summary>A name long enough that a snapshot of 40 rows is downloaded in many ranges.</summary>
    private static string Name(int i) => $"{i:D4}-{new string('x', 200)}";
}
