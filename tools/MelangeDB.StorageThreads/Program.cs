using System.Diagnostics;
using System.Globalization;
using Azure.Core;
using MelangeDB.Core;
using MelangeDB.Storage.Azure;
using MelangeDB.Storage.Azure.Tests;
using MelangeDB.StorageThreads;
using Testcontainers.Azurite;

// Road-to-0.6 phase 40: the thread-pool starvation a real Azure account showed (2026-11-30),
// reproduced on an in-memory share, an in-memory store or Azurite with the account's latency, or
// run on an account itself. See docs/road-to-0.6/plan-phase-40.md, "Measured (2026-11-30): the
// thread pool starved". Road-to-0.7 phase 41's gate runs it with --async-commit false and true:
// see docs/road-to-0.7/plan-phase-41.md, "The cost gate".
Settings settings;
try
{
    settings = Settings.Parse(args);
}
catch (ArgumentException usage)
{
    Console.Error.WriteLine(usage.Message);
    return 2;
}

if (settings.MinThreads > 0)
    ThreadPool.SetMinThreads(settings.MinThreads, settings.MinThreads);
ThreadPool.GetMinThreads(out var minWorkers, out _);

var root = Directory.CreateTempSubdirectory("melange-storage-threads-").FullName;
var loggers = new CountingLoggers();
var latency = new Latency(settings.LatencyMs, settings.TailMs, settings.TailPercent);
using var meters = new StorageMeters();
var workload = new Workload(settings, root, loggers);
AzuriteContainer? azurite = null;
Azure.Storage.Blobs.BlobContainerClient? runContainer = null;
Azure.Storage.Files.Shares.ShareDirectoryClient? runDirectory = null;
var connections = new List<Connections>();

Console.WriteLine($"melange storage threads: {settings}");
Console.WriteLine(string.Create(
    CultureInfo.InvariantCulture,
    $"  {Environment.ProcessorCount} logical processors; thread pool minimum {minWorkers}; a {settings.LatencyMs} ms sleep takes {MeasureSleep(settings.LatencyMs):F1} ms here"));

try
{
    var cluster = new ClusterOptions { FailureTimeoutMs = settings.FailureTimeoutMs };
    if (settings.Driver == "memory")
    {
        for (var node = 0; node < settings.Nodes; node++)
            workload.AddStorage(new MemoryShardStorage(latency, settings.MinAppendMs));
    }
    else if (settings.Driver == "files")
    {
        cluster.ShardStorage = ShardStorageKind.AzureFiles;
        cluster.AzureFiles.MinAppendIntervalMs = settings.MinAppendMs;
        cluster.AzureFiles.SegmentBytes = settings.SegmentBytes;
        if (settings.FilesUri is null && settings.FilesConnectionString is null)
        {
            var share = new FakeShare();
            for (var node = 0; node < settings.Nodes; node++)
            {
                var pool = new Connections(TimeSpan.FromMilliseconds(settings.ConnectMs), TimeSpan.FromMinutes(1));
                connections.Add(pool);
                workload.AddStorage(new AzureFilesShardStorage(cluster, loggers, new SlowShare(share, latency, pool)));
            }
        }
        else
        {
            // A real share, which must exist: this run works in a directory of its own and deletes it.
            if (settings.FilesConnectionString is { } connection)
                cluster.AzureFiles.ConnectionString = connection;
            else
                cluster.AzureFiles.ServiceUri = settings.FilesUri!;
            cluster.AzureFiles.Share = settings.Share;
            cluster.AzureFiles.Prefix = "m" + Guid.NewGuid().ToString("N")[..16];
            runDirectory = Cleanup.ShareDirectory(settings, cluster.AzureFiles.Prefix);
            for (var node = 0; node < settings.Nodes; node++)
                workload.AddStorage(new AzureFilesShardStorage(cluster, loggers));
        }
    }
    else
    {
        var connectionString = settings.BlobConnectionString;
        if (connectionString is null && settings.BlobUri is null)
        {
            Console.WriteLine("  starting Azurite in Docker...");
            azurite = new AzuriteBuilder("mcr.microsoft.com/azure-storage/azurite:3.38.0").Build();
            await azurite.StartAsync();
            connectionString = azurite.GetConnectionString();
        }

        cluster.ShardStorage = ShardStorageKind.AzureBlob;
        if (connectionString is not null)
            cluster.AzureBlob.ConnectionString = connectionString;
        else
            cluster.AzureBlob.ServiceUri = settings.BlobUri!;
        cluster.AzureBlob.Container = "m" + Guid.NewGuid().ToString("N")[..16];
        cluster.AzureBlob.MinAppendIntervalMs = settings.MinAppendMs;

        // On an account, this run's own container, removed when the run ends, so it leaves nothing.
        if (settings.OnAccount)
            runContainer = Cleanup.Container(settings, cluster.AzureBlob.Container);
        var policy = new SlowPolicy(latency);
        for (var node = 0; node < settings.Nodes; node++)
            workload.AddStorage(new AzureBlobShardStorage(cluster, loggers, client => client.AddPolicy(policy, HttpPipelinePosition.PerRetry)));
    }

    var opening = Stopwatch.StartNew();
    try
    {
        workload.Open();
    }
    catch (ShardStorageUnavailableException refused)
    {
        // The storage turned a shard away as it opened (a full share, a missing role): the run measures nothing.
        Console.WriteLine($"FAIL: the storage refused a shard as it opened: {refused.Message}");
        return 1;
    }
    Console.WriteLine($"  opened {settings.Shards} shards in {opening.Elapsed.TotalSeconds:F1}s");

    var started = Stopwatch.GetTimestamp();
    var calls = workload.Calls.Take();
    var appends = meters.Appends.Take();
    var staleness = workload.Staleness.Take();
    long logWrites = Requests.LogWrites, unavailable = 0, retries = 0, uploads = 0, failures = 0;
    var maxThreads = 0;
    long maxQueued = 0;

    Console.WriteLine();
    Console.WriteLine("     t   calls/s  call p50  call p99  failed  writes/s  write p99  retries  gave up  upload warn  stale p99  pool thr  queued  on pool");
    workload.Start();

    var end = started + (settings.DurationSeconds * Stopwatch.Frequency);
    var window = TimeSpan.FromSeconds(settings.WindowSeconds);
    while (Stopwatch.GetTimestamp() < end)
    {
        var windowStarted = Stopwatch.GetTimestamp();
        var windowEnd = Math.Min(end, windowStarted + (long)(window.TotalSeconds * Stopwatch.Frequency));
        while (Stopwatch.GetTimestamp() < windowEnd)
        {
            Thread.Sleep(100);
            maxThreads = Math.Max(maxThreads, ThreadPool.ThreadCount);
            maxQueued = Math.Max(maxQueued, ThreadPool.PendingWorkItemCount);
        }

        var seconds = Stopwatch.GetElapsedTime(windowStarted).TotalSeconds;
        var nowCalls = workload.Calls.Take();
        var nowAppends = meters.Appends.Take();
        var nowStaleness = workload.Staleness.Take();
        var callWindow = nowCalls.Since(calls);
        var nowLogWrites = Requests.LogWrites;
        Console.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"{Stopwatch.GetElapsedTime(started).TotalSeconds,6:F0} {callWindow.Count / seconds,9:F0} {callWindow.Percentile(50),9:F0} {callWindow.Percentile(99),9:F0} " +
            $"{workload.Failures - failures,7} {(nowLogWrites - logWrites) / seconds,9:F0} {nowAppends.Since(appends).Percentile(99),10:F0} " +
            $"{meters.Retries - retries,8} {meters.Unavailable - unavailable,8} {UploadWarnings(loggers) - uploads,12} " +
            $"{nowStaleness.Since(staleness).Percentile(99),10:F0} {ThreadPool.ThreadCount,9} {ThreadPool.PendingWorkItemCount,7} {Percent(Requests.OnPool, Requests.Total),7:F0}%"));
        calls = nowCalls;
        appends = nowAppends;
        staleness = nowStaleness;
        logWrites = nowLogWrites;
        failures = workload.Failures;
        retries = meters.Retries;
        unavailable = meters.Unavailable;
        uploads = UploadWarnings(loggers);
    }

    var elapsed = Stopwatch.GetElapsedTime(started).TotalSeconds;
    Console.WriteLine();
    Console.WriteLine("  closing every shard...");
    var watchdog = new Thread(() =>
    {
        Thread.Sleep(TimeSpan.FromMinutes(5));
        Console.WriteLine("FAIL: the shards did not close within 5 minutes.");
        Environment.Exit(3);
    }) { IsBackground = true };
    watchdog.Start();
    var closing = await workload.StopAsync();

    var all = workload.Calls.Take();
    var allAppends = meters.Appends.Take();
    var allStaleness = workload.Staleness.Take();
    Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"""

        calls        {all.Count} in {elapsed:F0}s, {all.Count / elapsed:F0}/s; p50 {all.Percentile(50):F0} ms, p99 {all.Percentile(99):F0} ms, max {all.MaxMs:F0} ms; failed {workload.Failures}
        log writes   {Requests.LogWrites} ({Requests.LogWrites / elapsed:F0}/s); driver append p50 {allAppends.Percentile(50):F0} ms, p99 {allAppends.Percentile(99):F0} ms, max {allAppends.MaxMs:F0} ms
        storage      {Requests.Total} requests, {Percent(Requests.OnPool, Requests.Total):F1}% on pool threads (log writes {Percent(Requests.LogWritesOnPool, Requests.LogWrites):F1}%); retried {meters.Retries}, gave up {meters.Unavailable}
        saved files  {UploadWarnings(loggers)} upload warnings
        replicas     {workload.Refreshes} refreshes, {workload.RefreshFailures} failed; staleness p50 {allStaleness.Percentile(50):F0} ms, p99 {allStaleness.Percentile(99):F0} ms, max {allStaleness.MaxMs:F0} ms
        thread pool  up to {maxThreads} threads, up to {maxQueued} queued items; {connections.Sum(static c => c.Made)} storage connections made
        closing      {closing.TotalSeconds:F1}s
        """));
    if (workload.FirstFailure is { } failure)
        Console.WriteLine($"  first failed call: {failure}");
    if (workload.FirstRefreshFailure is { } refreshFailure)
        Console.WriteLine($"  first failed refresh: {refreshFailure}");
    foreach (var (name, (count, first)) in loggers.Events.OrderByDescending(static e => e.Value.Count).Take(6))
        Console.WriteLine($"  logged {count} x {name}: {Shorten(first)}");

    var reasons = new List<string>();
    if (workload.Failures > 0)
        reasons.Add($"{workload.Failures} calls failed");
    if (meters.Unavailable > 0)
        reasons.Add($"{meters.Unavailable} storage requests gave up at the deadline");
    if (all.Percentile(99) > 1000)
        reasons.Add($"call p99 {all.Percentile(99):F0} ms > 1000 ms");
    if (allAppends.Percentile(99) > 500)
        reasons.Add($"append p99 {allAppends.Percentile(99):F0} ms > 500 ms");
    if (all.Count / elapsed < settings.Rate * 0.9)
        reasons.Add($"{all.Count / elapsed:F0} calls/s < 90% of {settings.Rate}");
    if (settings.Replicas && allStaleness.Percentile(99) > 5000)
        reasons.Add($"replica staleness p99 {allStaleness.Percentile(99):F0} ms > 5000 ms");
    if (closing > TimeSpan.FromSeconds(60))
        reasons.Add($"closing took {closing.TotalSeconds:F0} s");
    Console.WriteLine();
    Console.WriteLine(reasons.Count == 0 ? "PASS" : $"FAIL: {string.Join("; ", reasons)}");
    return reasons.Count == 0 ? 0 : 1;
}
finally
{
    if (azurite is not null)
        await azurite.DisposeAsync();
    try
    {
        if (runContainer is not null)
            Console.WriteLine($"  deleted the run's container {runContainer.Name}: {(await runContainer.DeleteIfExistsAsync()).Value}");
        if (runDirectory is not null)
        {
            await Cleanup.DeleteTreeAsync(runDirectory);
            Console.WriteLine($"  deleted the run's directory {runDirectory.Path} in the share");
        }
    }
    catch (Exception exception)
    {
        Console.WriteLine($"  WARNING: the run's storage was not deleted: {exception.Message}");
    }
    try
    {
        Directory.Delete(root, recursive: true);
    }
    catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
    {
    }
}

static long UploadWarnings(CountingLoggers loggers) => loggers.Count("ShardStorageUploadFailed");

static double Percent(long part, long whole) => whole == 0 ? 0 : 100.0 * part / whole;

static string Shorten(string message) => message.Length <= 200 ? message : message[..200] + "...";

static double MeasureSleep(double milliseconds)
{
    var watch = Stopwatch.StartNew();
    for (var i = 0; i < 20; i++)
        Thread.Sleep(TimeSpan.FromMilliseconds(milliseconds));
    return watch.Elapsed.TotalMilliseconds / 20;
}
