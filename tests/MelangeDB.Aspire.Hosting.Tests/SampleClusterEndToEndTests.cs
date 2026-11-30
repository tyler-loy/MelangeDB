using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Aspire.Hosting;
using Aspire.Hosting.Testing;
using MelangeDB.Client;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace MelangeDB.Aspire.Hosting.Tests;

/// <summary>
/// The sample AppHost, started for real: a Postgres container and three node processes. Category
/// <c>EndToEnd</c> keeps it out of the pull-request test job; it runs nightly beside the
/// compatibility suite and before a release publishes (.github/workflows/compat.yml). It needs
/// Docker, and fails rather than skips without it.
/// </summary>
public class SampleClusterEndToEndTests
{
    private static readonly TimeSpan Budget = TimeSpan.FromMinutes(5);

    [Fact]
    [Trait("Category", "EndToEnd")]
    public async Task The_sample_cluster_serves_a_reducer_on_each_shard_node_and_replicates_the_hubs_notices_to_both()
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(Budget);
        var ct = timeout.Token;

        var (app, data) = await StartAsync([], ct);
        await using var _ = app;
        var gateway = Gateway(app);

        // A notice written on the hub, through the gateway (PostNotice touches only a Replicated table).
        var notice = $"notice-{Guid.NewGuid():N}";
        await using (var board = await ConnectAsync(gateway, "notice-board", ct))
            await board.CallReducerAsync("PostNotice", [1u, notice], ct);

        // One player per block until both shard nodes have served one. Which node a new shard
        // lands on is placement's choice (the node owning fewest, after the gateway has also
        // opened the blocks a player borders), so the test tries blocks in two rows, three apart,
        // until it has seen both nodes rather than predicting the order.
        var servedBy = new Dictionary<string, string>();
        for (var i = 0; i < 8 && servedBy.Count < 2; i++)
        {
            var (blockX, blockY) = (3 * (i / 2), -(i % 2));
            var name = $"explorer-{i}";
            await using var player = await ConnectAsync(gateway, name, ct);
            await player.CallReducerAsync("Spawn", [blockX, blockY], ct);
            var chunk = ChunkId((blockX * 4) + 1, (blockY * 4) + 1);
            var explorers = await player.SubscribeAsync(
                "SELECT * FROM Explorer WHERE ChunkId = :c",
                new Dictionary<string, object?> { ["c"] = chunk },
                ct);

            // Step is a shard reducer: the gateway routes it to the node owning this block. It
            // records that node, and the newest notice in that node's Replicated copy. Step again
            // until the copy has the hub's notice; replication is asynchronous.
            var row = await StepUntilAsync(player, explorers, name, chunk, notice, ct);
            servedBy.TryAdd((string)row.Columns["LastNode"]!, name);
            TestContext.Current.TestOutputHelper?.WriteLine($"{name}: block ({blockX}, {blockY}) served by {row.Columns["LastNode"]}");
        }

        Assert.Equal(["shard-a", "shard-b"], servedBy.Keys.Order());

        // The hub's Global Home rows reach Postgres through WithPostgres's connection string.
        var connectionString = await app.GetConnectionStringAsync("melange", ct);
        await using var postgres = new NpgsqlConnection(connectionString);
        await postgres.OpenAsync(ct);
        long homes = 0;
        while (homes < servedBy.Count)
        {
            await using var count = new NpgsqlCommand("SELECT COUNT(*) FROM \"melange\".\"Home\"", postgres);
            try
            {
                homes = (long)(await count.ExecuteScalarAsync(ct))!;
            }
            catch (PostgresException missing) when (missing.SqlState == PostgresErrorCodes.UndefinedTable)
            {
                // The applier has not created the table yet.
            }

            if (homes < servedBy.Count)
                await Task.Delay(250, ct);
        }

        await StopAsync(app, data, ct);
    }

    /// <summary>
    /// The sample with its shards in Azure Blob Storage, on the Azurite emulator the AppHost runs
    /// (<c>Sample:ShardStorage=AzureBlob</c>), and a shard node killed under load: every step a
    /// client was told had committed is still there after its shard moved to the other node. Each
    /// player's <c>Steps</c> counts its committed steps, so it is at least the acknowledged count
    /// (nothing acknowledged lost) and at most the attempted one (a call whose answer was lost may
    /// still have committed).
    /// </summary>
    [Fact]
    [Trait("Category", "EndToEnd")]
    public async Task On_azure_blob_storage_a_shard_node_killed_under_load_loses_no_acknowledged_step()
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(Budget);
        var ct = timeout.Token;
        var output = TestContext.Current.TestOutputHelper;

        var (app, data) = await StartAsync(["--Sample:ShardStorage=AzureBlob"], ct);
        await using var _ = app;
        var gateway = Gateway(app);

        // One player per block until both shard nodes serve some, as the test above places them.
        var walkers = new List<Walker>();
        var nodes = new HashSet<string>();
        for (var i = 0; i < 8 && (nodes.Count < 2 || walkers.Count < 4); i++)
        {
            var (blockX, blockY) = (3 * (i / 2), -(i % 2));
            var name = $"walker-{i}";
            var chunk = ChunkId((blockX * 4) + 1, (blockY * 4) + 1);
            await using (var player = await ConnectAsync(gateway, name, ct))
            {
                await player.CallReducerAsync("Spawn", [blockX, blockY], ct);
                var explorers = await player.SubscribeAsync(
                    "SELECT * FROM Explorer WHERE ChunkId = :c", new Dictionary<string, object?> { ["c"] = chunk }, ct);
                var row = await StepUntilAsync(player, explorers, name, chunk, notice: "", ct);
                var node = (string)row.Columns["LastNode"]!;
                nodes.Add(node);
                walkers.Add(new Walker(name, chunk, node, acked: (int)row.Columns["Steps"]!));
                output?.WriteLine($"{name}: block ({blockX}, {blockY}) on {node}");
            }
        }

        Assert.Equal(["shard-a", "shard-b"], nodes.Order());

        // Load: every player steps as fast as its answers come back, through the gateway.
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var load = walkers.Select(w => WalkAsync(gateway, w, stop.Token)).ToList();
        await Task.Delay(TimeSpan.FromSeconds(3), ct);

        // Kill shard-a's process outright: no shutdown, no handoff. Its shards' warm replicas are on
        // shard-b, which the hub promotes once shard-a misses Cluster:FailureTimeoutMs.
        var victim = await app.ResourceNotifications.WaitForResourceAsync(
            "shard-a", e => e.Snapshot.Properties.Any(static p => p.Name == "executable.pid" && p.Value is not null), ct);
        var pid = Convert.ToInt32(victim.Snapshot.Properties.Single(static p => p.Name == "executable.pid").Value, CultureInfo.InvariantCulture);
        using (var process = Process.GetProcessById(pid))
        {
            process.Kill(entireProcessTree: true);
            await process.WaitForExitAsync(ct);
        }

        var killedAt = DateTimeOffset.UtcNow;
        output?.WriteLine($"killed shard-a (pid {pid}) at {killedAt:O}");

        // Every player whose shard was on shard-a commits again, in a call started after shard-a
        // was gone, which means on shard-b.
        foreach (var walker in walkers.Where(static w => w.Node == "shard-a"))
        {
            while (walker.LastAckStarted <= killedAt)
            {
                Assert.True(load.All(static t => !t.IsCompleted), "a walker stopped");
                await Task.Delay(250, ct);
            }

            output?.WriteLine($"{walker.Name}: served again {(walker.LastAckStarted - killedAt).TotalSeconds:F1} s after the kill");
        }

        await Task.Delay(TimeSpan.FromSeconds(2), ct);
        await stop.CancelAsync();
        await Task.WhenAll(load);

        foreach (var walker in walkers)
        {
            await using var player = await ConnectAsync(gateway, walker.Name, ct);
            var explorers = await player.SubscribeAsync(
                "SELECT * FROM Explorer WHERE ChunkId = :c", new Dictionary<string, object?> { ["c"] = walker.Chunk }, ct);
            MelangeRow? row;
            while ((row = explorers.Rows.FirstOrDefault(r => (string?)r.Columns["Name"] == walker.Name)) is null)
                await Task.Delay(100, ct);

            var steps = (int)row.Columns["Steps"]!;
            output?.WriteLine(
                $"{walker.Name}: {steps} steps, {walker.Acked} acknowledged, {walker.Attempted} attempted, last on {row.Columns["LastNode"]}");
            Assert.True(steps >= walker.Acked, $"{walker.Name} lost acknowledged steps: {steps} stored, {walker.Acked} acknowledged");
            Assert.True(steps <= walker.Attempted, $"{walker.Name} has {steps} steps but only {walker.Attempted} were attempted");
            Assert.Equal("shard-b", row.Columns["LastNode"]);
        }

        Assert.Contains(walkers, static w => w.Node == "shard-a" && w.Acked > 0);
        await StopAsync(app, data, ct);
    }

    /// <summary>Steps <paramref name="walker"/> until <paramref name="stop"/>, reconnecting after any failure.</summary>
    private static async Task WalkAsync(Uri gateway, Walker walker, CancellationToken stop)
    {
        MelangeClient? client = null;
        try
        {
            while (!stop.IsCancellationRequested)
            {
                walker.Attempted++;
                try
                {
                    client ??= await ConnectAsync(gateway, walker.Name, stop);
                    var started = DateTimeOffset.UtcNow;
                    using var call = CancellationTokenSource.CreateLinkedTokenSource(stop);
                    call.CancelAfter(TimeSpan.FromSeconds(10));
                    await client.CallReducerAsync("Step", [walker.Name, walker.Chunk], call.Token);
                    walker.Acked++;
                    walker.LastAckStarted = started;
                }
                catch (Exception) when (!stop.IsCancellationRequested)
                {
                    // Unknown outcome: counted as attempted only. A fresh connection, after a pause.
                    if (client is not null)
                        await client.DisposeAsync();
                    client = null;
                    await Task.Delay(250, stop);
                }
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
        }
        finally
        {
            if (client is not null)
                await client.DisposeAsync();
        }
    }

    /// <summary>One player under load. Written by its walk only; read once the walk has stopped, or for <see cref="LastAckStarted"/>.</summary>
    private sealed class Walker(string name, uint chunk, string node, int acked)
    {
        public string Name => name;

        public uint Chunk => chunk;

        /// <summary>The shard node that served the player before the kill.</summary>
        public string Node => node;

        public int Acked { get; set; } = acked;

        public int Attempted { get; set; } = acked;

        /// <summary>When the newest acknowledged call was sent.</summary>
        public DateTimeOffset LastAckStarted
        {
            get => new(Interlocked.Read(ref _lastAckTicks), TimeSpan.Zero);
            set => Interlocked.Exchange(ref _lastAckTicks, value.UtcTicks);
        }

        private long _lastAckTicks = DateTimeOffset.MinValue.UtcTicks;
    }

    /// <summary>Starts the sample AppHost in a fresh data folder and waits for every node to be healthy.</summary>
    private static async Task<(DistributedApplication App, string Data)> StartAsync(string[] args, CancellationToken ct)
    {
        // A fresh data folder per run: kept data from an earlier run would hold earlier players.
        var data = Directory.CreateTempSubdirectory("melange-aspire-").FullName;
        var appHost = await DistributedApplicationTestingBuilder.CreateAsync<Projects.MelangeDB_Sample_AppHost>(
            [$"--Sample:DataPath={data}", .. args], ct);
        // MELANGE_TEST_LOG=<file>: every resource's console output, and the AppHost's own log, go
        // there (the nightly job keeps it when the test fails).
        if (Environment.GetEnvironmentVariable("MELANGE_TEST_LOG") is { Length: > 0 } log)
            appHost.Services.AddLogging(logging => logging.AddProvider(new FileLoggerProvider(log)));
        var app = await appHost.BuildAsync(ct);
        await app.StartAsync(ct);

        // Healthy means more than started: a shard node's melange-shard check is unhealthy until
        // it has registered with the hub over the node link.
        foreach (var resource in new[] { "hub", "shard-a", "shard-b" })
            await app.ResourceNotifications.WaitForResourceHealthyAsync(resource, ct);
        return (app, data);
    }

    private static Uri Gateway(DistributedApplication app) =>
        new UriBuilder(app.GetEndpoint("hub", "http")) { Scheme = "ws", Path = "/gateway" }.Uri;

    private static async Task StopAsync(DistributedApplication app, string data, CancellationToken ct)
    {
        await app.StopAsync(ct);
        try
        {
            Directory.Delete(data, recursive: true);
        }
        catch (IOException)
        {
            // A node process may still be letting go of a file; the folder is in temp.
        }
    }

    private static async Task<MelangeRow> StepUntilAsync(
        MelangeClient player, MelangeSubscription explorers, string name, uint chunk, string notice, CancellationToken ct)
    {
        while (true)
        {
            await player.CallReducerAsync("Step", [name, chunk], ct);
            if (explorers.Rows.FirstOrDefault(r => (string?)r.Columns["Name"] == name) is { } row
                && (string?)row.Columns["LastNotice"] == notice)
            {
                return row;
            }

            await Task.Delay(200, ct);
        }
    }

    private static async Task<MelangeClient> ConnectAsync(Uri gateway, string subject, CancellationToken ct)
    {
        var client = new MelangeClient(new MelangeClientOptions { Uri = gateway, Token = MintDevToken(subject) });
        await client.ConnectAsync(ct);
        return client;
    }

    /// <summary>The sample host's chunk encoding (World.ChunkId).</summary>
    private static uint ChunkId(int cx, int cy) => (uint)((cx << 16) | (ushort)cy);

    /// <summary>An HS256 token against the samples' development issuer, as MelangeDB.Sample.Client mints one.</summary>
    private static string MintDevToken(string subject)
    {
        const string issuer = "melange-sample-dev";
        const string signingKey = "melange-sample-dev-signing-key-not-for-production";
        var now = DateTimeOffset.UtcNow;
        var header = Base64Url(JsonSerializer.SerializeToUtf8Bytes(new { alg = "HS256", typ = "JWT" }));
        var payload = Base64Url(JsonSerializer.SerializeToUtf8Bytes(new
        {
            iss = issuer,
            sub = subject,
            iat = now.ToUnixTimeSeconds(),
            exp = now.AddHours(1).ToUnixTimeSeconds(),
        }));
        var signature = Base64Url(HMACSHA256.HashData(
            Encoding.UTF8.GetBytes(signingKey),
            Encoding.ASCII.GetBytes($"{header}.{payload}")));
        return $"{header}.{payload}.{signature}";

        static string Base64Url(byte[] bytes) =>
            Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }
}
