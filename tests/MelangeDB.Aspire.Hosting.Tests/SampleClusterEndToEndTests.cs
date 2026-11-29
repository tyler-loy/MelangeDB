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

        // A fresh data folder per run: kept data from an earlier run would hold earlier players.
        var data = Directory.CreateTempSubdirectory("melange-aspire-").FullName;
        var appHost = await DistributedApplicationTestingBuilder.CreateAsync<Projects.MelangeDB_Sample_AppHost>(
            [$"--Sample:DataPath={data}"], ct);
        // MELANGE_TEST_LOG=<file>: every resource's console output, and the AppHost's own log, go
        // there (the nightly job keeps it when the test fails).
        if (Environment.GetEnvironmentVariable("MELANGE_TEST_LOG") is { Length: > 0 } log)
            appHost.Services.AddLogging(logging => logging.AddProvider(new FileLoggerProvider(log)));
        await using var app = await appHost.BuildAsync(ct);
        await app.StartAsync(ct);

        // Healthy means more than started: a shard node's melange-shard check is unhealthy until
        // it has registered with the hub over the node link.
        foreach (var resource in new[] { "hub", "shard-a", "shard-b" })
            await app.ResourceNotifications.WaitForResourceHealthyAsync(resource, ct);

        var gateway = new UriBuilder(app.GetEndpoint("hub", "http")) { Scheme = "ws", Path = "/gateway" }.Uri;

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
