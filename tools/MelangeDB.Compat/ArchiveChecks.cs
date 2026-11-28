using System.Diagnostics;
using System.Globalization;

namespace MelangeDB.Compat;

/// <summary>
/// A backup taken mid-upgrade must be readable by either version: both CLIs verify it and restore
/// it with <c>--check</c>, and the version that did not take it boots a cluster over its restore
/// and finds every row and every originator where the archive left them.
/// </summary>
internal static class ArchiveChecks
{
    public static async Task VerifyAsync(Workspace workspace, Report report, TakenArchive archive, string directory)
    {
        report.Section($"the archive from {archive.Label}");
        foreach (var side in new[] { Side.Previous, Side.Current })
        {
            var name = side == Side.Current ? $"current({workspace.Current})" : workspace.Previous;
            var (code, output) = await CliAsync(workspace, side, "backup", "verify", archive.Path).ConfigureAwait(false);
            report.Check(code == 0, $"the {name} CLI verifies it (melange backup verify)", output);
            (code, output) = await CliAsync(workspace, side, "restore", archive.Path, "-o", Path.Combine(directory, $"check-{side}"), "--check").ConfigureAwait(false);
            report.Check(code == 0, $"the {name} CLI restores it and the restore passes --check", output);
        }

        await BootAsync(workspace, report, archive, directory, archive.TakenBy == Side.Current ? Side.Previous : Side.Current).ConfigureAwait(false);
    }

    private static async Task BootAsync(Workspace workspace, Report report, TakenArchive archive, string directory, Side side)
    {
        var name = side == Side.Current ? $"current({workspace.Current})" : workspace.Previous;
        var restored = Path.Combine(directory, $"boot-{side}", "restored");
        var (code, output) = await CliAsync(workspace, side, "restore", archive.Path, "-o", restored).ConfigureAwait(false);
        if (!report.Check(code == 0, $"the {name} CLI restores it for a boot", output))
            return;

        // The restore's layout onto the hosts': the hub's log at {root}/hub/log, shards at {root}/shards.
        var root = Path.Combine(directory, $"boot-{side}", "root");
        Directory.CreateDirectory(Path.Combine(root, "hub"));
        Directory.Move(Path.Combine(restored, "hub"), Path.Combine(root, "hub", "log"));
        Directory.Move(Path.Combine(restored, "shards"), Path.Combine(root, "shards"));

        var logs = Path.Combine(directory, $"boot-{side}", "logs");
        await using var cluster = new CompatCluster(workspace, Path.Combine(root), logs, ["a"]);
        var agents = new List<ClientAgent>();
        try
        {
            await cluster.StartHubAsync(side).ConfigureAwait(false);
            await cluster.StartNodeAsync("a", side).ConfigureAwait(false);
            var clock = Stopwatch.StartNew();
            while (!(await cluster.StateAsync().ConfigureAwait(false)).Nodes.GetValueOrDefault("a"))
            {
                if (clock.Elapsed > Waits.Seconds(45))
                    throw new TimeoutException("the restored cluster's node did not register");
                await Task.Delay(250).ConfigureAwait(false);
            }

            var shards = new[] { await cluster.EnsureBlockAsync(0, 0).ConfigureAwait(false), await cluster.EnsureBlockAsync(1, 0).ConfigureAwait(false) };
            var kind = new ClientKind("csharp", side == Side.Current ? null : workspace.Previous);
            foreach (var shard in shards)
            {
                var agent = await ClientAgent.StartAsync(workspace, kind, $"restored-{shard}", logs).ConfigureAwait(false);
                agents.Add(agent);
                await agent.ConnectAsync(cluster.GatewayUrl, $"restored-{shard}", reconnect: true).ConfigureAwait(false);
                await UntilOkAsync(agent, "SetPlayerShard", ClientAgent.U(shard)).ConfigureAwait(false);
                await agent.SubscribeAsync("notes", "SELECT * FROM Note").ConfigureAwait(false);
                if (shard == shards[0])
                    await agent.SubscribeAsync("items", "SELECT * FROM ItemDef").ConfigureAwait(false);

                var expected = archive.Notes.GetValueOrDefault(shard);
                var originator = archive.Originators[shard];
                var rows = (await agent.RowsAsync("notes").ConfigureAwait(false)).Rows;
                var ids = rows.Select(static r => ulong.Parse(r["Id"]!, CultureInfo.InvariantCulture)).ToHashSet();
                report.Check(rows.Count == expected, $"booted on {name}: shard {shard} has its {expected} notes", $"found {rows.Count}");
                report.Check(ids.All(id => (int)(id >> 47) == originator), $"booted on {name}: shard {shard}'s ids keep originator {originator}");

                // A new insert on the restored shard mints under the same originator, past every old id.
                var write = await UntilOkAsync(agent, "WriteNote", ClientAgent.U(UpgradeRun.Chunk(shard == shards[0] ? UpgradeRun.HomeX0 : UpgradeRun.HomeX1, 4)), ClientAgent.S($"restored-{shard}")).ConfigureAwait(false);
                if (report.Check(write["ok"]?.GetValue<bool>() == true, $"booted on {name}: shard {shard} takes a write", ClientAgent.Describe(write)))
                {
                    var fresh = Stopwatch.StartNew();
                    List<ulong> added = [];
                    while (fresh.Elapsed < Waits.Seconds(30))
                    {
                        added = [.. (await agent.RowsAsync("notes").ConfigureAwait(false)).Rows.Select(static r => ulong.Parse(r["Id"]!, CultureInfo.InvariantCulture)).Where(id => !ids.Contains(id))];
                        if (added.Count > 0)
                            break;
                        await Task.Delay(250).ConfigureAwait(false);
                    }

                    report.Check(added.Count == 1 && (int)(added[0] >> 47) == originator,
                        $"booted on {name}: shard {shard}'s next AutoInc id is new and under originator {originator}",
                        $"new ids: {string.Join(", ", added.Select(static id => $"{id} (o{id >> 47})"))}");
                }
            }

            var items = (await agents[0].RowsAsync("items").ConfigureAwait(false)).Rows.Count;
            report.Check(items == archive.ItemCount, $"booted on {name}: the hub has its {archive.ItemCount} Replicated rows", $"found {items}");
        }
        catch (Exception exception) when (exception is InvalidOperationException or TimeoutException or HttpRequestException or IOException)
        {
            report.Fail($"booting {name} over the restored archive", exception.Message);
        }
        finally
        {
            foreach (var agent in agents)
                await agent.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static async Task<System.Text.Json.Nodes.JsonObject> UntilOkAsync(ClientAgent agent, string reducer, params System.Text.Json.Nodes.JsonObject[] args)
    {
        var clock = Stopwatch.StartNew();
        while (true)
        {
            var answer = await agent.CallAsync(reducer, args).ConfigureAwait(false);
            if (answer["ok"]?.GetValue<bool>() == true || clock.Elapsed > Waits.Seconds(45))
                return answer;
            await Task.Delay(300).ConfigureAwait(false);
        }
    }

    private static async Task<(int Code, string Output)> CliAsync(Workspace workspace, Side side, params string[] arguments)
    {
        var (file, prefix) = workspace.Cli(side == Side.Current);
        var info = new ProcessStartInfo(file)
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        foreach (var argument in prefix.Concat(arguments))
            info.ArgumentList.Add(argument);
        using var process = Process.Start(info)!;
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync().ConfigureAwait(false);
        var output = (await stdout.ConfigureAwait(false) + await stderr.ConfigureAwait(false)).Trim();
        return (process.ExitCode, string.Join(Environment.NewLine, output.Split('\n').TakeLast(15)));
    }
}
