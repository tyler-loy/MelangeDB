using MelangeDB.Compat;

// The rolling-upgrade compatibility suite (road-to-0.6 phase 35). One command:
//
//   dotnet run --project tools/MelangeDB.Compat -c Release
//
// builds the current side from this repository, restores each previous release and the window's
// clients from nuget.org and npm, then runs both upgrade orders on fresh clusters and exits
// nonzero on any failed check. Options:
//
//   --previous "X;Y"     the previous releases (default: Versions.props)
//   --clients "A;B"      the client releases in the window (default: Versions.props)
//   --only <sequence>    run one sequence: hub-first, nodes-first, or a single-version control
//                        (control-previous, control-current: start on one side, restart the hub
//                        on that same side), which tells an incompatibility from a plain bug
//   --no-build           reuse what artifacts/compat already holds
string? previous = null, clients = null, only = null;
var build = true;
for (var i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "run":
            break;
        case "--previous":
            previous = args[++i];
            break;
        case "--clients":
            clients = args[++i];
            break;
        case "--only":
            only = args[++i];
            break;
        case "--no-build":
            build = false;
            break;
        default:
            Console.Error.WriteLine($"Unknown argument '{args[i]}'. See the comment at the top of tools/MelangeDB.Compat/Program.cs.");
            return 2;
    }
}

var located = Workspace.Locate(previous, clients);
Console.WriteLine($"Rolling-upgrade compatibility: current ({located.Current}) with {string.Join(" and ", located.PreviousReleases)}; clients {string.Join(", ", located.Clients)}.");
Console.WriteLine($"Artifacts and logs: {located.Artifacts}");
var report = new Report(Console.Out);
foreach (var release in located.PreviousReleases)
{
    var workspace = located.With(release);
    var suffix = located.PreviousReleases.Count > 1 ? $" ({release})" : string.Empty;
    if (build)
    {
        try
        {
            await workspace.BuildAsync(Console.Out);
        }
        catch (InvalidOperationException exception)
        {
            Console.Error.WriteLine($"The build failed: {exception.Message}");
            return 1;
        }
    }

    if (only is null or "hub-first")
    {
        await RunAsync(workspace, "hub-first" + suffix, async run =>
        {
            await run.StartAsync();
            await run.CheckpointAsync();
            await run.ReplaceHubAsync(Side.Current);
            await run.CheckpointAsync();
            await run.BackupAsync();
            await run.ReplaceNodeAsync("a", Side.Current);
            await run.CheckpointAsync();
            await run.ReplaceNodeAsync("b", Side.Current);
            await run.CheckpointAsync();
            await run.ClientWindowAsync();

            // The rollback: the previous release opens what the current one wrote.
            await run.ReplaceNodeAsync("a", Side.Previous);
            await run.CheckpointAsync();
            await run.ReplaceHubAsync(Side.Previous);
            await run.CheckpointAsync();
        });
    }

    if (only is null or "nodes-first")
    {
        await RunAsync(workspace, "nodes-first" + suffix, async run =>
        {
            await run.StartAsync();
            await run.CheckpointAsync();
            await run.ReplaceNodeAsync("a", Side.Current);
            await run.CheckpointAsync();
            await run.ReplaceNodeAsync("b", Side.Current);
            await run.CheckpointAsync();
            await run.BackupAsync();
            await run.ReplaceHubAsync(Side.Current);
            await run.CheckpointAsync();
        });
    }

    foreach (var side in new[] { Side.Previous, Side.Current })
    {
        var control = side == Side.Current ? "control-current" : "control-previous";
        if (only != control)
            continue;
        await RunAsync(workspace, control + suffix, async run =>
        {
            await run.StartAsync(side);
            await run.CheckpointAsync();
            await run.ReplaceHubAsync(side);
            await run.CheckpointAsync();
        });
    }
}

var summary = report.Markdown(located);
await File.WriteAllTextAsync(Path.Combine(located.Artifacts, "report.md"), summary);
if (Environment.GetEnvironmentVariable("GITHUB_STEP_SUMMARY") is { Length: > 0 } stepSummary)
    await File.AppendAllTextAsync(stepSummary, summary);
Console.WriteLine();
Console.WriteLine(summary);
return report.Failures == 0 ? 0 : 1;

async Task RunAsync(Workspace workspace, string name, Func<UpgradeRun, Task> sequence)
{
    report.Scenario = name;
    var archives = new List<TakenArchive>();
    var run = new UpgradeRun(workspace, report, name);
    try
    {
        await sequence(run);
    }
    catch (Exception exception)
    {
        // Whatever stopped the sequence is a failure of the run, never a crash that skips the
        // archives, the summary and the exit code.
        report.Fail("the sequence could not continue", exception is InvalidOperationException or TimeoutException ? exception.Message : exception.ToString());
    }
    finally
    {
        archives.AddRange(run.Archives);
        await run.DisposeAsync();
    }

    report.Scenario = $"{name} archives";
    foreach (var archive in archives)
        await ArchiveChecks.VerifyAsync(workspace, report, archive, Path.Combine(UpgradeRun.DirectoryFor(workspace, name), Path.GetFileNameWithoutExtension(archive.Path)));
}
