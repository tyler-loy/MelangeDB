using MelangeDB.Cli;
using MelangeDB.Core;

// The `melange` umbrella command. Its verbs:
//
//   melange schema path/to/Module.dll [-o melange-schema.json]
//   melange generate --lang cs melange-schema.json -o ./Generated
//   melange schema http://localhost:5310 [-o melange-schema.json]
//   melange backup ./data/log [-o world.mbak]
//   melange backup https://game.example.com --token <jwt> [-o world.mbak]
//   melange backup verify world.mbak
//   melange restore world.mbak -o ./data/log [--at-lsn 41200] [--check]
//   melange clone world.mbak -o ./staging/log
//   melange mcp https://game.example.com --token <jwt>
//   melange inspect log ./data/log [--from 41000 --to 41200] [--reducer Attack] [--json]
//   melange inspect record world.mbak --at-lsn 41207
//   melange shards push ./data/shards --azure-blob https://<account>.blob.core.windows.net --container world
//   melange shards pull --azure-blob env:MELANGE_BLOBS --container world -o ./data/shards
//
// `schema` writes a module's client-visible schema manifest for the client binding generator;
// its URL form fetches from a running server's schema endpoint. `generate` turns that manifest into
// client bindings without a compiler: `--lang cs` writes exactly what the Roslyn generator emits. `backup` captures a stopped
// server's data directory into a .mbak archive — or, in its URL form, streams one from a running
// server's backup endpoint (Backup:Enabled, and the token must carry the server's
// Backup:OwnerRole claim); `verify` CRC-walks and dry-replays one; `restore`
// materializes a data directory a server boots from — with a fresh epoch, always, because a
// restore is a rewind and stale resume cursors must full-resync rather than resume into history
// that no longer happened. `--at-lsn` cuts the tail at a named LSN: the moment just before the
// mistake, within the window one archive holds. `clone` materializes an explicitly *different*
// world from a production archive — staging seeded from production, with subscriber checkpoints
// dropped and a provenance sidecar recording what it is a clone of. `restore --check` runs the
// real recovery machinery against a scratch copy of what it just restored, and says plainly what
// that proves and what only a host-side boot can. An unverified backup is a hope, not a backup.
// `inspect` reads a data directory or an archive as a record of what happened: who called which
// reducer when, and what it wrote. It is read-only and takes no lock, so a live engine's
// directory is fair game, and it needs none of the application's assemblies (docs/INSPECT.md).
// `shards push` writes a stopped filesystem cluster's shard directories (its Cluster:ShardDataPath,
// or the shards/ a cluster restore wrote) into Azure Blob shard storage that holds no shard yet:
// how a cluster moves to Azure, and how a restored backup gets there. `shards pull` writes every
// shard in such storage into a new directory a filesystem cluster boots from, each read as the hub's
// backup reads it, so owners may be writing meanwhile (docs/CLUSTERING.md, docs/BACKUP.md). The
// account is an https:// endpoint signed in with DefaultAzureCredential, or env:NAME naming an
// environment variable that holds a connection string: never a secret on the command line.
if (args.Length == 0)
{
    PrintUsage();
    return 2;
}

return args[0] switch
{
    "schema" => await RunSchemaAsync(args.AsSpan(1).ToArray()),
    "generate" => RunGenerate(args.AsSpan(1).ToArray()),
    "backup" when args.Length >= 2 && args[1] == "verify" => RunVerify(args.AsSpan(2).ToArray()),
    "backup" => await RunBackupAsync(args.AsSpan(1).ToArray()),
    "restore" => RunRestore(args.AsSpan(1).ToArray()),
    "clone" => RunClone(args.AsSpan(1).ToArray()),
    "mcp" => await RunMcpAsync(args.AsSpan(1).ToArray()),
    "inspect" => InspectCommand.Run(args.AsSpan(1).ToArray(), Console.Out, Console.Error),
    "shards" => ShardsCommand.Run(args.AsSpan(1).ToArray(), Console.Out, Console.Error),
    _ => Usage(),
};

static int RunGenerate(string[] rest)
{
    string? language = null;
    string? manifest = null;
    string? output = null;
    for (var i = 0; i < rest.Length; i++)
    {
        switch (rest[i])
        {
            case "--lang" when i + 1 < rest.Length:
                language = rest[++i];
                break;
            case "-o" or "--output" when i + 1 < rest.Length:
                output = rest[++i];
                break;
            case var value when manifest is null && !value.StartsWith('-'):
                manifest = value;
                break;
            default:
                return Usage();
        }
    }

    if (language is null || manifest is null || output is null)
        return Usage();
    if (!ClientGenerate.Languages.Contains(language))
    {
        Console.Error.WriteLine($"melange generate: unknown --lang '{language}'; expected one of: {string.Join(", ", ClientGenerate.Languages)}.");
        return 2;
    }

    try
    {
        var files = ClientGenerate.Generate(File.ReadAllText(manifest), language);
        var written = ClientGenerate.WriteTo(files, output);
        Console.Error.WriteLine($"Generated {files.Count} file(s) into {output} ({written.Count} changed).");
        return 0;
    }
    catch (MelangeDB.CodeGen.ManifestException exception)
    {
        Console.Error.WriteLine($"melange generate: {manifest} is not a valid manifest: {exception.Message}");
        return 1;
    }
    catch (IOException exception)
    {
        Console.Error.WriteLine($"melange generate: {exception.Message}");
        return 1;
    }
}

// The stdio bridge to a running host's agent endpoint. Nothing but the protocol may reach stdout.
static async Task<int> RunMcpAsync(string[] rest)
{
    if (!ParseSourceAndOutput(rest, "", out var source, out _, out var token)
        || !Uri.TryCreate(source, UriKind.Absolute, out var uri)
        || uri.Scheme is not ("http" or "https"))
    {
        return Usage();
    }

    using var stop = new CancellationTokenSource();
    Console.CancelKeyPress += (_, e) =>
    {
        e.Cancel = true;
        stop.Cancel();
    };
    try
    {
        return await McpBridge.RunAsync(uri, token, stop.Token);
    }
    catch (OperationCanceledException) when (stop.IsCancellationRequested)
    {
        return 0;
    }
}

static async Task<int> RunSchemaAsync(string[] rest)
{
    if (!ParseSourceAndOutput(rest, "melange-schema.json", out var source, out var output, out _))
        return Usage();
    try
    {
        var json = source.StartsWith("http://", StringComparison.OrdinalIgnoreCase)
            || source.StartsWith("https://", StringComparison.OrdinalIgnoreCase)
            ? await SchemaExporter.FetchAsync(new Uri(source))
            : SchemaExporter.ReadFromAssembly(source);

        // UTF-8, no BOM, bytes exactly as generated — the file is a wire artifact, not a document.
        await File.WriteAllTextAsync(output, json, new System.Text.UTF8Encoding(encoderShouldEmitUTF8Identifier: false));
        Console.WriteLine($"Wrote {output} ({json.Length} chars) from {source}.");
        return 0;
    }
    catch (Exception exception) when (exception is InvalidOperationException or FileNotFoundException or HttpRequestException or UriFormatException or BadImageFormatException)
    {
        Console.Error.WriteLine(exception.Message);
        return 1;
    }
}

static async Task<int> RunBackupAsync(string[] rest)
{
    if (!ParseSourceAndOutput(rest, "world.mbak", out var source, out var output, out var token))
        return Usage();
    try
    {
        if (source.StartsWith("http://", StringComparison.OrdinalIgnoreCase)
            || source.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
        {
            var bytes = await BackupFetcher.FetchAsync(new Uri(source), output, token);
            Console.WriteLine($"Wrote {output} ({bytes} bytes) from {source}. Verify it: melange backup verify {output}");
            return 0;
        }

        var summary = MelangeBackup.Create(source, output);
        foreach (var engine in summary.Engines)
            Console.WriteLine($"Captured {engine.Key}: LSNs {engine.SnapshotLsn}..{engine.HeadLsn}, {engine.SnapshotRows} snapshot rows + {engine.TailRecords} log records.");
        Console.WriteLine($"Wrote {output} ({summary.TotalBytes} bytes). Verify it: melange backup verify {output}");
        return 0;
    }
    catch (Exception exception) when (IsHandled(exception) || exception is HttpRequestException or UriFormatException)
    {
        Console.Error.WriteLine(exception.Message);
        return 1;
    }
}

static int RunVerify(string[] rest)
{
    if (rest.Length != 1 || rest[0] is "-h" or "--help")
        return Usage();
    try
    {
        var report = MelangeBackup.Verify(rest[0]);
        foreach (var engine in report.Engines)
        {
            var identity = engine.Identity;
            Console.WriteLine($"{identity.Key}: LSNs {identity.SnapshotLsn}..{identity.HeadLsn}, {identity.SnapshotRows} snapshot rows + {identity.TailRecords} log records.");
            foreach (var (table, rows) in engine.RowsByTable)
                Console.WriteLine($"  table {table}: {rows} rows");
        }

        Console.WriteLine($"{rest[0]} verified: every frame intact, dry replay complete.");
        return 0;
    }
    catch (Exception exception) when (IsHandled(exception))
    {
        Console.Error.WriteLine(exception.Message);
        return 1;
    }
}

static int RunRestore(string[] rest)
{
    if (!ParseArguments(rest, null, out var archive, out var target, out _, out var atLsn, out var check))
        return Usage();
    try
    {
        var summary = MelangeBackup.Restore(archive, target, new RestoreOptions { AtLsn = atLsn });
        foreach (var engine in summary.Engines)
        {
            Console.WriteLine($"Restored {engine.Key} into {engine.Directory}: head LSN {engine.HeadLsn}, new epoch {engine.NewEpoch:D}.");
            if (engine.HeadLsn < engine.CapturedHeadLsn)
            {
                Console.WriteLine(
                    $"  Cut at LSN {engine.HeadLsn}: {engine.CapturedHeadLsn - engine.HeadLsn} record(s) up to the captured head " +
                    $"{engine.CapturedHeadLsn} are not in this world. The rewind is total — AutoInc ids allocated in that " +
                    "range are free again, so reconcile anything outside this database that recorded them.");
            }
        }

        Console.WriteLine("The fresh epoch means clients with pre-restore resume cursors will full-resync — that is the point of it.");
        return check ? PrintCheck(MelangeBackup.CheckRestore(target)) : 0;
    }
    catch (Exception exception) when (IsHandled(exception))
    {
        Console.Error.WriteLine(exception.Message);
        return 1;
    }
}

// The check's own output, printed by whichever verb ran it. The ranking sentence comes from the
// report rather than from here, so what the check proves is stated in one place and quoted
// everywhere — which is the whole point of ranking it at all.
static int PrintCheck(RestoreCheckReport report)
{
    foreach (var engine in report.Engines)
    {
        Console.WriteLine(
            $"Checked {engine.Key} at {engine.Directory}: epoch {engine.Epoch:D}, LSNs {engine.BaseLsn}..{engine.HeadLsn}, " +
            $"{engine.SnapshotRows} snapshot row(s) + {engine.TailRecords} log record(s).");
        Console.WriteLine($"  sidecars: {(engine.Sidecars.Count == 0 ? "none" : string.Join(", ", engine.Sidecars))}");
        foreach (var (table, rows) in engine.RowsByTable)
            Console.WriteLine($"  {table}: {rows} row(s)");
    }

    Console.WriteLine(report.Proves);
    return 0;
}

static int RunClone(string[] rest)
{
    if (!ParseSourceAndOutput(rest, null, out var archive, out var target, out _))
        return Usage();
    try
    {
        var summary = MelangeBackup.Clone(archive, target);
        foreach (var engine in summary.Engines)
            Console.WriteLine($"Cloned {engine.Key} into {engine.Directory}: head LSN {engine.HeadLsn}, new epoch {engine.NewEpoch:D}.");
        Console.WriteLine(
            "This is a different world, not a copy of the same one: subscriber checkpoints were dropped, and " +
            $"{CloneProvenance.FileName} records what it is a clone of (the server says so at every boot).");
        Console.WriteLine(
            "What the archive cannot carry is yours: give it its own Postgres schema (an empty one bootstraps " +
            "itself), its own data directory, and its own fleet. Never point it at production's.");
        return 0;
    }
    catch (Exception exception) when (IsHandled(exception))
    {
        Console.Error.WriteLine(exception.Message);
        return 1;
    }
}

// The shared argument shape: one positional source, one -o/--output, and --token for the
// privileged URL form. A null default output makes -o required (restore refuses to guess where a
// world should land). --token falls back to the MELANGE_TOKEN environment variable, which keeps
// the JWT out of shell history and process listings in scripts.
static bool ParseSourceAndOutput(string[] rest, string? defaultOutput, out string source, out string output, out string? token)
    => ParseArguments(rest, defaultOutput, out source, out output, out token, out _, out _);

static bool ParseArguments(
    string[] rest,
    string? defaultOutput,
    out string source,
    out string output,
    out string? token,
    out ulong? atLsn,
    out bool check)
{
    source = "";
    output = defaultOutput ?? "";
    token = Environment.GetEnvironmentVariable("MELANGE_TOKEN");
    atLsn = null;
    check = false;
    var sawSource = false;
    var sawOutput = false;
    for (var i = 0; i < rest.Length; i++)
    {
        switch (rest[i])
        {
            case "-o" or "--output" when i + 1 < rest.Length:
                output = rest[++i];
                sawOutput = true;
                break;
            case "--token" when i + 1 < rest.Length:
                token = rest[++i];
                break;
            case "--at-lsn" when i + 1 < rest.Length && ulong.TryParse(rest[i + 1], out var lsn):
                atLsn = lsn;
                i++;
                break;
            case "--at-lsn":
                Console.Error.WriteLine("--at-lsn takes an LSN: a whole number naming the moment to restore to.");
                return false;
            case "--check":
                check = true;
                break;
            case "-h" or "--help":
                return false;
            default:
                source = rest[i];
                sawSource = true;
                break;
        }
    }

    return sawSource && (sawOutput || defaultOutput is not null);
}

static bool IsHandled(Exception exception)
    => exception is InvalidOperationException or InvalidDataException or FileNotFoundException
        or DirectoryNotFoundException or NotSupportedException or UnauthorizedAccessException;

static int Usage()
{
    PrintUsage();
    return 2;
}

static void PrintUsage()
{
    Console.Error.WriteLine("usage: melange schema <module.dll | http(s)://host[:port][/path]> [-o melange-schema.json]");
    Console.Error.WriteLine("       melange generate --lang cs|ts <melange-schema.json> -o <directory>");
    Console.Error.WriteLine("       melange backup <data-dir | http(s)://host[:port][/path]> [-o world.mbak] [--token <jwt>]");
    Console.Error.WriteLine("       melange backup verify <archive>");
    Console.Error.WriteLine("       melange restore <archive> -o <data-dir> [--at-lsn <n>] [--check]");
    Console.Error.WriteLine("       melange clone <archive> -o <data-dir>");
    Console.Error.WriteLine("       melange mcp <http(s)://host[:port][/path]> [--token <jwt>]   (stdio bridge to the host's MCP endpoint)");
    Console.Error.WriteLine("       melange inspect log|record <data-dir | archive> ...   (read-only forensics; melange inspect --help)");
    Console.Error.WriteLine("       melange shards push <shard-data-path> --azure-blob <endpoint | env:NAME> [--container <name>] [--prefix <prefix>]");
    Console.Error.WriteLine("       melange shards pull --azure-blob <endpoint | env:NAME> [--container <name>] [--prefix <prefix>] -o <shard-data-path>");
}
