using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Xml.Linq;

namespace MelangeDB.Compat;

/// <summary>
/// Where the suite's builds come from and go. The current side is built from this repository's
/// projects; the previous release and every client in the window are restored from nuget.org and
/// npm into <c>artifacts/compat</c>, exactly as a consumer would get them, under a NuGet
/// configuration that names nuget.org alone (a developer's own feeds, or a CI prerelease feed,
/// can never stand in for a published release).
/// </summary>
internal sealed class Workspace
{
    private Workspace(string repo, IReadOnlyList<string> previousReleases, string previous, IReadOnlyList<string> clients, string current)
    {
        Repo = repo;
        Artifacts = Path.Combine(repo, "artifacts", "compat");
        PreviousReleases = previousReleases;
        Previous = previous;
        Clients = clients;
        Current = current;
    }

    public string Repo { get; }

    public string Artifacts { get; }

    /// <summary>Every release the current build must share a cluster with (Versions.props), newest first.</summary>
    public IReadOnlyList<string> PreviousReleases { get; }

    /// <summary>The release this workspace pairs with the current build: the other side of every mixed cluster.</summary>
    public string Previous { get; }

    /// <summary>The client releases the current server must serve (Versions.props).</summary>
    public IReadOnlyList<string> Clients { get; }

    /// <summary>The current build's VersionPrefix (Directory.Build.props).</summary>
    public string Current { get; }

    private string NuGetConfig => Path.Combine(Artifacts, "nuget.config");

    public static Workspace Locate(string? previous, string? clients)
    {
        var repo = FindRepo(Environment.CurrentDirectory) ?? FindRepo(AppContext.BaseDirectory)
            ?? throw new InvalidOperationException("Run the suite from inside the MelangeDB repository: MelangeDB.slnx was not found above the current directory.");
        var pins = XDocument.Load(Path.Combine(repo, "tools", "MelangeDB.Compat", "Versions.props"));
        string Pin(string name) => pins.Descendants(name).Single().Value.Trim();
        var prefix = XDocument.Load(Path.Combine(repo, "Directory.Build.props")).Descendants("VersionPrefix").Single().Value.Trim();
        var releases = List(previous ?? Pin("MelangeCompatPrevious"));
        return new Workspace(repo, releases, releases[0], List(clients ?? Pin("MelangeCompatClients")), prefix);

        static string[] List(string versions) => versions.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
    }

    /// <summary>This workspace, paired with another of <see cref="PreviousReleases"/>.</summary>
    public Workspace With(string previous) => new(Repo, PreviousReleases, previous, Clients, Current);

    private static string? FindRepo(string start)
    {
        for (var directory = new DirectoryInfo(start); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "MelangeDB.slnx")))
                return directory.FullName;
        }

        return null;
    }

    // ---- What each process runs. ----

    public (string File, string[] Args) Host(bool current) => ("dotnet", [current
        ? Path.Combine(Repo, "tools", "MelangeDB.Compat.Host", "bin", "Release", "net10.0", "MelangeDB.Compat.Host.dll")
        : Path.Combine(Artifacts, $"host-{Previous}", "bin", "MelangeDB.Compat.Host", "release", "MelangeDB.Compat.Host.dll")]);

    /// <summary>A C# client agent: <paramref name="version"/> null is the current build's client.</summary>
    public (string File, string[] Args) CSharpAgent(string? version) => ("dotnet", [version is null
        ? Path.Combine(Repo, "tools", "MelangeDB.Compat.Client", "bin", "Release", "net10.0", "MelangeDB.Compat.Client.dll")
        : Path.Combine(Artifacts, $"client-{version}", "bin", "MelangeDB.Compat.Client", "release", "MelangeDB.Compat.Client.dll")]);

    public (string File, string[] Args) TypeScriptAgent(string version) =>
        ("node", [Path.Combine(Artifacts, $"ts-{version}", "agent.mjs")]);

    /// <summary>The <c>melange</c> CLI of one side, for backup verification and restore.</summary>
    public (string File, string[] Args) Cli(bool current) => current
        ? ("dotnet", [Path.Combine(Repo, "src", "MelangeDB.Cli", "bin", "Release", "net10.0", "MelangeDB.Cli.dll")])
        : (Path.Combine(Artifacts, $"cli-{Previous}", RuntimeInformation.IsOSPlatform(OSPlatform.Windows) ? "melange.exe" : "melange"), []);

    // ---- Building it all. ----

    public async Task BuildAsync(TextWriter output)
    {
        Directory.CreateDirectory(Artifacts);
        await File.WriteAllTextAsync(NuGetConfig, """
            <?xml version="1.0" encoding="utf-8"?>
            <configuration>
              <packageSources>
                <clear />
                <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
              </packageSources>
            </configuration>
            """).ConfigureAwait(false);
        var log = Path.Combine(Artifacts, "logs", "build.log");
        Directory.CreateDirectory(Path.GetDirectoryName(log)!);
        await File.WriteAllTextAsync(log, string.Empty).ConfigureAwait(false);

        output.WriteLine($"Building the current side ({Current}) from this repository.");
        await RunAsync(log, "dotnet", "build", Path.Combine(Repo, "tools", "MelangeDB.Compat.Host"), "-c", "Release").ConfigureAwait(false);
        await RunAsync(log, "dotnet", "build", Path.Combine(Repo, "tools", "MelangeDB.Compat.Client"), "-c", "Release").ConfigureAwait(false);
        await RunAsync(log, "dotnet", "build", Path.Combine(Repo, "src", "MelangeDB.Cli"), "-c", "Release").ConfigureAwait(false);

        output.WriteLine($"Restoring the previous release ({Previous}) from nuget.org.");
        await RunAsync(log, "dotnet", "build", Path.Combine(Repo, "tools", "MelangeDB.Compat.Host"), "-c", "Release",
            $"-p:MelangeVersion={Previous}", "--artifacts-path", Path.Combine(Artifacts, $"host-{Previous}"),
            $"-p:RestoreConfigFile={NuGetConfig}").ConfigureAwait(false);
        var cli = Cli(current: false).File;
        if (!File.Exists(cli))
        {
            await RunAsync(log, "dotnet", "tool", "install", "MelangeDB.Cli", "--version", Previous,
                "--tool-path", Path.Combine(Artifacts, $"cli-{Previous}"), "--configfile", NuGetConfig).ConfigureAwait(false);
        }

        foreach (var version in Clients.Append(Previous).Distinct())
        {
            output.WriteLine($"Restoring client {version}: MelangeDB.Client from nuget.org, @melangedb/client from npm.");
            await RunAsync(log, "dotnet", "build", Path.Combine(Repo, "tools", "MelangeDB.Compat.Client"), "-c", "Release",
                $"-p:MelangeVersion={version}", "--artifacts-path", Path.Combine(Artifacts, $"client-{version}"),
                $"-p:RestoreConfigFile={NuGetConfig}").ConfigureAwait(false);
            await InstallTypeScriptAsync(log, version).ConfigureAwait(false);
        }
    }

    private async Task InstallTypeScriptAsync(string log, string version)
    {
        var directory = Path.Combine(Artifacts, $"ts-{version}");
        Directory.CreateDirectory(directory);
        File.Copy(Path.Combine(Repo, "tools", "MelangeDB.Compat", "ts-agent", "agent.mjs"), Path.Combine(directory, "agent.mjs"), overwrite: true);
        var installed = Path.Combine(directory, "node_modules", "@melangedb", "client", "package.json");
        if (File.Exists(installed) && (await File.ReadAllTextAsync(installed).ConfigureAwait(false)).Contains($"\"version\": \"{version}\"", StringComparison.Ordinal))
            return;
        await File.WriteAllTextAsync(Path.Combine(directory, "package.json"), $$"""
            { "name": "melange-compat-ts-agent", "private": true, "type": "module", "dependencies": { "@melangedb/client": "{{version}}" } }
            """).ConfigureAwait(false);
        await RunAsync(log, Which(RuntimeInformation.IsOSPlatform(OSPlatform.Windows) ? "npm.cmd" : "npm"),
            "install", "--no-audit", "--no-fund", "--ignore-scripts", "--registry", "https://registry.npmjs.org/", "--prefix", directory).ConfigureAwait(false);
    }

    /// <summary>
    /// The full path of a command on PATH. npm on Windows is a batch file that finds its own
    /// script relative to where it was started from, which only works when it is started by path.
    /// </summary>
    private static string Which(string command) =>
        (Environment.GetEnvironmentVariable("PATH") ?? string.Empty).Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries)
            .Select(directory => Path.Combine(directory, command))
            .FirstOrDefault(File.Exists)
        ?? command;

    private async Task RunAsync(string log, string file, params string[] arguments)
    {
        var info = new ProcessStartInfo(file)
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            WorkingDirectory = Repo,
        };
        foreach (var argument in arguments)
            info.ArgumentList.Add(argument);
        info.Environment["DOTNET_CLI_TELEMETRY_OPTOUT"] = "1";
        using var process = Process.Start(info)!;
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync().ConfigureAwait(false);
        var text = await stdout.ConfigureAwait(false) + await stderr.ConfigureAwait(false);
        await File.AppendAllTextAsync(log, $"# {file} {string.Join(' ', arguments)}{Environment.NewLine}{text}{Environment.NewLine}").ConfigureAwait(false);
        if (process.ExitCode != 0)
        {
            var tail = string.Join(Environment.NewLine, text.Split('\n').TakeLast(30));
            throw new InvalidOperationException($"`{file} {string.Join(' ', arguments)}` failed with exit code {process.ExitCode}:{Environment.NewLine}{tail}");
        }
    }
}
