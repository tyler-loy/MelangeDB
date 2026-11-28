using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text.Json;

namespace MelangeDB.Compat;

/// <summary>Which build a cluster process runs.</summary>
internal enum Side
{
    Previous,
    Current,
}

/// <summary>One shard's row in the hub's ownership map.</summary>
internal sealed record ShardState(ulong Shard, string? Node, long Token, int Originator, string? Replica);

internal sealed record ClusterState(IReadOnlyDictionary<string, bool> Nodes, IReadOnlyDictionary<ulong, ShardState> Shards);

/// <summary>
/// A hub and its shard nodes, each its own process of either side, on one data root. The hub keeps
/// its ports across restarts (clients reconnect to the same gateway address, nodes to the same
/// node-link address); a node's link to the hub runs through a <see cref="LinkRelay"/> that
/// outlives the node, so every link the node opens is read on the wire. Nodes take a fresh HTTP
/// port on every start, which the product allows: a node announces its address on every
/// registration.
/// </summary>
internal sealed class CompatCluster : IAsyncDisposable
{
    public const string BackupRole = "melange-backup-owner";

    private static readonly HttpClient Http = new() { Timeout = TimeSpan.FromSeconds(120) };
    private readonly Workspace _workspace;
    private readonly string _logs;
    private readonly int _hubHttpPort;
    private readonly int _hubNodePort;
    private readonly Dictionary<string, NodeProcess> _nodes = [];
    private ManagedProcess? _hub;
    private int _starts;

    public CompatCluster(Workspace workspace, string root, string logs, IEnumerable<string> nodeNames)
    {
        _workspace = workspace;
        Root = root;
        _logs = logs;
        _hubHttpPort = FreePort();
        _hubNodePort = FreePort();
        foreach (var name in nodeNames)
            _nodes[name] = new NodeProcess(name, new LinkRelay(name, _hubNodePort));
    }

    public string Root { get; }

    public Side HubSide { get; private set; }

    public string GatewayUrl => $"ws://127.0.0.1:{_hubHttpPort}/gateway";

    public IReadOnlyCollection<string> NodeNames => _nodes.Keys;

    public Side SideOf(string node) => _nodes[node].Side;

    public LinkRelay RelayOf(string node) => _nodes[node].Relay;

    public bool IsRunning(string node) => _nodes[node].Process is { HasExited: false };

    /// <summary>Who runs what right now, for a checkpoint's label: <c>hub=current a=0.5.3 b=0.5.3</c>.</summary>
    public string Describe() =>
        $"hub={Name(HubSide)} " + string.Join(' ', _nodes.Values.Where(static n => n.Process is not null).Select(n => $"{n.Name}={Name(n.Side)}"));

    public string Name(Side side) => side == Side.Current ? $"current({_workspace.Current})" : _workspace.Previous;

    /// <summary>Every host log written so far, hub and nodes, for the error scan.</summary>
    public IEnumerable<string> HostLogs() => Directory.EnumerateFiles(_logs, "host-*.log");

    public async Task StartHubAsync(Side side)
    {
        if (_hub is { HasExited: false })
            throw new InvalidOperationException("The hub is already running.");
        HubSide = side;
        _hub = await StartHostAsync("hub", side, ["--role", "hub", "--http-port", Port(_hubHttpPort), "--node-port", Port(_hubNodePort)]).ConfigureAwait(false);
    }

    public async Task StopHubAsync()
    {
        if (_hub is not null)
            await _hub.DisposeAsync().ConfigureAwait(false);
        _hub = null;
    }

    public async Task StartNodeAsync(string name, Side side)
    {
        var node = _nodes[name];
        if (node.Process is { HasExited: false })
            throw new InvalidOperationException($"{name} is already running.");
        node.Side = side;
        node.Process = await StartHostAsync(name, side,
            ["--role", "shard", "--http-port", Port(FreePort()), "--hub", $"127.0.0.1:{node.Relay.Port}"]).ConfigureAwait(false);
    }

    public async Task StopNodeAsync(string name)
    {
        var node = _nodes[name];
        if (node.Process is not null)
            await node.Process.DisposeAsync().ConfigureAwait(false);
        node.Process = null;
    }

    private async Task<ManagedProcess> StartHostAsync(string name, Side side, string[] roleArgs)
    {
        var (file, baseArgs) = _workspace.Host(side == Side.Current);

        // A restarted hub binds the port it had a moment ago; a port the previous process held can
        // take a moment to come back on some platforms, so a start that loses the race retries.
        for (var attempt = 1; ; attempt++)
        {
            var process = ManagedProcess.Start(
                $"{name} ({Name(side)})",
                file,
                [.. baseArgs, .. roleArgs, "--name", name, "--data", Root],
                Path.Combine(_logs, $"host-{name}.log"));
            try
            {
                var version = await process.WaitForLineAsync(static l => l.StartsWith("VERSION ", StringComparison.Ordinal), Waits.Seconds(60), "its version").ConfigureAwait(false);
                await process.WaitForLineAsync(static l => l == "READY", Waits.Seconds(60), "READY").ConfigureAwait(false);
                var expected = side == Side.Current ? _workspace.Current : _workspace.Previous;
                var reported = version["VERSION ".Length..];
                if (reported != expected
                    && !reported.StartsWith(expected + "+", StringComparison.Ordinal)
                    && !reported.StartsWith(expected + "-", StringComparison.Ordinal))
                {
                    throw new InvalidOperationException($"{name} reports {version}, but the {side} side is {expected}: the wrong build was started.");
                }

                Interlocked.Increment(ref _starts);
                return process;
            }
            catch (InvalidOperationException) when (attempt < 5 && process.HasExited && process.Tail().Contains("address already in use", StringComparison.OrdinalIgnoreCase))
            {
                await process.DisposeAsync().ConfigureAwait(false);
                await Task.Delay(1000).ConfigureAwait(false);
            }
            catch
            {
                await process.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }
    }

    // ---- The hub's control surface (tools/MelangeDB.Compat.Host/Program.cs). ----

    private string HubHttp => $"http://127.0.0.1:{_hubHttpPort}";

    public async Task<ClusterState> StateAsync()
    {
        using var document = JsonDocument.Parse(await Http.GetStringAsync(new Uri($"{HubHttp}/compat/state")).ConfigureAwait(false));
        var nodes = document.RootElement.GetProperty("nodes").EnumerateArray()
            .ToDictionary(static n => n.GetProperty("name").GetString()!, static n => n.GetProperty("alive").GetBoolean());
        var shards = document.RootElement.GetProperty("shards").EnumerateArray()
            .Select(static s => new ShardState(
                ulong.Parse(s.GetProperty("shard").GetString()!, CultureInfo.InvariantCulture),
                s.GetProperty("node").GetString(),
                s.GetProperty("token").GetInt64(),
                s.GetProperty("originator").GetInt32(),
                s.GetProperty("replica").GetString()))
            .ToDictionary(static s => s.Shard);
        return new ClusterState(nodes, shards);
    }

    public async Task<ulong> EnsureBlockAsync(int bx, int by)
    {
        using var response = await Http.PostAsync(new Uri($"{HubHttp}/compat/ensure-block?bx={bx}&by={by}"), null).ConfigureAwait(false);
        response.EnsureSuccessStatusCode();
        var answer = await response.Content.ReadFromJsonAsync<JsonElement>().ConfigureAwait(false);
        return ulong.Parse(answer.GetProperty("shard").GetString()!, CultureInfo.InvariantCulture);
    }

    /// <summary>The operator drain: moves <paramref name="shard"/> to <paramref name="toNode"/> and returns once it serves there.</summary>
    public async Task DrainAsync(ulong shard, string toNode)
    {
        using var response = await Http.PostAsync(new Uri($"{HubHttp}/compat/drain/{shard}?to={Uri.EscapeDataString(toNode)}"), null).ConfigureAwait(false);
        if (!response.IsSuccessStatusCode)
            throw new InvalidOperationException($"Draining shard {shard} to {toNode} failed ({(int)response.StatusCode}): {await response.Content.ReadAsStringAsync().ConfigureAwait(false)}");
    }

    /// <summary>The whole-cluster online backup, from the hub's <c>/melange/backup</c>.</summary>
    public async Task BackupAsync(string archive)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, new Uri($"{HubHttp}/melange/backup"));
        request.Headers.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", Tokens.For("operator", BackupRole));
        using var response = await Http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead).ConfigureAwait(false);
        if (!response.IsSuccessStatusCode)
            throw new InvalidOperationException($"The backup failed ({(int)response.StatusCode}): {await response.Content.ReadAsStringAsync().ConfigureAwait(false)}");
        await using var file = File.Create(archive);
        await response.Content.CopyToAsync(file).ConfigureAwait(false);
    }

    private static string Port(int port) => port.ToString(CultureInfo.InvariantCulture);

    private static int FreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes.Values)
        {
            if (node.Process is not null)
                await node.Process.DisposeAsync().ConfigureAwait(false);
            node.Relay.Dispose();
        }

        await StopHubAsync().ConfigureAwait(false);
    }

    private sealed class NodeProcess(string name, LinkRelay relay)
    {
        public string Name { get; } = name;

        public LinkRelay Relay { get; } = relay;

        public Side Side { get; set; }

        public ManagedProcess? Process { get; set; }
    }
}
