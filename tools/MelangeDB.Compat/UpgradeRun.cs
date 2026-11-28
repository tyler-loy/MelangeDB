using System.Diagnostics;
using System.Globalization;
using System.Text.Json.Nodes;

namespace MelangeDB.Compat;

/// <summary>A client that walks between the two shards at every checkpoint, so each one hands it off both ways.</summary>
internal sealed class Walker(ClientAgent agent, int row)
{
    public ClientAgent Agent { get; } = agent;

    /// <summary>The chunk row this walker walks along, so walkers never share a chunk.</summary>
    public int Row { get; } = row;

    public long Seq { get; set; }
}

/// <summary>An archive taken mid-upgrade, and what restoring it must bring back.</summary>
internal sealed record TakenArchive(string Path, Side TakenBy, string Label, int ItemCount, IReadOnlyDictionary<ulong, int> Notes, IReadOnlyDictionary<ulong, int> Originators);

/// <summary>
/// One rolling-upgrade sequence on a fresh cluster: a hub and two shard nodes, each owning one of
/// the world's two shards, and a set of clients connected through the gateway for the whole run.
/// After every step (one process replaced) it runs the checkpoint battery; see
/// docs/road-to-0.6/plan-phase-35.md for what each check guards.
/// </summary>
internal sealed class UpgradeRun : IAsyncDisposable
{
    private static readonly TimeSpan Settle = Waits.Seconds(45);
    private readonly Workspace _workspace;
    private readonly Report _report;
    private readonly string _directory;
    private readonly CompatCluster _cluster;
    private readonly List<ClientAgent> _agents = [];
    private readonly List<Walker> _walkers = [];
    private readonly Dictionary<ulong, long> _tokens = [];
    private readonly Dictionary<ulong, string?> _owners = [];
    private readonly Dictionary<ulong, int> _originators = [];
    private readonly Dictionary<ulong, int> _notes = [];
    private readonly Dictionary<string, long> _logOffsets = [];
    private readonly List<string> _noteTexts = [];

    // Nodes that kept their shards open across a hub restart on a release with the stale-Replicated
    // gap (KnownGaps): their Replicated tables are expected not to follow the hub until their shard
    // set changes, which any drain onto or off them does.
    private readonly HashSet<string> _staleReplicated = [];

    // Connection-scoped errors each client had already reported at the previous checkpoint, and
    // whether the hub restarted since: a stopping gateway tells each client its attachments are
    // gone (overflow_resync) before its socket closes, which is the documented signal, not a fault.
    private readonly Dictionary<ClientAgent, int> _errorsSeen = [];
    private bool _hubRestarted;
    private ClientAgent _watcherA = null!;
    private ClientAgent _watcherB = null!;
    private int _checkpoint;
    private int _items;

    public UpgradeRun(Workspace workspace, Report report, string name)
    {
        _workspace = workspace;
        _report = report;
        Name = name;
        _directory = DirectoryFor(workspace, name);
        if (Directory.Exists(_directory))
            Directory.Delete(_directory, recursive: true);
        Directory.CreateDirectory(_directory);
        _cluster = new CompatCluster(workspace, Path.Combine(_directory, "cluster"), Logs, ["a", "b"]);
    }

    public string Name { get; }

    /// <summary>Where a run keeps its cluster, logs and archives: <c>artifacts/compat/runs/&lt;name&gt;</c>.</summary>
    public static string DirectoryFor(Workspace workspace, string name) =>
        Path.Combine(workspace.Artifacts, "runs", name.Replace(" (", "-", StringComparison.Ordinal).Replace(")", string.Empty, StringComparison.Ordinal));

    public List<TakenArchive> Archives { get; } = [];

    /// <summary>The shard of block (0,0), home of node a.</summary>
    public ulong S0 { get; private set; }

    /// <summary>The shard of block (1,0), home of node b.</summary>
    public ulong S1 { get; private set; }

    private string Logs => Path.Combine(_directory, "logs");

    private ClientKind Previous => new("csharp", _workspace.Previous);

    // The walk: from column 3 of block (0,0) to column 12, in block (1,0), and back. Both ends are
    // outside the band between the blocks (columns 6 to 9), and walkers keep to rows 2 to 5, so no
    // walk comes near a third block. Blocks are 8x8 chunks (the host's CompatApp.cs).
    public const int HomeX0 = 3;

    public const int HomeX1 = 12;

    private static readonly int[] WalkBack = [.. Enumerable.Range(HomeX0, HomeX1 - HomeX0).Reverse()];

    public static uint Chunk(int cx, int cy) => (uint)((cx << 16) | (ushort)cy);

    // ---- Setup: everything on one side, the previous release unless a control run says otherwise. ----

    public async Task StartAsync(Side side = Side.Previous)
    {
        _report.Section($"start: hub, a and b on {_cluster.Name(side)}");
        await _cluster.StartHubAsync(side).ConfigureAwait(false);
        await _cluster.StartNodeAsync("a", side).ConfigureAwait(false);
        await _cluster.StartNodeAsync("b", side).ConfigureAwait(false);
        await WaitForAsync(async () => (await _cluster.StateAsync().ConfigureAwait(false)).Nodes.Count(static n => n.Value) == 2, Settle, "both nodes registered").ConfigureAwait(false);
        S0 = await _cluster.EnsureBlockAsync(0, 0).ConfigureAwait(false);
        S1 = await _cluster.EnsureBlockAsync(1, 0).ConfigureAwait(false);
        await WaitForAsync(async () =>
        {
            var state = await _cluster.StateAsync().ConfigureAwait(false);
            return state.Shards.TryGetValue(S0, out var s0) && s0.Node is not null && state.Shards.TryGetValue(S1, out var s1) && s1.Node is not null;
        }, Settle, "both shards owned").ConfigureAwait(false);

        // Node a owns block (0,0) and b owns (1,0), so every cross-shard path crosses processes.
        var initial = await _cluster.StateAsync().ConfigureAwait(false);
        if (initial.Shards[S0].Node != "a")
            await _cluster.DrainAsync(S0, "a").ConfigureAwait(false);
        if (initial.Shards[S1].Node != "b")
            await _cluster.DrainAsync(S1, "b").ConfigureAwait(false);
        var placed = await _cluster.StateAsync().ConfigureAwait(false);
        foreach (var shard in placed.Shards.Values)
        {
            _originators[shard.Shard] = shard.Originator;
            _tokens[shard.Shard] = shard.Token;
            _owners[shard.Shard] = shard.Node;
            _notes[shard.Shard] = 0;
        }

        _report.Note($"{Name}: shard {S0} (block 0,0) on a, shard {S1} (block 1,0) on b; originators {_originators[S0]} and {_originators[S1]}.");

        // The clients connected throughout: two watchers of the previous release, one per shard, and
        // walkers of the previous C# and TypeScript clients and of the current C# client.
        _watcherA = await StartAgentAsync(Previous, "watcher-a").ConfigureAwait(false);
        _watcherB = await StartAgentAsync(Previous, "watcher-b").ConfigureAwait(false);
        await PlaceAsync(_watcherA, S0).ConfigureAwait(false);
        await PlaceAsync(_watcherB, S1).ConfigureAwait(false);
        foreach (var watcher in new[] { _watcherA, _watcherB })
        {
            await watcher.SubscribeAsync("beacons", "SELECT * FROM Beacon").ConfigureAwait(false);
            await watcher.SubscribeAsync("notes", "SELECT * FROM Note").ConfigureAwait(false);
        }

        await _watcherA.SubscribeAsync("map", "SELECT * FROM PlayerShardMap").ConfigureAwait(false);
        await _watcherA.SubscribeAsync("tally", "SELECT * FROM Tally").ConfigureAwait(false);
        await _watcherA.SubscribeAsync("items", "SELECT * FROM ItemDef").ConfigureAwait(false);

        var kinds = new[] { Previous, new ClientKind("typescript", _workspace.Previous), new ClientKind("csharp", null) };
        for (var i = 0; i < kinds.Length; i++)
        {
            var agent = await StartAgentAsync(kinds[i], $"walker-{i + 1}").ConfigureAwait(false);
            var walker = new Walker(agent, i + 2);
            await PlaceAsync(agent, S0).ConfigureAwait(false);
            Require(await CallUntilAsync(agent, "Move", ClientAgent.U(Chunk(HomeX0, walker.Row)), ClientAgent.I(++walker.Seq)).ConfigureAwait(false), $"{agent.Label} first Move");
            await agent.SubscribeAsync("pos", "SELECT * FROM PlayerPos").ConfigureAwait(false);
            _walkers.Add(walker);
        }
    }

    private async Task<ClientAgent> StartAgentAsync(ClientKind kind, string name)
    {
        var agent = await ClientAgent.StartAsync(_workspace, kind, name, Logs).ConfigureAwait(false);
        _agents.Add(agent);
        await agent.ConnectAsync(_cluster.GatewayUrl, $"{Name}-{name}", reconnect: true).ConfigureAwait(false);
        _report.Note($"{agent.Label} loaded client {agent.LoadedVersion}, negotiated protocol {agent.Protocol}.");
        return agent;
    }

    private async Task PlaceAsync(ClientAgent agent, ulong shard) =>
        Require(await CallUntilAsync(agent, "SetPlayerShard", ClientAgent.U(shard)).ConfigureAwait(false), $"{agent.Label} SetPlayerShard({shard})");

    // ---- The steps a rolling upgrade is made of. ----

    /// <summary>Replaces the hub process with <paramref name="side"/>'s build on the same data and ports.</summary>
    public async Task ReplaceHubAsync(Side side)
    {
        _report.Section($"replace the hub with {_cluster.Name(side)}");
        var before = _cluster.NodeNames.Where(_cluster.IsRunning).ToDictionary(static n => n, n => _cluster.RelayOf(n).Current);
        await _cluster.StopHubAsync().ConfigureAwait(false);
        await _cluster.StartHubAsync(side).ConfigureAwait(false);
        foreach (var node in before.Keys.Where(n => _cluster.SideOf(n) == Side.Previous && KnownGaps.StaleReplicatedAfterHubRestart(_workspace.Previous)))
            _staleReplicated.Add(node);
        _hubRestarted = true;

        // Every node re-authenticates with the new hub over a fresh link.
        foreach (var (node, link) in before)
            await WaitForAsync(() => Task.FromResult(_cluster.RelayOf(node).Current is { } now && !ReferenceEquals(now, link)), Settle, $"{node} re-registered with the new hub").ConfigureAwait(false);
    }

    /// <summary>
    /// Replaces a shard node: drains its shards to the other node, stops it, starts
    /// <paramref name="side"/>'s build under the same name, and drains its home shard back.
    /// </summary>
    public async Task ReplaceNodeAsync(string name, Side side)
    {
        _report.Section($"replace node {name} with {_cluster.Name(side)} (drain, stop, start, drain back)");
        var other = _cluster.NodeNames.Single(n => n != name);
        var state = await _cluster.StateAsync().ConfigureAwait(false);
        foreach (var shard in state.Shards.Values.Where(s => s.Node == name))
            await _cluster.DrainAsync(shard.Shard, other).ConfigureAwait(false);
        var link = _cluster.RelayOf(name).Current;
        await _cluster.StopNodeAsync(name).ConfigureAwait(false);
        await _cluster.StartNodeAsync(name, side).ConfigureAwait(false);
        await WaitForAsync(() => Task.FromResult(_cluster.RelayOf(name).Current is { } now && !ReferenceEquals(now, link)), Settle, $"{name} registered").ConfigureAwait(false);
        await WaitForAsync(async () => (await _cluster.StateAsync().ConfigureAwait(false)).Nodes.GetValueOrDefault(name), Settle, $"{name} alive").ConfigureAwait(false);
        await _cluster.DrainAsync(name == "a" ? S0 : S1, name).ConfigureAwait(false);

        // Both nodes' shard sets changed (the drains), and the replaced node is a new process.
        _staleReplicated.Clear();
    }

    /// <summary>Downloads the whole-cluster backup from whichever hub is running, recording what a restore must bring back.</summary>
    public async Task BackupAsync()
    {
        var path = Path.Combine(_directory, $"backup-cp{_checkpoint}.mbak");
        var label = $"{Name} cp{_checkpoint} ({_cluster.Describe()})";
        try
        {
            await _cluster.BackupAsync(path).ConfigureAwait(false);
            Archives.Add(new TakenArchive(path, _cluster.HubSide, label, _items, new Dictionary<ulong, int>(_notes), new Dictionary<ulong, int>(_originators)));
            _report.Check(true, $"backup taken mid-upgrade by the {_cluster.Name(_cluster.HubSide)} hub ({new FileInfo(path).Length:N0} bytes)");
        }
        catch (Exception exception) when (exception is InvalidOperationException or HttpRequestException or IOException)
        {
            _report.Fail($"backup taken mid-upgrade by the {_cluster.Name(_cluster.HubSide)} hub", exception.Message);
        }
    }

    // ---- The checkpoint battery. ----

    public async Task CheckpointAsync()
    {
        _checkpoint++;
        _report.Section($"checkpoint {_checkpoint}: {_cluster.Describe()}");
        await CheckOwnershipAsync().ConfigureAwait(false);
        await CheckLinksAsync().ConfigureAwait(false);
        await CheckClientsConnectedAsync().ConfigureAwait(false);

        // Replication: a Replicated row written on the hub, read on both shards (each walker reads
        // it on s0 here and on s1 after its handoff).
        _items++;
        var item = $"item-{_checkpoint}";
        _report.Check(Ok(await CallUntilAsync(_walkers[0].Agent, "DefineItem", ClientAgent.I(_checkpoint), ClientAgent.S(item)).ConfigureAwait(false), out var defined),
            "a Replicated row is written on the hub", defined);
        foreach (var walker in _walkers)
        {
            await CheckReplicatedAsync(walker.Agent, S0, item).ConfigureAwait(false);
        }

        foreach (var walker in _walkers)
            await WalkAsync(walker, item).ConfigureAwait(false);

        await CheckBorderAsync().ConfigureAwait(false);
        await CheckEventsAsync().ConfigureAwait(false);
        await CheckNotesAsync().ConfigureAwait(false);
        await CheckCachesAsync().ConfigureAwait(false);
        CheckLogs();
    }

    /// <summary>A shard reducer on <paramref name="shard"/> can read this checkpoint's Replicated row.</summary>
    private async Task CheckReplicatedAsync(ClientAgent agent, ulong shard, string item)
    {
        var what = $"{agent.Label}: the Replicated row reached shard {shard} ({OwnerLabel(shard)})";
        var known = _owners.GetValueOrDefault(shard) is { } owner && _staleReplicated.Contains(owner);

        // Where the gap applies, a short wait shows it; a full one would only spend the time.
        var answer = await CallUntilAsync(agent, known ? TimeSpan.FromSeconds(5) : Settle, "RequireItem", ClientAgent.I(_checkpoint), ClientAgent.S(item)).ConfigureAwait(false);
        if (Ok(answer, out var why))
            _report.Check(true, what);
        else if (known)
            _report.Known(what, KnownGaps.StaleReplicatedAfterHubRestartText, why);
        else
            _report.Fail(what, why!);
    }

    private string OwnerLabel(ulong shard) =>
        _owners.GetValueOrDefault(shard) is { } node ? $"on {node}, {_cluster.Name(_cluster.SideOf(node))}" : "unowned";

    private async Task CheckOwnershipAsync()
    {
        var running = _cluster.NodeNames.Where(_cluster.IsRunning).ToList();
        ClusterState? state = null;
        var settled = await WaitForAsync(async () =>
        {
            state = await _cluster.StateAsync().ConfigureAwait(false);
            return running.All(n => state.Nodes.GetValueOrDefault(n))
                && state.Shards.Values.All(s => s.Node is not null && running.Contains(s.Node));
        }, Settle, null).ConfigureAwait(false);
        if (!_report.Check(settled, "every shard is owned by a live node", Describe(state)))
            return;

        foreach (var shard in state!.Shards.Values.OrderBy(static s => s.Shard))
        {
            if (!_originators.ContainsKey(shard.Shard))
            {
                // Not one of the two the suite placed: the world grew a shard, which the walk is
                // laid out never to cause. Recorded, and followed from here on.
                _report.Note($"a shard the suite did not create appeared: {shard.Shard} on {shard.Node}");
                _originators[shard.Shard] = shard.Originator;
                _tokens[shard.Shard] = shard.Token;
                _owners[shard.Shard] = shard.Node;
            }

            var moved = _owners.GetValueOrDefault(shard.Shard) != shard.Node;
            var previous = _tokens.GetValueOrDefault(shard.Shard);
            _report.Check(moved ? shard.Token > previous : shard.Token >= previous,
                $"shard {shard.Shard}'s fencing token {(moved ? "rose with its move" : "did not go back")} ({previous} -> {shard.Token}, owner {shard.Node})",
                $"token was {previous}, now {shard.Token}; owner was {_owners.GetValueOrDefault(shard.Shard)}, now {shard.Node}");
            _report.Check(shard.Originator == _originators[shard.Shard],
                $"shard {shard.Shard} keeps AutoInc originator {_originators[shard.Shard]}",
                $"the hub now assigns originator {shard.Originator}");
            _tokens[shard.Shard] = shard.Token;
            _owners[shard.Shard] = shard.Node;
        }

        // Warm replicas (Cluster:ShardReplicas = 1): with both nodes up, each shard follows on the other.
        var replicated = await WaitForAsync(async () =>
        {
            state = await _cluster.StateAsync().ConfigureAwait(false);
            return state.Shards.Values.All(s => s.Replica is not null && s.Replica != s.Node && running.Contains(s.Replica));
        }, Settle, null).ConfigureAwait(false);
        _report.Check(replicated, "each shard has a warm replica on the other node", Describe(state));
    }

    private static string Describe(ClusterState? state) => state is null
        ? "no state"
        : $"nodes [{string.Join(", ", state.Nodes.Select(static n => $"{n.Key}:{(n.Value ? "alive" : "dead")}"))}], shards [{string.Join(", ", state.Shards.Values.Select(static s => $"{s.Shard}@{s.Node ?? "-"} t{s.Token} o{s.Originator} r:{s.Replica ?? "-"}"))}]";

    /// <summary>What crossed each node's link, read off the wire by its relay.</summary>
    private async Task CheckLinksAsync()
    {
        foreach (var node in _cluster.NodeNames.Where(_cluster.IsRunning))
        {
            // A link that authenticated a moment ago may not have carried a frame each way yet.
            await WaitForAsync(() => Task.FromResult(_cluster.RelayOf(node).Current is { BinaryNodeToHub: > 0, BinaryHubToNode: > 0 }), TimeSpan.FromSeconds(10), null).ConfigureAwait(false);
            var link = _cluster.RelayOf(node).Current;
            var pair = $"{node} ({_cluster.Name(_cluster.SideOf(node))}) with the hub ({_cluster.Name(_cluster.HubSide)})";
            if (!_report.Check(link is not null, $"{pair}: the relay saw the link authenticate"))
                continue;
            _report.Check(link!.OfferedFormat >= 2 && link.AcceptedFormat >= 2,
                $"{pair}: binary node-link frames negotiated (offered {link.OfferedFormat}, accepted {link.AcceptedFormat})",
                $"the node offered LinkFormat {link.OfferedFormat}, the hub answered {link.AcceptedFormat}");
            var json = link.JsonTypesAfterAuth;
            _report.Check(json.Count == 0 && link.BinaryNodeToHub > 0 && link.BinaryHubToNode > 0 && link.Malformed is null,
                $"{pair}: every frame after authentication was binary ({link.BinaryNodeToHub} up, {link.BinaryHubToNode} down)",
                link.Malformed ?? $"JSON frames after authentication: {string.Join(", ", json.Select(static p => $"{p.Key} x{p.Value}"))}");
        }
    }

    private async Task CheckClientsConnectedAsync()
    {
        foreach (var agent in _agents)
        {
            JsonObject? status = null;
            var connected = await WaitForAsync(async () =>
            {
                status = await agent.StatusAsync().ConfigureAwait(false);
                return status["connected"]?.GetValue<bool>() == true;
            }, Settle, null).ConfigureAwait(false);
            _report.Check(connected,
                $"{agent.Label} is connected ({status?["disconnects"]} drops, {status?["reconnects"]} reconnects so far)",
                status?.ToJsonString());
        }
    }

    /// <summary>One walker: s0 to s1 and back, a handoff each way, with its pack, calls, producer and replica checked on each side.</summary>
    private async Task WalkAsync(Walker walker, string item)
    {
        var agent = walker.Agent;
        await CallUntilAsync(agent, "EarnGold", ClientAgent.I(1)).ConfigureAwait(false);
        var gold = await ProducerUntilAsync(agent, "MyGold").ConfigureAwait(false);
        var direction = $"{S0} ({OwnerLabel(S0)}) -> {S1} ({OwnerLabel(S1)})";
        if (await HandoffAsync(walker, [.. Enumerable.Range(HomeX0 + 1, HomeX1 - HomeX0)], S1, direction).ConfigureAwait(false))
        {
            await CheckArrivedAsync(walker, HomeX1, gold, S1).ConfigureAwait(false);
            await CheckReplicatedAsync(agent, S1, item).ConfigureAwait(false);
            await WriteNoteAsync(agent, S1, Chunk(HomeX1, walker.Row), "s1").ConfigureAwait(false);
            if (walker == _walkers[0])
                await SetBeaconAsync(agent, 1, Chunk(8, 3)).ConfigureAwait(false);
        }

        direction = $"{S1} ({OwnerLabel(S1)}) -> {S0} ({OwnerLabel(S0)})";
        if (await HandoffAsync(walker, WalkBack, S0, direction).ConfigureAwait(false))
        {
            await CheckArrivedAsync(walker, HomeX0, gold, S0).ConfigureAwait(false);
            await WriteNoteAsync(agent, S0, Chunk(HomeX0, walker.Row), "s0").ConfigureAwait(false);
            if (walker == _walkers[0])
                await SetBeaconAsync(agent, 2, Chunk(7, 3)).ConfigureAwait(false);
        }
    }

    /// <summary>Walks along <paramref name="xs"/> and waits for the hub's map to name <paramref name="destination"/>.</summary>
    private async Task<bool> HandoffAsync(Walker walker, int[] xs, ulong destination, string direction)
    {
        var agent = walker.Agent;
        foreach (var x in xs)
        {
            var step = await CallUntilAsync(agent, "Move", ClientAgent.U(Chunk(x, walker.Row)), ClientAgent.I(++walker.Seq)).ConfigureAwait(false);
            if (!_report.Check(Ok(step, out var why), $"{agent.Label}: step to chunk x={x}", why))
                return false;
        }

        // A step taken inside the handoff rate limit (Cluster:HandoffMinIntervalMs) does not start a
        // transfer; the next commit re-fires the crossing, so the last step repeats until it does.
        var clock = Stopwatch.StartNew();
        var arrived = false;
        while (clock.Elapsed < Settle)
        {
            if (await ShardOfAsync(agent).ConfigureAwait(false) == destination)
            {
                arrived = true;
                break;
            }

            await Task.Delay(1500).ConfigureAwait(false);
            await agent.CallAsync("Move", ClientAgent.U(Chunk(xs[^1], walker.Row)), ClientAgent.I(++walker.Seq)).ConfigureAwait(false);
        }

        return _report.Check(arrived, $"{agent.Label}: handoff {direction}",
            $"the hub's PlayerShardMap still names shard {await ShardOfAsync(agent).ConfigureAwait(false)} after {clock.Elapsed.TotalSeconds:F0} s");
    }

    private async Task<ulong?> ShardOfAsync(ClientAgent agent)
    {
        var (rows, _) = await _watcherA.RowsAsync("map").ConfigureAwait(false);
        return rows.FirstOrDefault(r => r["PlayerId"] == agent.Identity)?["Shard"] is { } shard
            ? ulong.Parse(shard, CultureInfo.InvariantCulture)
            : null;
    }

    private async Task CheckArrivedAsync(Walker walker, int x, long? gold, ulong shard)
    {
        var agent = walker.Agent;

        // A call after the swap lands on the destination, and the destination owns the rows now.
        var step = await CallUntilAsync(agent, "Move", ClientAgent.U(Chunk(x, walker.Row)), ClientAgent.I(++walker.Seq)).ConfigureAwait(false);
        _report.Check(Ok(step, out var why), $"{agent.Label}: a call after the handoff commits on shard {shard}", why);
        var seq = walker.Seq.ToString(CultureInfo.InvariantCulture);
        var chunk = Chunk(x, walker.Row).ToString(CultureInfo.InvariantCulture);
        Dictionary<string, string?>? own = null;
        var seen = await WaitForAsync(async () =>
        {
            var (rows, _) = await agent.RowsAsync("pos").ConfigureAwait(false);
            own = rows.FirstOrDefault(r => r["PlayerId"] == agent.Identity);
            return own is not null && own["ChunkId"] == chunk && own["Seq"] == seq;
        }, Settle, null).ConfigureAwait(false);
        _report.Check(seen, $"{agent.Label}: its subscription follows it to shard {shard} and shows its own row",
            own is null ? "its own row is missing from its PlayerPos subscription" : $"its row is chunk {own["ChunkId"]} seq {own["Seq"]}, expected chunk {chunk} seq {seq}");
        var after = await ProducerUntilAsync(agent, "MyGold").ConfigureAwait(false);
        _report.Check(gold is not null && after == gold, $"{agent.Label}: its pack crossed with it (gold {gold} -> {after}, read by a producer on shard {shard})");
    }

    private async Task WriteNoteAsync(ClientAgent agent, ulong shard, uint chunk, string where)
    {
        var text = $"{Name}-cp{_checkpoint}-{agent.Name}-{where}";
        if (_report.Check(Ok(await CallUntilAsync(agent, "WriteNote", ClientAgent.U(chunk), ClientAgent.S(text)).ConfigureAwait(false), out var why),
            $"{agent.Label}: an AutoInc insert and an event on shard {shard}", why))
        {
            _notes[shard]++;
            _noteTexts.Add(text);
        }
    }

    private async Task SetBeaconAsync(ClientAgent agent, ulong id, uint chunk) =>
        _report.Check(Ok(await CallUntilAsync(agent, "SetBeacon", ClientAgent.U(id), ClientAgent.U(chunk), ClientAgent.I(_checkpoint)).ConfigureAwait(false), out var why),
            $"{agent.Label}: border-band row {id} written by its owner", why);

    /// <summary>Each watcher sees the other shard's border-band row at this checkpoint's value: a border batch crossed.</summary>
    private async Task CheckBorderAsync()
    {
        foreach (var (watcher, id, owner, observer) in new[] { (_watcherA, "1", S1, S0), (_watcherB, "2", S0, S1) })
        {
            var expected = _checkpoint.ToString(CultureInfo.InvariantCulture);
            string? value = null;
            var seen = await WaitForAsync(async () =>
            {
                var (rows, _) = await watcher.RowsAsync("beacons").ConfigureAwait(false);
                value = rows.FirstOrDefault(r => r["Id"] == id)?["Value"];
                return value == expected;
            }, Settle, null).ConfigureAwait(false);
            _report.Check(seen, $"border batch: shard {owner} ({OwnerLabel(owner)}) -> shard {observer} ({OwnerLabel(observer)})",
                $"{watcher.Label} sees border row {id} at value {value ?? "(absent)"}, expected {expected}");
        }
    }

    /// <summary>Every note's event, published on a shard, was handled on the hub.</summary>
    private async Task CheckEventsAsync()
    {
        List<string> missing = [];
        var all = await WaitForAsync(async () =>
        {
            var (rows, _) = await _watcherA.RowsAsync("tally").ConfigureAwait(false);
            var keys = rows.Select(static r => r["Key"]).ToHashSet();
            missing = [.. _noteTexts.Where(t => !keys.Contains(t))];
            return missing.Count == 0;
        }, Settle, null).ConfigureAwait(false);
        _report.Check(all, $"events forwarded from both shards were handled on the hub ({_noteTexts.Count} so far)",
            $"no Tally for: {string.Join(", ", missing.Take(5))}");
    }

    /// <summary>Each shard holds exactly its own notes, every id minted under the shard's own originator.</summary>
    private async Task CheckNotesAsync()
    {
        foreach (var (watcher, shard) in new[] { (_watcherA, S0), (_watcherB, S1) })
        {
            List<Dictionary<string, string?>> rows = [];
            var complete = await WaitForAsync(async () =>
            {
                (rows, _) = await watcher.RowsAsync("notes").ConfigureAwait(false);
                return rows.Count == _notes[shard];
            }, Settle, null).ConfigureAwait(false);
            _report.Check(complete, $"shard {shard} holds every note written on it ({_notes[shard]})", $"{watcher.Label} sees {rows.Count}");
            var foreign = rows.Select(static r => ulong.Parse(r["Id"]!, CultureInfo.InvariantCulture))
                .Where(id => (int)(id >> 47) != _originators[shard]).ToList();
            _report.Check(foreign.Count == 0, $"shard {shard}'s AutoInc ids all carry originator {_originators[shard]}",
                $"ids under another originator: {string.Join(", ", foreign.Take(5).Select(static id => $"{id} (o{id >> 47})"))}");
        }
    }

    private async Task CheckCachesAsync()
    {
        foreach (var agent in _agents)
        {
            var status = await agent.StatusAsync().ConfigureAwait(false);
            var errors = status["errors"]?.AsArray().Select(static e => e!.GetValue<string>()).ToList() ?? [];
            var inconsistencies = 0L;
            foreach (var name in SubscriptionsOf(agent))
                inconsistencies += (await agent.RowsAsync(name).ConfigureAwait(false)).Inconsistencies;
            _report.Check(inconsistencies == 0, $"{agent.Label}: no delta ever contradicted its caches", $"{inconsistencies} inconsistencies");
            var fresh = errors.Skip(_errorsSeen.GetValueOrDefault(agent)).ToList();
            _errorsSeen[agent] = errors.Count;
            var signalled = _hubRestarted ? fresh.Count(StoppingGateway) : 0;
            var unexpected = fresh.Where(e => !(_hubRestarted && StoppingGateway(e))).ToList();
            _report.Check(unexpected.Count == 0,
                $"{agent.Label}: no unexpected connection-scoped error since the last checkpoint{(signalled > 0 ? $" ({signalled} from the stopping gateway)" : string.Empty)}",
                $"errors: {string.Join("; ", unexpected)}");
        }

        _hubRestarted = false;
    }

    /// <summary>
    /// What a stopping gateway says to its clients before their sockets close: that their
    /// attachments are gone (overflow_resync), and, for a call it was relaying at that moment, that
    /// the call failed because its upstream closed.
    /// </summary>
    private static bool StoppingGateway(string error) =>
        error.StartsWith("overflow_resync:", StringComparison.Ordinal)
        || (error.StartsWith("internal:", StringComparison.Ordinal) && error.Contains("closed the WebSocket connection", StringComparison.Ordinal));

    private IEnumerable<string> SubscriptionsOf(ClientAgent agent) =>
        agent == _watcherA ? ["beacons", "notes", "map", "tally", "items"]
        : agent == _watcherB ? ["beacons", "notes"]
        : ["pos"];

    /// <summary>No host logged an error or a critical line since the last checkpoint.</summary>
    private void CheckLogs()
    {
        var lines = new List<string>();
        foreach (var log in _cluster.HostLogs())
        {
            using var stream = new FileStream(log, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            stream.Seek(_logOffsets.GetValueOrDefault(log), SeekOrigin.Begin);
            using var reader = new StreamReader(stream);
            while (reader.ReadLine() is { } line)
            {
                if (line.Contains(" fail: ", StringComparison.Ordinal) || line.Contains(" crit: ", StringComparison.Ordinal))
                    lines.Add($"{Path.GetFileNameWithoutExtension(log)}: {line}");
            }

            _logOffsets[log] = stream.Length;
        }

        _report.Check(lines.Count == 0, "no host logged an error", string.Join(Environment.NewLine, lines.Take(10)));
    }

    // ---- The client window: every client release in it, against a cluster that is all current. ----

    public async Task ClientWindowAsync()
    {
        _report.Section($"client window against {_cluster.Describe()}");
        var kinds = _workspace.Clients.SelectMany(static v => new[] { new ClientKind("csharp", v), new ClientKind("typescript", v) });
        var index = 0;
        foreach (var kind in kinds)
        {
            index++;
            ClientAgent? agent = null;
            try
            {
                agent = await ClientAgent.StartAsync(_workspace, kind, $"window-{index}", Logs).ConfigureAwait(false);
                await agent.ConnectAsync(_cluster.GatewayUrl, $"{Name}-window-{index}", reconnect: false).ConfigureAwait(false);
                _report.Check(agent.Protocol == 3, $"{kind.Label} (loaded {agent.LoadedVersion}) connects and negotiates protocol 3", $"negotiated {agent.Protocol}");
                const int row = 5;
                await PlaceAsync(agent, S1).ConfigureAwait(false);
                _report.Check(Ok(await CallUntilAsync(agent, "Move", ClientAgent.U(Chunk(HomeX1, row)), ClientAgent.I(1)).ConfigureAwait(false), out var moved), $"{kind.Label}: a reducer call", moved);
                await agent.SubscribeAsync("pos", "SELECT * FROM PlayerPos").ConfigureAwait(false);
                await agent.SubscribeAsync("beacons", "SELECT * FROM Beacon").ConfigureAwait(false);
                await CallUntilAsync(agent, "EarnGold", ClientAgent.I(7)).ConfigureAwait(false);
                var gold = await ProducerUntilAsync(agent, "MyGold").ConfigureAwait(false);
                _report.Check(gold == 7, $"{kind.Label}: a producer call (gold {gold})");
                _report.Check(Ok(await CallUntilAsync(agent, "RequireItem", ClientAgent.I(_checkpoint), ClientAgent.S($"item-{_checkpoint}")).ConfigureAwait(false), out var item),
                    $"{kind.Label}: a shard reducer reads the Replicated table", item);
                var (rows, _) = await agent.RowsAsync("pos").ConfigureAwait(false);
                _report.Check(rows.Any(r => r["PlayerId"] == agent.Identity), $"{kind.Label}: its subscription shows its own row");
                var border = await WaitForAsync(async () => (await agent.RowsAsync("beacons").ConfigureAwait(false)).Rows.Any(static r => r["Id"] == "2"), Settle, null).ConfigureAwait(false);
                _report.Check(border, $"{kind.Label}: its subscription shows a border-band row from the other shard");
                var walker = new Walker(agent, row) { Seq = 1 };
                if (await HandoffAsync(walker, WalkBack, S0, $"{S1} -> {S0}").ConfigureAwait(false))
                    await CheckArrivedAsync(walker, HomeX0, gold, S0).ConfigureAwait(false);
                var (_, inconsistencies) = await agent.RowsAsync("pos").ConfigureAwait(false);
                _report.Check(inconsistencies == 0, $"{kind.Label}: no delta contradicted its cache");
            }
            catch (Exception exception) when (exception is InvalidOperationException or TimeoutException or IOException)
            {
                _report.Fail($"{kind.Label} against the current server", exception.Message);
            }
            finally
            {
                if (agent is not null)
                    await agent.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    // ---- Helpers. ----

    /// <summary>Retries a call until it commits or <see cref="Settle"/> passes: mid-upgrade, a call can meet a restart or a move.</summary>
    private static Task<JsonObject> CallUntilAsync(ClientAgent agent, string reducer, params JsonObject[] args) =>
        CallUntilAsync(agent, Settle, reducer, args);

    private static async Task<JsonObject> CallUntilAsync(ClientAgent agent, TimeSpan within, string reducer, params JsonObject[] args)
    {
        var clock = Stopwatch.StartNew();
        while (true)
        {
            var answer = await agent.CallAsync(reducer, args).ConfigureAwait(false);
            if (answer["ok"]?.GetValue<bool>() == true || clock.Elapsed > within)
                return answer;
            await Task.Delay(300).ConfigureAwait(false);
        }
    }

    private static async Task<long?> ProducerUntilAsync(ClientAgent agent, string producer)
    {
        var clock = Stopwatch.StartNew();
        while (true)
        {
            var answer = await agent.ProducerAsync(producer).ConfigureAwait(false);
            if (answer["ok"]?.GetValue<bool>() == true)
                return long.Parse(answer["value"]!.GetValue<string>(), CultureInfo.InvariantCulture);
            if (clock.Elapsed > Settle)
                return null;
            await Task.Delay(300).ConfigureAwait(false);
        }
    }

    private static bool Ok(JsonObject answer, out string? why)
    {
        var ok = answer["ok"]?.GetValue<bool>() == true;
        why = ok ? null : ClientAgent.Describe(answer);
        return ok;
    }

    private static void Require(JsonObject answer, string what)
    {
        if (answer["ok"]?.GetValue<bool>() != true)
            throw new InvalidOperationException($"{what} failed: {ClientAgent.Describe(answer)}");
    }

    /// <summary>Polls <paramref name="condition"/>; with a <paramref name="what"/>, a timeout throws, otherwise it returns false.</summary>
    private static async Task<bool> WaitForAsync(Func<Task<bool>> condition, TimeSpan within, string? what)
    {
        var clock = Stopwatch.StartNew();
        while (true)
        {
            try
            {
                if (await condition().ConfigureAwait(false))
                    return true;
            }
            catch (HttpRequestException)
            {
                // The hub is between processes.
            }

            if (clock.Elapsed > within)
                return what is null ? false : throw new TimeoutException($"Timed out after {within.TotalSeconds:F0} s waiting for {what}.");
            await Task.Delay(250).ConfigureAwait(false);
        }
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var agent in _agents)
            await agent.DisposeAsync().ConfigureAwait(false);
        await _cluster.DisposeAsync().ConfigureAwait(false);
    }
}
