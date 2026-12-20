using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using MelangeDB.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MelangeDB.Cluster;

/// <summary>
/// Everything the hub role runs beyond its ordinary single-node stack: the node-link listener
/// with mutual (cluster-secret) authentication, the membership store and failure sweep, per-link
/// replication pumps shipping Replicated write sets from the hub's log, foreign-event dispatch,
/// internal identity assertions, and the handoff saga coordinator. The hub's own engine is the
/// DI-registered engine — its Global and Replicated tables are exactly the single-node tables it
/// always had, now guarded so a Partitioned touch fails with the placement rule in the message.
/// </summary>
internal sealed partial class HubRuntime : IDisposable
{
    private sealed class NodeSession
    {
        private readonly Lock _replicaGate = new();
        private long _replicaCursor = -1;
        private ulong _replicaPrev;

        public required string ServerNonce { get; init; }

        public string? NodeName { get; set; }

        public SemaphoreSlim ReplicaSignal { get; } = new(0, 1);

        public Task? ReplicaPump { get; set; }

        /// <summary>
        /// Where the pump will scan from next, and the last Replicated LSN at or before that point
        /// — the <see cref="ReplicaBatch.PrevLsn"/> of the next slice. Null when not subscribed.
        /// The two move together under one lock: a slice that claimed a predecessor its scan did
        /// not start from would let a shard apply it over a hole (too low), or skip it forever
        /// (too high, since a shard's cursor only ever reaches Replicated LSNs).
        /// </summary>
        public (ulong Cursor, ulong Prev)? ReplicaPosition()
        {
            lock (_replicaGate)
            {
                return _replicaCursor < 0 ? null : ((ulong)_replicaCursor, _replicaPrev);
            }
        }

        /// <summary>
        /// Moves the scan back for a re-subscribe that needs older records; forward requests are
        /// ignored. The subscriber's own cursor is a Replicated LSN (or a reset point, or zero), so
        /// it is the predecessor too.
        /// </summary>
        public void LowerReplicaCursor(ulong cursor)
        {
            lock (_replicaGate)
            {
                if (_replicaCursor >= 0 && (long)cursor >= _replicaCursor)
                    return;
                _replicaCursor = (long)cursor;
                _replicaPrev = cursor;
            }
        }

        /// <summary>
        /// Advances past a scanned range, unless a re-subscribe moved the scan meanwhile (its
        /// lower position stands). <paramref name="lastReplicated"/> is the range's last Replicated
        /// LSN, or null when the range had none and the predecessor is unchanged.
        /// </summary>
        public void AdvanceReplica(ulong from, ulong to, ulong? lastReplicated)
        {
            lock (_replicaGate)
            {
                if (_replicaCursor != (long)from)
                    return;
                _replicaCursor = (long)to;
                if (lastReplicated is { } lsn)
                    _replicaPrev = lsn;
            }
        }
    }

    /// <summary>An in-flight handoff saga on the coordinator; its presence alone means "still driving".</summary>
    private sealed record Saga(string HandoffId, Identity Player, ShardKey From, ShardKey To);

    private readonly IServiceProvider _services;
    private readonly MelangeEngine _engine;
    private readonly IOptionsMonitor<MelangeDbOptions> _options;
    private readonly IMembershipStore _membership;
    private readonly TimeProvider _time;
    private readonly INodeProvisioner? _provisioner;
    private readonly ILogger _logger;
    private readonly ForeignEventDispatcher _foreignEvents;
    private readonly ConcurrentDictionary<string, NodeLink> _linksByNode = new(StringComparer.Ordinal);

    /// <summary>
    /// When each node was last heard from, on the monotonic clock (<see cref="TimeProvider.GetTimestamp"/>).
    /// The death decision reads this, never the wall clock: a node's lease runs on its own monotonic
    /// clock from the moment it sent the heartbeat, so a forward jump of this hub's wall clock must
    /// not let the hub declare a node dead while its lease still holds (#214). A node with no entry
    /// (this hub restarted since it last heard) counts from <see cref="_startedTimestamp"/>.
    /// </summary>
    private readonly ConcurrentDictionary<string, long> _heardTimestamps = new(StringComparer.Ordinal);

    private readonly long _startedTimestamp;
    private readonly ConcurrentDictionary<string, Saga> _sagas = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<Identity, string> _sagasByPlayer = new();
    private readonly ConcurrentDictionary<Identity, long> _lastHandoffStartTicks = new();

    /// <summary>
    /// The hub's own record of where each transferred entity lives — written at every
    /// destination-authoritative moment, consulted before starting a boundary-triggered saga. A
    /// request naming a stale origin is dropped outright: an origin that no longer owns the
    /// entity can only be offering a stale copy, and a saga built on one re-imports the past over
    /// the present. In-memory by design — after a hub restart the node-side defenses (borrowed
    /// registry, frozen set, empty-collect abort) carry the same invariant until this map
    /// repopulates.
    /// </summary>
    private readonly ConcurrentDictionary<Identity, ShardKey> _entityOwner = new();
    private readonly CancellationTokenSource _stopped = new();
    private TcpListener? _listener;
    private Task? _acceptLoop;
    private ITimer? _sweepTimer;

    /// <summary>The fine-grained deadline check; see <see cref="CheckDeadlines"/>.</summary>
    private ITimer? _deadlineTimer;

    /// <summary>Serializes death decisions between the deadline check and the slow sweep.</summary>
    private readonly Lock _deathLock = new();

    /// <summary>
    /// When each node's link closed, on the monotonic clock, while it has not re-registered:
    /// what <see cref="Cluster"/>'s <c>FastFailoverOnLinkLoss</c> reads.
    /// </summary>
    private readonly ConcurrentDictionary<string, long> _linkLostTimestamps = new(StringComparer.Ordinal);

    /// <summary>Node names refused for a JSON-only link (EventId 1774), so a node retrying every half second is logged once.</summary>
    private readonly ConcurrentDictionary<string, byte> _formatRefusedNodes = new(StringComparer.Ordinal);
    private ITimer? _rebalanceTimer;
    private int _rebalanceMoveInFlight;
    private readonly ConcurrentDictionary<ShardKey, long> _lastShardMoveTicks = new();
    private readonly ConcurrentDictionary<string, long> _rebalanceStuckLogTicks = new(StringComparer.Ordinal);

    /// <summary>A ticket the hub is waiting on, with when it asked and which attempt this is.</summary>
    private sealed record OutstandingTicket(ProvisionTicket Ticket, DateTimeOffset RequestedAt, int Attempt);

    // Capacity state (road-to-0.2 phase 14), guarded by _capacityLock: the rebalance tick and
    // node registrations race, and ticket state is money-shaped — it must never double-spend.
    private readonly Lock _capacityLock = new();
    private OutstandingTicket? _ticket;
    private int _provisionAttempts;
    private bool _provisionGaveUp;
    private int _provisionCallInFlight;
    private readonly Dictionary<string, string> _expiredTickets = new(StringComparer.Ordinal);
    private int _scaleInInFlight;
    private long _lastScaleInTicks;
    private readonly ConcurrentDictionary<string, long> _nodeProvisionedTicks = new(StringComparer.Ordinal);
    private readonly System.Diagnostics.Metrics.Meter _capacityMeter = new("MelangeDB");
    private readonly System.Diagnostics.Metrics.Histogram<double> _provisionLatency;
    private readonly System.Diagnostics.Metrics.Counter<long> _decommissions;
    private readonly System.Diagnostics.Metrics.Histogram<double> _heartbeatGap;
    private readonly System.Diagnostics.Metrics.Counter<long> _nodesDeclaredDead;
    private readonly System.Diagnostics.Metrics.Histogram<double> _handoffDuration;
    private readonly System.Diagnostics.Metrics.Counter<long> _handoffFailed;

    /// <summary>
    /// Where the handoff saga resumes after each step's answer, and where a boundary-triggered saga
    /// starts: a few dedicated threads, not the thread pool, whose queue the saga's round trips
    /// used to wait in (phase 36).
    /// </summary>
    private readonly HandoffScheduler _handoffScheduler;

    public HubRuntime(IServiceProvider services)
    {
        _services = services;
        _engine = services.GetRequiredService<MelangeEngine>();
        _options = services.GetRequiredService<IOptionsMonitor<MelangeDbOptions>>();
        _membership = services.GetRequiredService<IMembershipStore>();
        _time = services.GetService<TimeProvider>() ?? TimeProvider.System;
        _startedTimestamp = _time.GetTimestamp();
        _provisioner = services.GetService<INodeProvisioner>();
        var loggers = services.GetService<ILoggerFactory>() ?? Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance;
        _logger = loggers.CreateLogger("MelangeDB.Cluster.Hub");
        _handoffScheduler = new HandoffScheduler("hub", _logger);
        _foreignEvents = new ForeignEventDispatcher(
            services.GetRequiredService<EventHandlerRegistry>(),
            services.GetRequiredService<IServiceScopeFactory>(),
            _options,
            _logger);
        _provisionLatency = _capacityMeter.CreateHistogram<double>(
            "melange.cluster.provision.latency",
            unit: "ms",
            description: "Time from a provision request to the ticket's named node joining membership.");
        _decommissions = _capacityMeter.CreateCounter<long>(
            "melange.cluster.decommissions",
            unit: "{node}",
            description: "DecommissionAsync calls this hub issued — scale-in and expired-ticket late arrivals alike.");
        _capacityMeter.CreateObservableGauge(
            "melange.cluster.nodes",
            () => (long)_membership.Nodes().Count(static n => n.Alive),
            unit: "{node}",
            description: "Live shard nodes in membership — the fleet size the capacity loop steers.");
        _capacityMeter.CreateObservableGauge(
            "melange.cluster.provision.outstanding",
            () =>
            {
                lock (_capacityLock)
                {
                    return _ticket is null ? 0L : 1L;
                }
            },
            unit: "{ticket}",
            description: "Provision tickets outstanding — 0 or 1 by construction.");
        _heartbeatGap = _capacityMeter.CreateHistogram<double>(
            "melange.cluster.heartbeat.gap",
            unit: "ms",
            description: "Time between consecutive heartbeats from one shard node, as the hub received them; Cluster:FailureTimeoutMs is compared against it.");
        _nodesDeclaredDead = _capacityMeter.CreateCounter<long>(
            "melange.cluster.nodes.declared_dead",
            unit: "{node}",
            description: "Shard nodes the hub declared dead, by reason: timeout, or link_lost under Cluster:FastFailoverOnLinkLoss.");
        _handoffDuration = _capacityMeter.CreateHistogram<double>(
            "melange.handoff.duration",
            unit: "ms",
            description: "A completed player transfer, from the saga's start to the origin's release answered: freeze, import, the gateway notification, and release.");
        _handoffFailed = _capacityMeter.CreateCounter<long>(
            "melange.handoff.failed",
            unit: "{handoff}",
            description: "Player transfers that did not complete, by reason: aborted (the destination refused; the player stays on the origin) or unresolved (the outcome is unknown; the player is frozen until a reconciler resolves it).");
    }

    public ClusterMetrics Metrics { get; } = new();

    /// <summary>The gateway connections' view into in-flight handoffs, keyed by player identity.</summary>
    public HandoffNotifier Handoffs { get; } = new();

    /// <summary>The per-shard load view, fed by every node's heartbeats; see <see cref="ClusterLoadView"/>.</summary>
    public ClusterLoadView Load { get; } = new();

    /// <summary>The gateway connections' view into in-flight shard drains; see <see cref="ShardMoveNotifier"/>.</summary>
    public ShardMoveNotifier ShardMoves { get; } = new();

    /// <summary>Test hook: awaited before each named drain step ("reassign", "apply").</summary>
    internal Func<string, Task>? DrainStepHook { get; set; }

    /// <summary>Test hook: runs once the owner has sealed a shard for a reap, before its membership row is removed.</summary>
    internal Func<Task>? BeforeReapRetireHook { get; set; }

    /// <summary>Whether a node provisioner is registered — the capacity seam's on/off fact.</summary>
    internal bool HasProvisioner => _provisioner is not null;

    /// <summary>The provision ticket the hub is currently waiting on, if any.</summary>
    internal ProvisionTicket? OutstandingProvision
    {
        get
        {
            lock (_capacityLock)
            {
                return _ticket?.Ticket;
            }
        }
    }

    /// <summary>
    /// True once two provision attempts failed or expired: the loop has stopped asking (EventId
    /// 1738, the <c>melange-capacity</c> health check) and a human must intervene. Cleared when a
    /// ticket-named node finally joins.
    /// </summary>
    internal bool ProvisionHasGivenUp
    {
        get
        {
            lock (_capacityLock)
            {
                return _provisionGaveUp;
            }
        }
    }

    public MelangeEngine Engine => _engine;

    public IMembershipStore Membership => _membership;

    /// <summary>The node-link listener's bound port — the configured one, or the ephemeral pick.</summary>
    public int NodeListenPort { get; private set; }

    /// <summary>Test hook: awaited before each named saga step ("import", "release").</summary>
    internal Func<string, Task>? HandoffStepHook { get; set; }

    private ClusterOptions Cluster => _options.CurrentValue.Cluster;

    public void Start()
    {
        var cluster = Cluster;
        if (string.IsNullOrEmpty(cluster.Secret))
            throw new InvalidOperationException("Cluster:Role is Hub but Cluster:Secret is empty; nodes cannot authenticate.");
        if (Cluster.ShardReplicas is < 0 or > 1)
            throw new InvalidOperationException($"Cluster:ShardReplicas is {Cluster.ShardReplicas}; this release keeps 0 or 1 warm replica per shard.");
        if (_provisioner is not null && cluster.MaxNodes < 1)
        {
            // Startup-fatal on purpose: a deployment that registered a provisioner meant to use
            // it, and every default ceiling is wrong — low silently caps a deployment that meant
            // to scale, high is a silent spending authorization.
            throw new InvalidOperationException(
                "An INodeProvisioner is registered but Cluster:MaxNodes is not set. The provisioning loop can spend " +
                "money, so its ceiling must be an explicit decision: set Cluster:MaxNodes to the largest fleet this " +
                "deployment is willing to pay for, or remove the provisioner registration to keep the fleet fixed.");
        }

        if (_provisioner is not null && cluster.ScaleInEnabled && Math.Max(1, cluster.MinNodes) > cluster.MaxNodes)
        {
            throw new InvalidOperationException(
                $"Cluster:MinNodes ({cluster.MinNodes}) exceeds Cluster:MaxNodes ({cluster.MaxNodes}); the fleet's floor " +
                "cannot sit above its ceiling.");
        }

        _engine.SetTableAccessGuard(PlacementGuards.HubAccess());
        _engine.AddCommitGuard(new HubCommitGuard(_engine.Schema));
        _engine.AddCommitObserver(new ReplicaSignaller(this));

        // Hub-executed init reducers seed the hub's own fresh engine — its Global and Replicated
        // tables. Deliberately after the guards, so a seed that reaches for a Partitioned table
        // fails with the placement rule in the message rather than writing a row the hub must not
        // own. Shard-executed ones belong to the shards and fire as each shard's engine opens.
        MelangeInitReducers.Fire(
            _engine, _services.GetRequiredService<MelangeReducerHost>(), _logger, "the hub", ReducerSite.Hub);

        if (!IPAddress.TryParse(cluster.NodeListenAddress, out var listenAddress))
        {
            throw new InvalidOperationException(
                $"Cluster:NodeListenAddress '{cluster.NodeListenAddress}' is not an IP address. Use 127.0.0.1 " +
                "(the default), 0.0.0.0 to accept nodes from other machines, or a specific interface address — " +
                "and read the docs/THREAT-MODEL.md note before widening it.");
        }

        // Read ahead of the first node's authentication, which waits for it.
        _ = HubShardStorageIdAsync();

        _listener = new TcpListener(listenAddress, cluster.NodeListenPort);
        _listener.Start();
        NodeListenPort = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _acceptLoop = Task.Run(AcceptLoopAsync);

        // The slow sweep reads membership, so it stays coarse; it exists for nodes this hub has
        // not heard from since it started. The deadline check reads only memory, so it runs fine
        // enough that a death is declared within a twentieth of the timeout of its deadline,
        // rather than anywhere up to half a timeout late (#201).
        var sweep = TimeSpan.FromMilliseconds(Math.Max(250, cluster.FailureTimeoutMs / 2));
        _sweepTimer = _time.CreateTimer(_ => SweepDeadNodes(), null, sweep, sweep);
        var deadlines = TimeSpan.FromMilliseconds(Math.Clamp(cluster.FailureTimeoutMs / 20, 25, 250));
        _deadlineTimer = _time.CreateTimer(_ => CheckDeadlines(), null, deadlines, deadlines);

        // Always armed, gated per tick on the live Cluster:RebalanceEnabled — hysteresis lives in
        // the window, the per-shard floor, and the decision rule, not in the tick rate.
        _rebalanceTimer = _time.CreateTimer(
            _ => EvaluateRebalance(), null, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1));
        LogHubStarted(_logger, NodeListenPort);
    }

    /// <summary>Mints the internal identity assertion the gateway attaches to upstream sessions.</summary>
    public string MintAssertion(
        Identity identity,
        bool isGuest,
        bool isSqlOwner,
        bool isBulkOwner,
        DateTimeOffset tokenExpiresAt,
        bool firesLifecycle,
        bool isBackupOwner = false,
        CallerClaims? claims = null)
    {
        var ttlCap = _time.GetUtcNow().AddSeconds(Cluster.AssertionTtlSeconds);
        var expires = tokenExpiresAt < ttlCap ? tokenExpiresAt : ttlCap;
        // The captured claims travel with the identity they were read alongside: a reducer running
        // on a shard node reads what the hub read off the client's real token, so claims do not
        // quietly become empty the moment a deployment clusters.
        // The TTL bounds redeeming the assertion, not the session it opens: that lives as long as
        // the client's token, as it would connected to a single node. Capping the session too
        // closed every gateway session TTL + Auth:ReauthGraceSeconds after it attached, whatever
        // the client's token said, unless the client happened to re-authenticate first.
        return InternalIdentityAssertion.Mint(
            Cluster.Secret, identity, isGuest, isSqlOwner, isBulkOwner, expires, firesLifecycle, isBackupOwner, claims,
            sessionExpiresAt: tokenExpiresAt);
    }

    /// <summary>
    /// The shard's current owner and where its websocket endpoint lives, creating and assigning
    /// the shard on first use — instances are created at runtime by playing the game.
    /// </summary>
    public (ShardAssignment Assignment, string PublicAddress) ResolveShard(ShardKey shard)
    {
        var assignment = _membership.EnsureShard(shard, _time.GetUtcNow());
        if (assignment.NodeName is null)
        {
            _membership.AssignUnowned(_time.GetUtcNow());
            assignment = _membership.GetAssignment(shard)!;
        }

        if (assignment.NodeName is null)
            throw new InvalidOperationException($"{shard} has no owner: no live shard node is registered.");
        var node = _membership.Nodes().FirstOrDefault(n => n.NodeName == assignment.NodeName)
            ?? throw new InvalidOperationException($"Node '{assignment.NodeName}' is not registered.");
        return (assignment, node.PublicAddress);
    }

    /// <summary>
    /// The explicit handoff saga: freeze on origin, import on destination, confirm, release on
    /// origin. Each half appended a marker to its own log before acknowledging, so a crash at any
    /// point recovers to exactly one owner — the origin's recovery asks this coordinator (or,
    /// failing that, the destination's log) whether the import happened. A shard with no prior
    /// assignment (the player's first entry) skips the origin half.
    /// <para>
    /// The saga resumes on the handoff threads after each step (phase 36); the caller resumes on the
    /// thread pool, so its code never runs on, or holds up, one of those few threads.
    /// </para>
    /// </summary>
    public async Task TransferPlayerAsync(Identity player, ShardKey from, ShardKey to, CancellationToken ct = default) =>
        await RunTransferAsync(player, from, to, ct).ConfigureAwait(ConfigureAwaitOptions.ForceYielding);

    /// <summary>
    /// How long the saga waits for each step's answer before treating it as lost. Tests lower it; a
    /// step that has not answered in this long fails the saga as a timeout always has.
    /// </summary>
    internal int HandoffRequestTimeoutMs { get; set; } = 15_000;

    /// <summary>Test hook: the scheduler the saga resumes on.</summary>
    internal HandoffScheduler HandoffScheduler => _handoffScheduler;

    private async Task RunTransferAsync(Identity player, ShardKey from, ShardKey to, CancellationToken ct)
    {
        if (from == to)
            return;
        var handoffId = Guid.NewGuid().ToString("n");
        if (!_sagasByPlayer.TryAdd(player, handoffId))
            throw new InvalidOperationException($"A transfer is already in flight for {player}; one entity, one saga at a time.");
        _sagas[handoffId] = new Saga(handoffId, player, from, to);
        _lastHandoffStartTicks[player] = _time.GetUtcNow().UtcTicks;
        var sagaStarted = Stopwatch.GetTimestamp();
        Metrics.HandoffStarted();
        Handoffs.NotifyStarted(player, from, to);
        var completed = false;
        var aborted = false;

        // Whether the import may be in flight. Until it is, the destination cannot hold the player,
        // so every failure before that point is a definite abort (#320); only the import step can
        // end unresolved.
        var importSent = false;
        ShardAssignment? origin = null;
        NodeLink? originLink = null;
        try
        {
            origin = _membership.GetAssignment(from);
            originLink = origin?.NodeName is { } originNode
                ? LinkOf(originNode)
                    ?? throw new InvalidOperationException(
                        $"No live link to '{originNode}', the owner of {from}; the player cannot be frozen, so the transfer cannot start.")
                : null;
            WireOp[] rows = [];
            if (origin is not null && originLink is not null)
            {
                var freezeStarted = Stopwatch.GetTimestamp();
                var frozen = await originLink.RequestAsync(
                    "handoff-freeze",
                    new HandoffFreeze(handoffId, from.Value, to.Value, origin.FencingToken, player.ToString()),
                    ct,
                    HandoffRequestTimeoutMs,
                    _handoffScheduler).ConfigureAwait(false);
                Metrics.HandoffFreeze.Record(Stopwatch.GetElapsedTime(freezeStarted));
                rows = frozen!.Value.Read<HandoffFrozenRows>()!.Rows;
            }

            var (destination, _) = ResolveShard(to);
            var destinationLink = LinkOf(destination.NodeName!)
                ?? throw new InvalidOperationException($"No live link to '{destination.NodeName}', the owner of {to}.");

            // The test hook stands in for the import step's own failures, so it counts as sent.
            importSent = true;
            if (HandoffStepHook is { } beforeImport)
                await beforeImport("import").ConfigureAwait(false);
            var importStarted = Stopwatch.GetTimestamp();
            try
            {
                await destinationLink.RequestAsync(
                    "handoff-import",
                    new HandoffImport(
                        handoffId,
                        origin is null ? HandoffMarker.NoOrigin : from.Value,
                        to.Value,
                        destination.FencingToken,
                        player.ToString(),
                        rows),
                    ct,
                    HandoffRequestTimeoutMs,
                    _handoffScheduler).ConfigureAwait(false);
            }
            catch (NodeLinkException failure) when (failure.IsPeerError)
            {
                // The destination *replied* with an error: the import definitively did not
                // persist, so aborting the origin's freeze is safe and the player stays put.
                aborted = true;
                await AbortFreezeAsync(originLink, origin, handoffId, from, ct).ConfigureAwait(false);
                LogHandoffAborted(_logger, handoffId, player.ToString(), from.Value, to.Value);
                throw;
            }
            catch (Exception)
            {
                // A timeout or link death: the destination may or may not have durably imported —
                // an ack lost in transit looks exactly like a dead node. Aborting here could make
                // two owners, so the origin's freeze deliberately STAYS: the player is writable
                // nowhere until the origin's reconciler learns the truth from the destination's
                // log and releases or aborts. Unavailable beats duplicated.
                LogHandoffUnresolved(_logger, handoffId, player.ToString(), from.Value, to.Value);
                throw;
            }

            // The destination's import is durable: it owns the player from this instant. The
            // session map flips and the gateways swap BEFORE the release is requested, so the
            // release's row deletions on the origin can never reach a client still attached there.
            Metrics.HandoffImport.Record(Stopwatch.GetElapsedTime(importStarted));
            completed = true;
            var notifyStarted = Stopwatch.GetTimestamp();
            NotifyTransferred(player, from, to);
            Metrics.HandoffNotify.Record(Stopwatch.GetElapsedTime(notifyStarted));

            if (originLink is not null && origin is not null)
            {
                if (HandoffStepHook is { } beforeRelease)
                    await beforeRelease("release").ConfigureAwait(false);
                var releaseStarted = Stopwatch.GetTimestamp();
                await originLink.RequestAsync(
                    "handoff-release",
                    new HandoffRelease(handoffId, from.Value, origin.FencingToken),
                    ct,
                    HandoffRequestTimeoutMs,
                    _handoffScheduler).ConfigureAwait(false);
                Metrics.HandoffRelease.Record(Stopwatch.GetElapsedTime(releaseStarted));
            }

            var sagaElapsed = Stopwatch.GetElapsedTime(sagaStarted);
            Metrics.HandoffSaga.Record(sagaElapsed);
            _handoffDuration.Record(sagaElapsed.TotalMilliseconds);
            LogHandoffCompleted(_logger, handoffId, player.ToString(), from.Value, to.Value);
        }
        catch (Exception failure) when (!importSent)
        {
            // Failed before the import was sent: no origin link, a freeze the origin refused (an
            // IHandoffSet that threw, an empty transfer set, a fenced owner), a freeze that timed
            // out, or a destination nobody can reach. The destination never heard of the player, so
            // it stays on the origin, and the gateway must be told, or it holds the player's calls
            // until it refuses them, forever: no reconciler reports a freeze that never landed.
            aborted = true;
            await AbortFreezeAsync(originLink, origin, handoffId, from, ct).ConfigureAwait(false);
            LogHandoffAbortedBeforeImport(_logger, handoffId, player.ToString(), from.Value, to.Value, failure);
            throw;
        }
        finally
        {
            _sagas.TryRemove(handoffId, out _);
            _sagasByPlayer.TryRemove(new KeyValuePair<Identity, string>(player, handoffId));
            Metrics.HandoffEnded(completed, aborted, unresolved: !completed && !aborted);
            if (!completed)
                _handoffFailed.Add(1, new KeyValuePair<string, object?>("reason", aborted ? "aborted" : "unresolved"));
            if (completed || aborted)
                Handoffs.NotifyClosed(player, from, to, completed);

            // An unresolved exit notifies nothing: the gateway keeps queueing until this node's
            // or the origin's reconciler learns the truth and reports it (handoff-resolved).
        }
    }

    /// <summary>
    /// Asks the origin to drop a freeze for a saga that will import nothing, best effort. The abort
    /// is idempotent, so it costs nothing when no freeze landed. When it cannot get through, a
    /// freeze that did land is the origin's reconciler's to resolve: it asks this hub, learns the
    /// destination never imported, aborts and reports it. Until then the player's calls are refused
    /// as frozen, which is a short, visible failure rather than a hang.
    /// </summary>
    private async Task AbortFreezeAsync(
        NodeLink? originLink, ShardAssignment? origin, string handoffId, ShardKey from, CancellationToken ct)
    {
        if (originLink is null || origin is null)
            return;
        try
        {
            await originLink.RequestAsync(
                "handoff-abort",
                new HandoffRelease(handoffId, from.Value, origin.FencingToken),
                ct,
                HandoffRequestTimeoutMs,
                _handoffScheduler).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The origin's reconciler covers it, as above.
        }
    }

    /// <summary>
    /// The destination-authoritative moment: application transfer listeners update the session
    /// map, and gateway observers swap the client's attachment. Listener failures are logged, not
    /// fatal — the transfer itself is already durable.
    /// </summary>
    private void NotifyTransferred(Identity player, ShardKey from, ShardKey to)
    {
        _entityOwner[player] = to;
        foreach (var listener in _services.GetServices<IShardTransferListener>())
        {
            try
            {
                listener.OnTransferred(player, from, to);
            }
            catch (Exception exception)
            {
                LogTransferListenerFailed(_logger, listener.GetType().Name, player.ToString(), exception);
            }
        }

        Handoffs.NotifyDestinationAuthoritative(player, from, to);
    }

    /// <summary>
    /// A boundary-triggered transfer request from an origin node. The hub owns hysteresis: an
    /// in-flight saga for the entity dedupes, and a start within Cluster:HandoffMinIntervalMs of
    /// the entity's previous one is suppressed (EventId 1713) — pacing across a boundary triggers
    /// a bounded number of transfers, never one per step.
    /// </summary>
    private void HandleHandoffRequest(NodeSession session, HandoffRequest request)
    {
        Metrics.HandoffRequestReceived();
        var from = new ShardKey(request.FromShard);
        var to = new ShardKey(request.ToShard);
        var assignment = _membership.GetAssignment(from);
        if (assignment is null || assignment.NodeName != session.NodeName || assignment.FencingToken != request.FencingToken)
        {
            // A previous owner's view of the world; the fencing rule, applied to triggers.
            LogHandoffRequestStale(_logger, request.PlayerHex, from.Value, session.NodeName ?? "?", assignment?.NodeName, assignment?.FencingToken ?? -1, request.FencingToken);
            return;
        }

        var player = new Identity(Convert.FromHexString(request.PlayerHex));
        if (_sagasByPlayer.ContainsKey(player))
            return; // Already moving; the saga's outcome supersedes this trigger.
        if (_entityOwner.TryGetValue(player, out var currentOwner) && currentOwner != from)
        {
            // The requesting shard is not where the last completed transfer put the entity: a
            // stale trigger (a lingering copy, a delayed sweep). A saga from a stale origin would
            // re-import the past over the present, so it never starts.
            LogHandoffRequestStale(_logger, request.PlayerHex, from.Value, session.NodeName ?? "?", $"owner {currentOwner}", -1, request.FencingToken);
            return;
        }

        var minInterval = TimeSpan.TicksPerMillisecond * Math.Max(0, Cluster.HandoffMinIntervalMs);
        if (_lastHandoffStartTicks.TryGetValue(player, out var last)
            && _time.GetUtcNow().UtcTicks - last < minInterval)
        {
            Metrics.HandoffRateLimited();
            LogHandoffRateLimited(_logger, request.PlayerHex, from.Value, to.Value, Cluster.HandoffMinIntervalMs);
            return;
        }

        LogHandoffRequested(_logger, request.PlayerHex, from.Value, to.Value);

        // Started on the handoff threads, not the pool: the saga's clock starts in it (phase 36).
        _ = _handoffScheduler.Run(async () =>
        {
            try
            {
                await RunTransferAsync(player, from, to, _stopped.Token).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Logged by the saga itself (aborted or unresolved); the trigger owes no reply.
            }
        });
    }

    /// <summary>
    /// A node's reconciler resolved a stranded saga this hub lost track of (a crash, a dead
    /// link). Released means the destination owns the entity: the session map and the gateways
    /// learn it now, late but correct — and idempotently, since the listeners' contract says so.
    /// </summary>
    private void HandleHandoffResolved(HandoffResolved resolved)
    {
        var player = new Identity(Convert.FromHexString(resolved.PlayerHex));
        var from = new ShardKey(resolved.FromShard);
        var to = new ShardKey(resolved.ToShard);
        LogHandoffResolvedRemotely(_logger, resolved.HandoffId, resolved.PlayerHex, resolved.Released, from.Value, to.Value);
        Metrics.HandoffResolvedRemotely(resolved.Released);
        if (resolved.Released)
        {
            NotifyTransferred(player, from, to);
            Handoffs.NotifyClosed(player, from, to, success: true);
        }
        else
        {
            Handoffs.NotifyClosed(player, from, to, success: false);
        }
    }

    /// <summary>
    /// Executes one reducer on the node owning <paramref name="shard"/> — the building block of a
    /// cross-shard saga. One call is one ordinary local transaction on that shard; the
    /// distributed part is only the composition, which is the application's saga to drive (and
    /// compensate). Throws when the owner is unreachable or the reducer rejects; a
    /// <see cref="NodeLinkException.IsPeerError"/> means the step definitively did not commit.
    /// </summary>
    public Task<ulong> ExecuteOnShardAsync(
        ShardKey shard, string reducer, Identity caller, object?[] arguments, CancellationToken ct = default)
    {
        var (assignment, _) = ResolveShard(shard);
        return ExecuteOnShardAsync(assignment, reducer, caller, ReducerArguments.Encode(arguments), CallSource.InProcess, CallerClaims.Empty, ct);
    }

    /// <summary>
    /// <see cref="ExecuteOnShardAsync(ShardKey, string, Identity, object?[], CancellationToken)"/>
    /// for an existing assignment, as a call from <paramref name="source"/> with
    /// <paramref name="claims"/>: the node rate limits a client call and applies the reducer's
    /// policy to it. A reducer failure on the node arrives as a <see cref="NodeLinkException"/>
    /// whose <see cref="NodeLinkException.Code"/> names it.
    /// </summary>
    internal async Task<ulong> ExecuteOnShardAsync(
        ShardAssignment assignment,
        string reducer,
        Identity caller,
        ReadOnlyMemory<byte> arguments,
        CallSource source,
        CallerClaims claims,
        CancellationToken ct)
    {
        var link = LinkOf(assignment.NodeName!)
            ?? throw new InvalidOperationException($"No live link to '{assignment.NodeName}', the owner of {assignment.Shard}.");
        var reply = await link.RequestAsync(
            "shard-execute",
            new ShardExecute(
                assignment.Shard.Value,
                assignment.FencingToken,
                reducer,
                caller.ToString(),
                Convert.ToBase64String(arguments.Span),
                source.ClientOriginated,
                source.CallerIsGuest,
                claims.Count == 0 ? null : [.. claims.AsPairs()]),
            ct).ConfigureAwait(false);
        return reply!.Value.Read<ShardExecuteReply>()!.Lsn;
    }

    /// <summary>
    /// Hands one group of a fanned-out bulk batch to the node owning <paramref name="shard"/>, as
    /// one transaction on that shard's engine. The group is single-shard by this hub's reckoning;
    /// the receiver re-resolves every row against its own strategy before writing, because this
    /// hub's reckoning is exactly the thing that can be wrong.
    /// <para>
    /// <c>Bulk:CreateShards</c> is enforced by the caller, so a shard with no assignment reaches
    /// here only when creating one was opted into — which is what makes <see cref="ResolveShard"/>
    /// (create-on-first-use) the right resolver at this point and the wrong one before it.
    /// </para>
    /// </summary>
    /// <summary>
    /// Creates <paramref name="shard"/> if it does not exist and makes sure its owner has it open
    /// before returning — the drain's <c>assignments-apply</c> push, reused.
    /// <para>
    /// Without the push, creating a shard and writing to it in the same breath races the owner's
    /// heartbeat: membership records the assignment immediately, the node learns of it up to one
    /// heartbeat later, and a message arriving in between is refused as "this node does not own
    /// that shard". A bake is exactly the caller that does both in the same breath.
    /// </para>
    /// </summary>
    internal async Task EnsureShardOpenAsync(ShardKey shard, CancellationToken ct = default)
    {
        var (assignment, _) = ResolveShard(shard);
        if (LinkOf(assignment.NodeName!) is not { } link)
            return;
        await link.RequestAsync(
            "assignments-apply",
            new AssignmentsApply(AssignmentsDto(assignment.NodeName!)),
            ct,
            Math.Max(30_000, Cluster.DrainQueueTimeoutMs)).ConfigureAwait(false);
    }

    internal async Task<ShardBulkReply> BulkToShardAsync(
        ShardKey shard, Identity caller, BulkRowDto[] rows, CancellationToken ct = default)
    {
        var (assignment, _) = ResolveShard(shard);
        var link = LinkOf(assignment.NodeName!)
            ?? throw new InvalidOperationException($"No live link to '{assignment.NodeName}', the owner of {shard}.");
        var reply = await link.RequestAsync(
            "shard-bulk",
            new ShardBulk(shard.Value, assignment.FencingToken, caller.ToString(), rows),
            ct).ConfigureAwait(false);
        return reply!.Value.Read<ShardBulkReply>()!;
    }

    private readonly ConcurrentDictionary<ShardKey, byte> _drainsInFlight = new();

    /// <summary>
    /// The planned drain — the node-death reassignment path made polite (road-to-0.2 phase 13).
    /// In order: gateways start queueing the shard's calls (and mute their origin attachments, so
    /// the quiesce's socket closures never surface as client errors); the origin quiesces the
    /// shard — fresh snapshot, engine closed — under its current fencing token; membership moves
    /// the shard to the destination under a bumped token; the destination is pushed its
    /// assignments and opens the shard by ordinary recovery (the push is a fast path — the
    /// membership record is already the truth, and a missed push means the destination opens on
    /// its own next heartbeat); gateways swap, re-scope subscriptions, and flush. On any failure
    /// before the reassign, the origin is told to abandon the drain and reopens; a hub death
    /// mid-drain heals by the origin's draining-mark expiry. The shard is writable on at most one
    /// node at every instant: it is closed on the origin before the destination ever learns of it.
    /// </summary>
    /// <summary>
    /// Removes a shard that holds nothing of its own: the owner verifies and closes it, the hub
    /// forgets the assignment, and only then is the directory deleted. The counterpart
    /// <c>EnsureShard</c> never had; reached from a host through
    /// <c>MelangeClusterCoordinator.ReapShardAsync</c>.
    /// <para>
    /// Deliberately a host API and not an endpoint. This is the one cluster operation that
    /// destroys durable state, and a new authenticated wire surface for it would drag the whole
    /// gating ladder behind it for a call an operator makes by hand; direct callers are the host's
    /// own code, the same line <c>BulkInsert</c> draws.
    /// </para>
    /// <para>
    /// <b>Ordering is the crash-safety story, and the destruction goes last.</b> Three steps:
    /// the owner seals and closes the shard, the membership row is removed, the owner deletes the
    /// directory. Everything before the removal is undoable — the directory is untouched, so an
    /// interruption leaves a shard that is still owned and still openable, and the owner's reap
    /// mark expires into exactly that. The removal is what retires the originator, and it happens
    /// while the data is still there: destroying first would leave a window where the membership
    /// row survives its directory, and <c>ApplyAssignments</c> would open a fresh empty engine
    /// under the same originator — re-minting ids that transfers have already carried to other
    /// shards. After the removal, a lost delete strands a directory nobody owns, which is garbage
    /// and is logged as garbage. The originator is never re-issued either way: ids minted under it
    /// outlive the shard.
    /// </para>
    /// <para>
    /// Returns false when the owner refuses, which is an ordinary outcome rather than an error:
    /// the caller is working from a sampled view and the owner holds the truth. The refusal is
    /// logged with its reason.
    /// </para>
    /// </summary>
    public async Task<bool> ReapShardAsync(ShardKey shard, CancellationToken ct = default)
    {
        var assignment = _membership.GetAssignment(shard)
            ?? throw new InvalidOperationException($"{shard} was never created; there is nothing to reap.");
        if (assignment.NodeName is not { } owner)
        {
            throw new InvalidOperationException(
                $"{shard} has no owner, so no node can confirm it is empty. Let it be assigned first — an unowned "
                + "shard's directory is still somewhere, and the hub does not know where.");
        }

        var link = LinkOf(owner)
            ?? throw new InvalidOperationException(
                $"No live link to '{owner}', the owner of {shard}. A reap needs the owner to check and delete; a dead "
                + "owner is the failure detector's job.");

        // One at a time, and never alongside a drain: both decide where the shard ends up.
        if (!_drainsInFlight.TryAdd(shard, 0))
            throw new InvalidOperationException($"{shard} is already being drained or reaped; one outcome at a time.");

        try
        {
            var stepTimeoutMs = Math.Max(30_000, Cluster.DrainQueueTimeoutMs);
            var response = await link.RequestAsync(
                "shard-reap", new ShardReap(shard.Value, assignment.FencingToken), ct, stepTimeoutMs).ConfigureAwait(false);
            var reply = response?.Read<ShardReapReply>()
                ?? throw new InvalidOperationException($"'{owner}' returned no answer for the reap of {shard}.");
            if (!reply.Reaped)
            {
                LogShardReapRefused(_logger, shard.Value, owner, reply.Refusal ?? "no reason given");
                return false;
            }

            if (BeforeReapRetireHook is { } beforeRetire)
                await beforeRetire().ConfigureAwait(false);

            // The shard is sealed and closed but still on disk. Retiring the row here is what makes
            // the originator unreachable before anything is destroyed. With shard storage elsewhere,
            // not if the shard moved while the owner was deciding: its new owner may be serving it,
            // and the delete below removes everything up to the term the reap was decided under.
            // Under the death lock, which is what moves a shard without being asked.
            if (Cluster.ShardStorage == ShardStorageKind.FileSystem)
            {
                _membership.RemoveShard(shard);
            }
            else
            {
                lock (_deathLock)
                {
                    if (_membership.GetAssignment(shard)?.FencingToken != assignment.FencingToken)
                    {
                        LogShardReapRefused(_logger, shard.Value, owner, "the shard was reassigned while the reap was being decided");
                        return false;
                    }

                    _membership.RemoveShard(shard);
                }
            }

            // A reaped shard never reports again, and freshness only ages a sample out of the
            // holding-nothing list — Snapshot() and the observable gauges would go on publishing a
            // shard that does not exist, and would grow by one world per reap.
            Load.Forget(shard);

            // Now the data. A failure here is loud and leaves recoverable garbage, not a collision,
            // so it is logged rather than thrown: the shard is already out of the cluster, and
            // reporting the reap as failed would say something untrue about the state it left.
            try
            {
                var deleted = await link.RequestAsync(
                    "shard-reap-delete", new ShardReapDelete(shard.Value, assignment.FencingToken), ct, stepTimeoutMs).ConfigureAwait(false);
                if (deleted?.Read<ShardReapReply>() is { Reaped: false } refusal)
                    LogShardReapDeleteFailed(_logger, shard.Value, owner, refusal.Refusal ?? "no reason given");
            }
            catch (Exception exception)
            {
                LogShardReapDeleteFailed(_logger, shard.Value, owner, exception.Message);
            }

            LogShardReaped(_logger, shard.Value, owner);
            return true;
        }
        finally
        {
            _drainsInFlight.TryRemove(shard, out _);
        }
    }

    public async Task DrainShardAsync(ShardKey shard, string? destinationNode = null, CancellationToken ct = default)
    {
        var assignment = _membership.GetAssignment(shard)
            ?? throw new InvalidOperationException($"{shard} was never created; nothing to drain.");
        if (assignment.NodeName is not { } origin)
            throw new InvalidOperationException($"{shard} has no owner; it needs assignment, not a drain.");
        var destination = destinationNode
            ?? LeastLoadedNodeExcept(origin)
            ?? throw new InvalidOperationException($"No live node other than '{origin}' can take {shard}.");
        if (destination == origin)
            throw new InvalidOperationException($"{shard} already lives on '{destination}'; a drain to the current owner is refused rather than silently done.");
        if (!_membership.Nodes().Any(n => n.NodeName == destination && n.Alive))
            throw new InvalidOperationException($"Node '{destination}' is not registered and alive; a drain must never assign to a corpse.");
        var originLink = LinkOf(origin)
            ?? throw new InvalidOperationException(
                $"No live link to '{origin}', the owner of {shard}. A planned drain needs a cooperative origin — a dead origin is the failure detector's job, not the drain's.");
        if (!_drainsInFlight.TryAdd(shard, 0))
            throw new InvalidOperationException($"A drain of {shard} is already in flight; one shard, one drain at a time.");

        Metrics.DrainStarted();
        ShardMoves.NotifyStarted(shard);
        var quiesced = false;
        try
        {
            // Quiesce and recovery scale with shard size; the link's default request timeout does
            // not. The queue cap is the deployment's statement of drain patience, so borrow it.
            var stepTimeoutMs = Math.Max(30_000, Cluster.DrainQueueTimeoutMs);
            var quiesceStarted = Stopwatch.GetTimestamp();
            await originLink.RequestAsync(
                "shard-drain", new ShardDrain(shard.Value, assignment.FencingToken), ct, stepTimeoutMs).ConfigureAwait(false);
            quiesced = true;
            var quiesceMs = Stopwatch.GetElapsedTime(quiesceStarted).TotalMilliseconds;

            if (DrainStepHook is { } beforeReassign)
                await beforeReassign("reassign").ConfigureAwait(false);
            var next = _membership.Reassign(shard, destination, _time.GetUtcNow());

            if (DrainStepHook is { } beforeApply)
                await beforeApply("apply").ConfigureAwait(false);
            var openStarted = Stopwatch.GetTimestamp();
            if (LinkOf(destination) is { } destinationLink)
            {
                try
                {
                    await destinationLink.RequestAsync(
                        "assignments-apply", new AssignmentsApply(AssignmentsDto(destination)), ct, stepTimeoutMs).ConfigureAwait(false);
                }
                catch (Exception exception)
                {
                    // Fast path only: membership already records the move, so the destination
                    // opens the shard on its own next heartbeat and the gateways' connect
                    // retries ride out the gap.
                    LogDrainApplyPushFailed(_logger, shard.Value, destination, exception.Message);
                }
            }

            var openMs = Stopwatch.GetElapsedTime(openStarted).TotalMilliseconds;
            ShardMoves.NotifyMoved(shard);
            Metrics.DrainEnded(completed: true);

            // Every completed drain — operator or loop — starts the shard's move floor, so the
            // loop cannot immediately re-move what an operator just placed.
            _lastShardMoveTicks[shard] = _time.GetUtcNow().UtcTicks;
            LogDrainCompleted(_logger, shard.Value, origin, destination, next.FencingToken, quiesceMs, openMs);
        }
        catch (Exception exception)
        {
            if (quiesced)
            {
                // Quiesced but never reassigned: hand the shard back. Best effort — if this
                // notify is lost too, the origin's draining mark expires and the shard reopens on
                // an ordinary heartbeat, which is the same conclusion arrived at slower.
                try
                {
                    await originLink.NotifyAsync(
                        "shard-drain-abort", new ShardDrainAbort(shard.Value), CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception)
                {
                }
            }

            ShardMoves.NotifyFailed(shard);
            Metrics.DrainEnded(completed: false);
            LogDrainFailed(_logger, shard.Value, origin, destination, exception.Message);
            throw;
        }
        finally
        {
            _drainsInFlight.TryRemove(shard, out _);
        }
    }

    /// <summary>
    /// One rebalance tick (road-to-0.2 phase 13). The decision rule, in full: a node is hot when
    /// the sum of its shards' sustained write-lock utilizations over
    /// <c>Cluster:RebalanceWindowSeconds</c> exceeds <c>Cluster:RebalanceHotUtilization</c> — and
    /// only shards whose history covers the whole window count, so a spike is never mistaken for
    /// sustained. The move is the largest-load shard on the hottest node that lowers the pair's
    /// maximum by at least <c>Cluster:RebalanceMinGain</c> of the origin's load, sent to the
    /// least-loaded live node (see <see cref="ChooseRebalanceMove"/>). That rule is the anti-flap
    /// core: relocating a whole hotspot to an emptier node gains nothing, so the loop refuses
    /// moves that merely shuffle. Layered on top: the per-shard move floor
    /// (<c>Cluster:ShardMoveMinIntervalMs</c>), one automatic move in flight at a time, and a hot
    /// node the rule cannot help is logged (rate-limited), never churned — the single-shard case
    /// being the granularity ceiling the design record warns about.
    /// </summary>
    private void EvaluateRebalance()
    {
        try
        {
            var cluster = Cluster;
            var now = _time.GetUtcNow();

            // Ticket bookkeeping never freezes: an expiry must be noticed even while a move is in
            // flight or the loop has been toggled off mid-episode.
            SweepProvisionTicket(cluster, now);

            // Nor does replica placement: it is availability, not balance.
            PlaceReplicas(cluster);

            if (!cluster.RebalanceEnabled
                || Interlocked.CompareExchange(ref _rebalanceMoveInFlight, 0, 0) != 0
                || Interlocked.CompareExchange(ref _scaleInInFlight, 0, 0) != 0
                || !_drainsInFlight.IsEmpty)
            {
                return;
            }

            var window = TimeSpan.FromSeconds(Math.Max(1, cluster.RebalanceWindowSeconds));
            var live = _membership.Nodes()
                .Where(static n => n.Alive)
                .Select(static n => n.NodeName)
                .ToHashSet(StringComparer.Ordinal);
            if (live.Count == 0)
                return;

            var byNode = _membership.AllAssignments()
                .Where(a => a.NodeName is not null && live.Contains(a.NodeName))
                .GroupBy(static a => a.NodeName!, StringComparer.Ordinal)
                .ToDictionary(static g => g.Key, static g => g.Select(static a => a.Shard).ToList(), StringComparer.Ordinal);

            var shardUtilization = new Dictionary<ShardKey, double>();
            var nodeUtilization = live.ToDictionary(static node => node, static _ => 0d, StringComparer.Ordinal);
            var partiallyObserved = new HashSet<string>(StringComparer.Ordinal);
            var fullCoverage = true;
            foreach (var (node, shards) in byNode)
            {
                foreach (var shard in shards)
                {
                    if (Load.SustainedUtilization(shard, window, now) is { } sustained)
                    {
                        shardUtilization[shard] = sustained;
                        nodeUtilization[node] += sustained;
                    }
                    else
                    {
                        // A shard without whole-window history makes the fleet's aggregate an
                        // underestimate — hot decisions tolerate that (they only need the covered
                        // shards to be hot); the cold decision must not act on it, and neither may
                        // target selection: see LeastLoadedObservedTarget.
                        fullCoverage = false;
                        partiallyObserved.Add(node);
                    }
                }
            }

            var hottest = nodeUtilization.OrderByDescending(static pair => pair.Value).ThenBy(static pair => pair.Key, StringComparer.Ordinal).First();
            if (hottest.Value <= cluster.RebalanceHotUtilization)
            {
                // Episode over: the pressure receded without (or after) provisioning. A fresh
                // episode gets a fresh attempt budget; an outstanding ticket keeps its count.
                lock (_capacityLock)
                {
                    if (_ticket is null && !_provisionGaveUp)
                        _provisionAttempts = 0;
                }

                EvaluateScaleIn(cluster, live, byNode, nodeUtilization, fullCoverage, now);
                return;
            }

            var origin = hottest.Key;
            var originShards = byNode.GetValueOrDefault(origin) ?? [];
            if (live.Count >= 2 && originShards.Count > 1
                && LeastLoadedObservedTarget(nodeUtilization, origin, partiallyObserved) is { } target)
            {
                var floorTicks = TimeSpan.TicksPerMillisecond * Math.Max(0, cluster.ShardMoveMinIntervalMs);
                var candidate = ChooseRebalanceMove(
                    originShards,
                    shardUtilization,
                    hottest.Value,
                    target.Value,
                    cluster.RebalanceMinGain,
                    shard => !_lastShardMoveTicks.TryGetValue(shard, out var moved) || now.UtcTicks - moved >= floorTicks);
                if (candidate is { } moving)
                {
                    LogRebalanceMoving(
                        _logger, moving.Value, origin, hottest.Value, target.Key, target.Value, shardUtilization[moving]);
                    Interlocked.Exchange(ref _rebalanceMoveInFlight, 1);
                    _ = Task.Run(async () =>
                    {
                        try
                        {
                            await DrainShardAsync(moving, target.Key, _stopped.Token).ConfigureAwait(false);
                        }
                        catch (Exception)
                        {
                            // DrainShardAsync already logged the failure (1725) and handed the shard back.
                        }
                        finally
                        {
                            Interlocked.Exchange(ref _rebalanceMoveInFlight, 0);
                        }
                    });
                    return;
                }

                if (ShouldLogStuck(origin, now, cluster.ShardMoveMinIntervalMs))
                    LogRebalanceNoFit(_logger, origin, hottest.Value, target.Key, target.Value);
            }
            else if (live.Count >= 2 && originShards.Count <= 1 && ShouldLogStuck(origin, now, cluster.ShardMoveMinIntervalMs))
            {
                LogRebalanceSingleShardHot(_logger, origin, hottest.Value, originShards.Count == 1 ? originShards[0].Value : 0);
            }

            // The loop's first move — rearranging the nodes it has — is unavailable this tick.
            // The second move exists only behind the capacity seam.
            EvaluateScaleOut(cluster, live, byNode, nodeUtilization, hottest.Value, now);
        }
        catch (Exception exception)
        {
            LogRebalanceEvaluationFailed(_logger, exception.Message);
        }
    }

    /// <summary>
    /// Which of the hot node's shards to send to the target, or null for none. Moving a shard of
    /// load <c>s</c> leaves the pair's maximum at <c>max(origin - s, target + s)</c>; the move must
    /// lower it by at least <paramref name="minGain"/> of <paramref name="origin"/>. Of the shards
    /// that qualify, outside their move floor, the largest goes.
    /// <para>
    /// A strict improvement alone is not enough. Once two nodes are near level, a shard with
    /// almost no load still improves the maximum by a sliver, and loads that small are noise: a
    /// shard nobody writes to holds its write lock for its own load sampling, and that reads as a
    /// few microseconds of utilization. The loop moved such shards for a gain of 0.004%, paying a
    /// drain for nothing.
    /// </para>
    /// </summary>
    internal static ShardKey? ChooseRebalanceMove(
        IEnumerable<ShardKey> originShards,
        IReadOnlyDictionary<ShardKey, double> shardUtilization,
        double origin,
        double target,
        double minGain,
        Func<ShardKey, bool> outsideMoveFloor)
    {
        var required = Math.Max(0, minGain) * origin;
        return originShards
            .Where(shard => shardUtilization.GetValueOrDefault(shard) > 0)
            .Where(outsideMoveFloor)
            .Where(shard =>
            {
                var load = shardUtilization[shard];
                var after = Math.Max(origin - load, target + load);
                return after < origin && origin - after >= required;
            })
            .OrderByDescending(shard => shardUtilization[shard])
            .Select(static shard => (ShardKey?)shard)
            .FirstOrDefault();
    }

    /// <summary>
    /// The node a rebalance move may land on: the least-loaded live node other than the origin,
    /// among nodes whose every shard has whole-window history. A node with a shard of unknown load
    /// is not a node with no load. Counting it as zero made a node whose heartbeat ran late, or
    /// that had just received a shard, look idle, and the loop moved a hot shard onto an equally
    /// hot node (#204). A node with no shards at all is fully observed, so a freshly provisioned
    /// node is still a target. Null when no node qualifies; the move then waits a tick.
    /// </summary>
    internal static KeyValuePair<string, double>? LeastLoadedObservedTarget(
        IReadOnlyDictionary<string, double> nodeUtilization, string origin, IReadOnlySet<string> partiallyObserved)
    {
        foreach (var pair in nodeUtilization
                     .Where(pair => pair.Key != origin && !partiallyObserved.Contains(pair.Key))
                     .OrderBy(static pair => pair.Value)
                     .ThenBy(static pair => pair.Key, StringComparer.Ordinal))
        {
            return pair;
        }

        return null;
    }

    /// <summary>A stuck-hot situation persists across ticks; its warning repeats on the move floor's cadence, not per second.</summary>
    private bool ShouldLogStuck(string node, DateTimeOffset now, int minIntervalMs)
    {
        var cadence = TimeSpan.TicksPerMillisecond * Math.Max(1_000, minIntervalMs);
        var last = _rebalanceStuckLogTicks.GetValueOrDefault(node);
        if (now.UtcTicks - last < cadence)
            return false;
        _rebalanceStuckLogTicks[node] = now.UtcTicks;
        return true;
    }

    /// <summary>
    /// The loop's second move (road-to-0.2 phase 14): obtain one more node through the capacity
    /// seam. Taken only when the first move is unavailable — every live node sustained-hot — and
    /// bounded twice over: never past <c>Cluster:MaxNodes</c>, and never while a ticket is already
    /// outstanding or the loop has given up (EventId 1738). A fleet where shards no longer
    /// outnumber nodes is refused too: a new node that cannot receive a whole shard is spend
    /// without relief, the granularity ceiling wearing its capacity face.
    /// </summary>
    private void EvaluateScaleOut(
        ClusterOptions cluster,
        HashSet<string> live,
        Dictionary<string, List<ShardKey>> byNode,
        Dictionary<string, double> nodeUtilization,
        double hottestUtilization,
        DateTimeOffset now)
    {
        if (_provisioner is null)
            return;
        if (nodeUtilization.Count == 0 || nodeUtilization.Values.Any(utilization => utilization <= cluster.RebalanceHotUtilization))
            return;

        var totalShards = byNode.Values.Sum(static shards => shards.Count);
        if (totalShards <= live.Count)
        {
            if (ShouldLogStuck("(capacity-granularity)", now, cluster.ShardMoveMinIntervalMs))
                LogProvisionSkippedGranularity(_logger, live.Count, totalShards);
            return;
        }

        if (live.Count >= cluster.MaxNodes)
        {
            if (ShouldLogStuck("(capacity-ceiling)", now, cluster.ShardMoveMinIntervalMs))
                LogProvisionAtCeiling(_logger, live.Count, cluster.MaxNodes, hottestUtilization);
            return;
        }

        int attempt;
        lock (_capacityLock)
        {
            if (_provisionGaveUp || _ticket is not null || _provisionCallInFlight != 0 || _provisionAttempts >= 2)
                return;
            _provisionCallInFlight = 1;
            attempt = _provisionAttempts + 1;
        }

        var request = new CapacityRequest(
            live.Count,
            cluster.MaxNodes,
            $"every live node sustained-hot over Cluster:RebalanceWindowSeconds ({cluster.RebalanceWindowSeconds}s), " +
            $"hottest at {hottestUtilization:P0}; fleet {live.Count} of Cluster:MaxNodes {cluster.MaxNodes}");
        _ = Task.Run(() => RequestNodeIsolatedAsync(request, attempt, cluster.ProvisionTicketTimeoutMs));
    }

    /// <summary>
    /// The provisioner call, isolated: never on the loop's tick thread, bounded by the ticket
    /// timeout, and a throw counts as a spent attempt — user code on this seam can degrade the
    /// fleet to fixed, never the hub to dead.
    /// </summary>
    private async Task RequestNodeIsolatedAsync(CapacityRequest request, int attempt, int timeoutMs)
    {
        try
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(_stopped.Token);
            cts.CancelAfter(Math.Max(1_000, timeoutMs));
            var ticket = await _provisioner!.RequestNodeAsync(request, cts.Token).ConfigureAwait(false);
            lock (_capacityLock)
            {
                _provisionAttempts = attempt;
                _ticket = new OutstandingTicket(ticket, _time.GetUtcNow(), attempt);
            }

            Metrics.ProvisionRequested();
            LogProvisionTicketIssued(_logger, ticket.TicketId, ticket.NodeName, attempt, request.Reason);
        }
        catch (Exception exception)
        {
            bool gaveUp;
            lock (_capacityLock)
            {
                _provisionAttempts = attempt;
                gaveUp = _provisionGaveUp = attempt >= 2;
            }

            LogProvisionerCallFailed(_logger, "RequestNodeAsync", exception.Message);
            if (gaveUp)
                LogProvisionGaveUp(_logger, attempt);
        }
        finally
        {
            lock (_capacityLock)
            {
                _provisionCallInFlight = 0;
            }
        }
    }

    /// <summary>
    /// Expires an outstanding ticket whose named node never joined. The first expiry leaves the
    /// attempt budget open, so the loop re-requests exactly once if the pressure persists; the
    /// second latches the give-up alert — money is involved, and the posture on repeated failure
    /// is <em>tell a human</em>, never <em>keep trying</em>. The expired name is remembered: an
    /// instance limping in later is surplus, not capacity (see <see cref="OnNodeRegistered"/>).
    /// </summary>
    private void SweepProvisionTicket(ClusterOptions cluster, DateTimeOffset now)
    {
        OutstandingTicket? outstanding;
        lock (_capacityLock)
        {
            outstanding = _ticket;
        }

        if (outstanding is null)
            return;

        // Fulfillment by membership, not only by the registration hook: the node may have joined
        // in the instant between the provisioner returning its ticket and the hub recording it —
        // registration would have checked the slot before the slot existed. The tick notices.
        if (_membership.Nodes().Any(n => n.Alive && n.NodeName == outstanding.Ticket.NodeName))
        {
            var fulfilled = false;
            lock (_capacityLock)
            {
                if (ReferenceEquals(_ticket, outstanding))
                {
                    _ticket = null;
                    _provisionAttempts = 0;
                    _provisionGaveUp = false;
                    fulfilled = true;
                }
            }

            if (fulfilled)
            {
                _nodeProvisionedTicks[outstanding.Ticket.NodeName] = now.UtcTicks;
                var latencyMs = (now - outstanding.RequestedAt).TotalMilliseconds;
                _provisionLatency.Record(latencyMs);
                Metrics.ProvisionFulfilled();
                LogProvisionFulfilled(_logger, outstanding.Ticket.NodeName, outstanding.Ticket.TicketId, latencyMs);
            }

            return;
        }

        if (now - outstanding.RequestedAt <= TimeSpan.FromMilliseconds(Math.Max(1_000, cluster.ProvisionTicketTimeoutMs)))
            return;

        var expired = false;
        var gaveUp = false;
        lock (_capacityLock)
        {
            if (ReferenceEquals(_ticket, outstanding))
            {
                _ticket = null;
                _expiredTickets[outstanding.Ticket.NodeName] = outstanding.Ticket.TicketId;
                gaveUp = _provisionGaveUp = outstanding.Attempt >= 2;
                expired = true;
            }
        }

        if (!expired)
            return;
        Metrics.ProvisionExpired();
        LogProvisionTicketExpired(
            _logger, outstanding.Ticket.TicketId, outstanding.Ticket.NodeName, cluster.ProvisionTicketTimeoutMs, outstanding.Attempt);
        if (gaveUp)
            LogProvisionGaveUp(_logger, outstanding.Attempt);
    }

    /// <summary>
    /// Capacity bookkeeping on every node registration. A node fulfilling the outstanding ticket
    /// clears the whole episode — attempts, give-up latch — and records the provision latency. A
    /// node named by an <em>expired</em> ticket is the at-least-once contract's surplus: if
    /// registration handed it nothing it is decommissioned (fencing already guarantees it can
    /// write nothing it was never assigned); if unowned shards existed and registration gave it
    /// some, capacity arrived late but arrived, and it stays.
    /// </summary>
    private void OnNodeRegistered(string nodeName)
    {
        OutstandingTicket? fulfilled;
        string? expiredTicketId = null;
        lock (_capacityLock)
        {
            if (_ticket is { } ticket && ticket.Ticket.NodeName == nodeName)
            {
                fulfilled = ticket;
                _ticket = null;
                _provisionAttempts = 0;
                _provisionGaveUp = false;
            }
            else
            {
                fulfilled = null;
                _expiredTickets.Remove(nodeName, out expiredTicketId);
            }
        }

        if (fulfilled is { } issued)
        {
            _nodeProvisionedTicks[nodeName] = _time.GetUtcNow().UtcTicks;
            var latencyMs = (_time.GetUtcNow() - issued.RequestedAt).TotalMilliseconds;
            _provisionLatency.Record(latencyMs);
            Metrics.ProvisionFulfilled();
            LogProvisionFulfilled(_logger, nodeName, issued.Ticket.TicketId, latencyMs);
            return;
        }

        if (expiredTicketId is null)
            return;

        if (_membership.AssignmentsFor(nodeName).Count > 0)
        {
            LogProvisionLateArrivalKept(_logger, nodeName, expiredTicketId);
            return;
        }

        LogProvisionLateArrivalDecommissioned(_logger, nodeName, expiredTicketId);
        _ = Task.Run(() => DecommissionIsolatedAsync(nodeName));
    }

    /// <summary>The decommission call, isolated the same way as the request call.</summary>
    private async Task DecommissionIsolatedAsync(string nodeName)
    {
        Metrics.DecommissionRequested();
        _decommissions.Add(1);
        try
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(_stopped.Token);
            cts.CancelAfter(Math.Max(1_000, Cluster.ProvisionTicketTimeoutMs));
            await _provisioner!.DecommissionAsync(nodeName, cts.Token).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            LogProvisionerCallFailed(_logger, "DecommissionAsync", exception.Message);
        }
    }

    /// <summary>
    /// Scale-in (road-to-0.2 phase 14), evaluated only when nothing is hot: when the fleet's
    /// aggregate sustained load would fit under <c>Cluster:RebalanceColdUtilization</c> on one
    /// node fewer, the emptiest live node is consolidated away and handed back to the
    /// provisioner. Behind its own switch, floored by <c>Cluster:MinNodes</c>, refused on partial
    /// load-view coverage (never consolidate on an underestimate), and paced by
    /// <c>Cluster:ScaleInCooldownMs</c> — which also exempts freshly provisioned nodes, because
    /// the newest node is the emptiest by definition and the two fleet moves must never take
    /// turns.
    /// </summary>
    private void EvaluateScaleIn(
        ClusterOptions cluster,
        HashSet<string> live,
        Dictionary<string, List<ShardKey>> byNode,
        Dictionary<string, double> nodeUtilization,
        bool fullCoverage,
        DateTimeOffset now)
    {
        if (_provisioner is null || !cluster.ScaleInEnabled || !fullCoverage)
            return;
        if (live.Count <= Math.Max(1, cluster.MinNodes))
            return;

        // Consolidation only in a fully connected fleet: a membership-alive node the hub cannot
        // reach is either dying (a decommission still settling toward the failure sweep) or
        // partitioned — either way the fleet is in flux, and scale-in is the one move with no
        // urgency whatsoever.
        if (live.Any(node => LinkOf(node) is null))
            return;
        lock (_capacityLock)
        {
            if (_ticket is not null)
                return;
        }

        var cooldownTicks = TimeSpan.TicksPerMillisecond * Math.Max(0, cluster.ScaleInCooldownMs);
        if (now.UtcTicks - Interlocked.Read(ref _lastScaleInTicks) < cooldownTicks)
            return;

        var aggregate = nodeUtilization.Values.Sum();
        var remainder = aggregate / (live.Count - 1);
        if (remainder >= cluster.RebalanceColdUtilization)
            return;

        var victim = nodeUtilization
            .Where(pair => now.UtcTicks - _nodeProvisionedTicks.GetValueOrDefault(pair.Key) >= cooldownTicks)
            .Where(pair => LinkOf(pair.Key) is not null)
            .OrderBy(static pair => pair.Value)
            .ThenBy(static pair => pair.Key, StringComparer.Ordinal)
            .Select(static pair => (string?)pair.Key)
            .FirstOrDefault();
        if (victim is null || Interlocked.CompareExchange(ref _scaleInInFlight, 1, 0) != 0)
            return;

        LogScaleInStarting(
            _logger, victim, nodeUtilization[victim], aggregate, live.Count, remainder,
            cluster.RebalanceColdUtilization, byNode.GetValueOrDefault(victim)?.Count ?? 0);
        _ = Task.Run(() => ConsolidateAsync(victim));
    }

    /// <summary>
    /// One consolidation session: drain the victim's shards onto the rest one at a time — phase
    /// 13 drains, nothing new touches a shard — re-checking the cold condition before every drain
    /// and once more at the last moment, because decommissioning a node the loop now needs is the
    /// one mistake players would see. Aborting is free at every step: a partially drained node is
    /// just an emptier node, and the loop's ordinary rules take it from there.
    /// </summary>
    private async Task ConsolidateAsync(string victim)
    {
        try
        {
            var cluster = Cluster;
            var budget = Math.Max(4, 2 * _membership.AssignmentsFor(victim).Count);
            while (true)
            {
                var owned = _membership.AssignmentsFor(victim);
                if (owned.Count == 0)
                    break;
                if (budget-- <= 0)
                {
                    LogScaleInAborted(_logger, victim, "the node kept receiving new shards faster than the drains removed them");
                    return;
                }

                if (!FleetIsColdOnRemainder(cluster))
                {
                    LogScaleInAborted(_logger, victim, "the fleet warmed while consolidating");
                    return;
                }

                await DrainShardAsync(owned[0].Shard, destinationNode: null, _stopped.Token).ConfigureAwait(false);
            }

            if (!FleetIsColdOnRemainder(cluster) || _membership.AssignmentsFor(victim).Count > 0)
            {
                LogScaleInAborted(_logger, victim, "the last-moment re-check failed");
                return;
            }

            Interlocked.Exchange(ref _lastScaleInTicks, _time.GetUtcNow().UtcTicks);
            LogScaleInDecommissioning(_logger, victim);
            await DecommissionIsolatedAsync(victim).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            LogScaleInAborted(_logger, victim, exception.Message);
        }
        finally
        {
            Interlocked.Exchange(ref _scaleInInFlight, 0);
        }
    }

    /// <summary>
    /// The scale-in condition, recomputed from the stores: aggregate sustained load across the
    /// live fleet fits under the cold threshold on one node fewer. False on any shard without
    /// whole-window coverage — a cold call made on partial data is how a loop decommissions a
    /// node it needs.
    /// </summary>
    private bool FleetIsColdOnRemainder(ClusterOptions cluster)
    {
        var now = _time.GetUtcNow();
        var window = TimeSpan.FromSeconds(Math.Max(1, cluster.RebalanceWindowSeconds));
        var live = _membership.Nodes()
            .Where(static n => n.Alive)
            .Select(static n => n.NodeName)
            .ToHashSet(StringComparer.Ordinal);
        if (live.Count <= Math.Max(1, cluster.MinNodes))
            return false;

        var aggregate = 0d;
        foreach (var assignment in _membership.AllAssignments())
        {
            if (assignment.NodeName is not { } owner || !live.Contains(owner))
                continue;
            if (Load.SustainedUtilization(assignment.Shard, window, now) is not { } sustained)
                return false;
            aggregate += sustained;
        }

        return aggregate / (live.Count - 1) < cluster.RebalanceColdUtilization;
    }

    /// <summary>The live node owning the fewest shards, excluding the drain's origin — the default destination.</summary>
    private string? LeastLoadedNodeExcept(string origin)
    {
        var counts = _membership.AllAssignments()
            .Where(static a => a.NodeName is not null)
            .GroupBy(static a => a.NodeName!, StringComparer.Ordinal)
            .ToDictionary(static g => g.Key, static g => g.Count(), StringComparer.Ordinal);
        return _membership.Nodes()
            .Where(n => n.Alive && n.NodeName != origin)
            .OrderBy(n => counts.GetValueOrDefault(n.NodeName))
            .ThenBy(static n => n.NodeName, StringComparer.Ordinal)
            .Select(static n => n.NodeName)
            .FirstOrDefault();
    }

    private NodeLink? LinkOf(string nodeName) =>
        _linksByNode.TryGetValue(nodeName, out var link) && link.IsAlive ? link : null;

    /// <summary>Whether this hub holds a live link to the node. For tests.</summary>
    internal bool HasLiveLink(string nodeName) => LinkOf(nodeName) is not null;

    private async Task AcceptLoopAsync()
    {
        var ct = _stopped.Token;
        while (!ct.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await _listener!.AcceptTcpClientAsync(ct).ConfigureAwait(false);
            }
            catch (Exception) when (ct.IsCancellationRequested)
            {
                return;
            }

            var link = new NodeLink(client, Metrics);
            var session = new NodeSession { ServerNonce = LinkProof.NewNonce() };
            link.Tag = session;
            link.Handler = (l, type, body) => HandleAsync(l, session, type, body);
            link.InlineType = "ping";
            link.InlineHandler = (_, _) => AcceptPing(session);
            link.Closed += OnLinkClosed;
            link.Start();
            _ = link.NotifyAsync("challenge", new { session.ServerNonce }, ct);
        }
    }

    private void OnLinkClosed(NodeLink link)
    {
        if (link.Tag is NodeSession { NodeName: { } name }
            && _linksByNode.TryRemove(new KeyValuePair<string, NodeLink>(name, link)))
        {
            _linkLostTimestamps[name] = _time.GetTimestamp();
        }
    }

    private async Task<object?> HandleAsync(NodeLink link, NodeSession session, string type, LinkBody? body)
    {
        if (type == "auth")
            return await HandleAuthAsync(link, session, body!.Value.Read<AuthRequest>()!).ConfigureAwait(false);

        if (session.NodeName is null)
            throw new InvalidOperationException("The link is not authenticated.");

        switch (type)
        {
            case "heartbeat":
                RecordHeartbeat(session.NodeName);
                _membership.Heartbeat(session.NodeName, _time.GetUtcNow());
                var heartbeat = body?.Read<HeartbeatRequest>();
                if (heartbeat is { Loads.Length: > 0 })
                {
                    Load.Record(session.NodeName, heartbeat.Loads, _time.GetUtcNow());
                    foreach (var load in heartbeat.Loads)
                    {
                        if (!load.Draining)
                            _ceilings[load.Shard] = (load.DurableLsn, session.NodeName);
                    }
                }

                // Before the reply is built, so a raised term reaches the node in this reply.
                if (heartbeat?.StaleTerms is { Length: > 0 } staleTerms)
                    RaiseStaleTerms(session.NodeName, staleTerms);
                if (heartbeat?.Originators is { Length: > 0 } originators)
                    AdoptRecordedOriginators(session.NodeName, originators);
                if (heartbeat?.UnreachableStorage is { Length: > 0 } unreachable)
                    MoveShardsOff(session.NodeName, unreachable);

                // A node returning from a partition is alive again; shards orphaned while it was
                // suspected dead get owners before the reply reports this node's assignments.
                _membership.AssignUnowned(_time.GetUtcNow());
                return new HeartbeatReply(AssignmentsDto(session.NodeName), ReplicasDto(session.NodeName));
            case "replica-subscribe":
                var subscribe = body!.Value.Read<ReplicaSubscribe>()!;
                StartReplicaPump(link, session, subscribe.FromLsn);
                return null;
            case "replica-read":
                return ReadReplicaForOpen(body!.Value.Read<ReplicaRead>()!.FromLsn);
            case "events-forward":
                var forward = body!.Value.Read<EventsForward>()!;
                RequireOwnedBy(session, forward.ShardValue, type);
                await _foreignEvents.DispatchAsync(session.NodeName, forward.ShardValue, forward, _stopped.Token).ConfigureAwait(false);
                return null;
            case "border-subscribe":
            {
                // Routed, not answered: the hub knows who owns the owner shard; the stream itself
                // is owner node -> hub -> observer node, so the star topology carries it.
                var borderSubscribe = body!.Value.Read<BorderSubscribe>()!;
                var owner = _membership.GetAssignment(new ShardKey(borderSubscribe.OwnerShard));
                if (owner?.NodeName is not { } ownerNode || LinkOf(ownerNode) is not { } ownerLink)
                    return new BorderSubscribeReply(false); // Empty world region, or its owner is down: benign, retry later.
                await ownerLink.RequestAsync("border-subscribe-owner", borderSubscribe, _stopped.Token).ConfigureAwait(false);
                return new BorderSubscribeReply(true);
            }

            case "border-batch":
            {
                var batch = body!.Value.Read<BorderBatch>()!;
                RequireOwnedBy(session, batch.OwnerShard, type);
                var observer = _membership.GetAssignment(new ShardKey(batch.ObserverShard));
                if (observer?.NodeName is not { } observerNode || LinkOf(observerNode) is not { } observerLink)
                    throw new InvalidOperationException($"Shard {batch.ObserverShard}'s owner is unreachable; the owner retries.");
                await observerLink.RequestAsync("border-apply", batch, _stopped.Token).ConfigureAwait(false);
                return null;
            }

            case "border-reset-part":
            {
                // Relayed part by part, unchanged: the hub holds no staging, and a part that
                // cannot be delivered fails back to the owner, which starts the reset over. Every
                // node from 0.5.0 on sends a reset in parts; the whole-reset message, which only
                // older nodes sent, went with them in 0.6.
                var part = body!.Value.Read<BorderResetPart>()!;
                RequireOwnedBy(session, part.Reset.OwnerShard, type);
                var observer = _membership.GetAssignment(new ShardKey(part.Reset.ObserverShard));
                if (observer?.NodeName is not { } observerNode || LinkOf(observerNode) is not { } observerLink)
                    throw new InvalidOperationException($"Shard {part.Reset.ObserverShard}'s owner is unreachable; the owner retries.");
                await observerLink.RequestAsync("border-reset-part-apply", part, _stopped.Token).ConfigureAwait(false);
                return null;
            }

            case "handoff-request":
                HandleHandoffRequest(session, body!.Value.Read<HandoffRequest>()!);
                return null;
            case "handoff-approach":
            {
                var approach = body!.Value.Read<HandoffApproach>()!;
                var player = new Identity(Convert.FromHexString(approach.PlayerHex));
                foreach (var target in approach.ToShards)
                {
                    // Ensure the destination exists and has an owner, so a pre-opened session (and
                    // the eventual import) has somewhere to land — approach is what wakes up an
                    // empty neighbouring region.
                    try
                    {
                        ResolveShard(new ShardKey(target));
                    }
                    catch (InvalidOperationException)
                    {
                        continue; // No live node can own it right now; the approach re-fires.
                    }

                    Handoffs.NotifyApproach(player, new ShardKey(approach.FromShard), new ShardKey(target));
                }

                return null;
            }

            case "handoff-resolved":
                HandleHandoffResolved(body!.Value.Read<HandoffResolved>()!);
                return null;
            case "handoff-query":
                return await HandleHandoffQueryAsync(body!.Value.Read<HandoffQuery>()!).ConfigureAwait(false);
            case "handoff-freeze-query":
                return await HandleFreezeQueryAsync(body!.Value.Read<HandoffFreezeQuery>()!).ConfigureAwait(false);
            default:
                throw new InvalidOperationException($"Unknown node-link message '{type}'.");
        }
    }

    private async Task<AuthReply> HandleAuthAsync(NodeLink link, NodeSession session, AuthRequest request)
    {
        var cluster = Cluster;
        if (!LinkProof.Verify(cluster.Secret, session.ServerNonce, request.NodeName, request.Proof))
        {
            LogLinkAuthFailed(_logger, request.NodeName);
            throw new InvalidOperationException("Node authentication failed: the proof does not verify against the cluster secret.");
        }

        // Before the node is registered or assigned anything: a node that cannot read binary frames
        // is from before 0.5.0, two minors or more from this hub. The refusal goes back on a JSON
        // frame (this end has not switched), which a node of any version reads and logs.
        if (request.LinkFormat < LinkCodec.BinaryFormat)
        {
            var refusal =
                $"Node '{request.NodeName}' offered {LinkCodec.DescribeFormat(request.LinkFormat)}, and this hub needs " +
                $"{LinkCodec.RequiredFormat}. Upgrade the node to MelangeDB 0.5.0 or later; {LinkCodec.WindowNote}.";
            if (_formatRefusedNodes.TryAdd(request.NodeName, 0))
                LogNodeLinkFormatRefused(_logger, request.NodeName, refusal);
            throw new InvalidOperationException(refusal);
        }

        // Before it is registered or assigned anything: a node that keeps its shards somewhere else
        // than this cluster does would serve shards nobody else can find, and be left out of backups.
        var storageKind = cluster.ShardStorage.ToString();
        if (await ShardStorageRefusalAsync(request, storageKind).ConfigureAwait(false) is { } mismatch)
        {
            // The node's name is logged once, until it is next accepted; the backup endpoint refuses
            // while it goes on asking.
            if (!_storageMismatches.ContainsKey(request.NodeName))
                LogNodeShardStorageRefused(_logger, request.NodeName, mismatch);
            _storageMismatches[request.NodeName] = (mismatch, _time.GetTimestamp());

            // A node that names no storage is from before the check and reads no refusal field: it
            // gets an error, whose message it logs.
            return request.ShardStorage is null
                ? throw new InvalidOperationException(mismatch)
                : new AuthReply(
                    LinkProof.Compute(cluster.Secret, request.NodeNonce, "hub"), [], cluster.FailureTimeoutMs,
                    LinkCodec.BinaryFormat, storageKind, mismatch);
        }

        _storageMismatches.TryRemove(request.NodeName, out _);
        link.SendsBinary = true;
        session.NodeName = request.NodeName;
        _heardTimestamps[request.NodeName] = _time.GetTimestamp();
        _linkLostTimestamps.TryRemove(request.NodeName, out _);
        _linksByNode[request.NodeName] = link;
        _membership.RegisterNode(request.NodeName, request.PublicAddress, _time.GetUtcNow());

        // Before anything is assigned: a store that forgot learns back the originators the shard
        // directories record, so this registration's assignments already carry them (#335).
        if (request.Originators is { Length: > 0 } originators)
            AdoptRecordedOriginators(request.NodeName, originators);
        _membership.AssignUnowned(_time.GetUtcNow());
        LogNodeRegistered(_logger, request.NodeName, request.PublicAddress);
        OnNodeRegistered(request.NodeName);
        return new AuthReply(
            LinkProof.Compute(cluster.Secret, request.NodeNonce, "hub"),
            AssignmentsDto(request.NodeName),
            cluster.FailureTimeoutMs,
            LinkCodec.BinaryFormat,
            storageKind);
    }

    // Nodes refused for keeping their shards elsewhere, and when each last asked. A node accepted
    // later is forgotten; one that stops asking is, after the window below.
    private readonly ConcurrentDictionary<string, (string Refusal, long At)> _storageMismatches = new(StringComparer.Ordinal);

    private readonly Lock _storageIdLock = new();

    // This hub's own reading of the storage's identity, when it has the storage registered, and
    // otherwise the identity of the first node accepted. The latter lasts as long as this hub.
    private Task<string?>? _hubStorageId;
    private string? _acceptedStorageId;

    /// <summary>
    /// Why a node is still being refused for where it keeps its shards, or null. While it is not null
    /// the cluster does not agree where its shards are, and a backup could leave them out.
    /// </summary>
    internal string? ShardStorageMismatch
    {
        get
        {
            var window = TimeSpan.FromMilliseconds(Math.Max(30_000, 6L * Cluster.FailureTimeoutMs));
            foreach (var (node, entry) in _storageMismatches)
            {
                if (_time.GetElapsedTime(entry.At) <= window)
                    return entry.Refusal;
                _storageMismatches.TryRemove(new KeyValuePair<string, (string, long)>(node, entry));
            }

            return null;
        }
    }

    /// <summary>
    /// The one thing every node of a cluster must agree on (phase 39): <c>Cluster:ShardStorage</c>,
    /// and the place it names, as far as the storage can tell. A node that names no storage is from
    /// before the setting and keeps its shards in a filesystem.
    /// </summary>
    private async Task<string?> ShardStorageRefusalAsync(AuthRequest request, string mine)
    {
        var theirs = request.ShardStorage ?? nameof(ShardStorageKind.FileSystem);
        if (!string.Equals(theirs, mine, StringComparison.Ordinal))
        {
            return $"Node '{request.NodeName}' keeps its shards with Cluster:ShardStorage = {theirs}" +
                (request.ShardStorage is null ? " (it sends none: it is from before the setting)" : "") +
                $", and this hub with {mine}. The setting must be the same on every node of a cluster, the hub included; " +
                "change the side that is wrong and restart it.";
        }

        if (request.ShardStorageId is not { } theirId)
            return null;
        var what = $"Node '{request.NodeName}' keeps its shards in another {mine} storage than ";
        var settings = mine == nameof(ShardStorageKind.AzureFiles)
            ? " Cluster:AzureFiles:ServiceUri or ConnectionString (the account), Share and Prefix must name the same place on every node."
            : " Cluster:AzureBlob:ServiceUri or ConnectionString (the account), Container and Prefix must name the same place on every node.";
        if (await HubShardStorageIdAsync().ConfigureAwait(false) is { } own)
            return string.Equals(theirId, own, StringComparison.Ordinal) ? null : what + "this hub reads." + settings;
        lock (_storageIdLock)
        {
            _acceptedStorageId ??= theirId;
            return string.Equals(theirId, _acceptedStorageId, StringComparison.Ordinal)
                ? null
                : what + "the nodes this hub has already accepted." + settings +
                    " If the cluster was moved to another place on purpose, restart the hub.";
        }
    }

    /// <summary>The identity this hub reads itself, or null: a filesystem, no storage registered on the hub, or one it cannot read now.</summary>
    private async Task<string?> HubShardStorageIdAsync()
    {
        var kind = Cluster.ShardStorage;
        if (kind == ShardStorageKind.FileSystem)
            return null;
        Task<string?> read;
        lock (_storageIdLock)
        {
            if (_hubStorageId is null || _hubStorageId.IsFaulted)
            {
                _hubStorageId = Task.Run(() => _services.GetServices<IShardStorage>().FirstOrDefault(s => s.Kind == kind)?.ReadIdentity());
            }

            read = _hubStorageId;
        }

        try
        {
            return await read.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            LogHubShardStorageUnread(_logger, exception.GetBaseException().Message);
            return null;
        }
    }

    [LoggerMessage(EventId = 1782, EventName = "NodeShardStorageRefused", Level = LogLevel.Error,
        Message = "{Refusal} The node '{NodeName}' is not registered, and the cluster's online backup is refused while it goes on asking.")]
    private static partial void LogNodeShardStorageRefused(ILogger logger, string nodeName, string refusal);

    [LoggerMessage(EventId = 1785, EventName = "HubShardStorageUnread", Level = LogLevel.Warning,
        Message = "The hub cannot read the identity of its shard storage ({Reason}); until it can, nodes are compared with one another.")]
    private static partial void LogHubShardStorageUnread(ILogger logger, string reason);

    private async Task<HandoffQueryReply> HandleHandoffQueryAsync(HandoffQuery query)
    {
        // An in-flight saga always answers "wait": the coordinator is still driving — the origin's
        // reconciler must neither abort (the import may be about to land) nor release (racing the
        // coordinator's own release step). It takes over only once the saga object is gone, which
        // the coordinator guarantees on every exit path.
        if (_sagas.ContainsKey(query.HandoffId))
            throw new InvalidOperationException("The handoff is still in flight; retry.");

        var destination = _membership.GetAssignment(new ShardKey(query.ToShard));
        if (destination?.NodeName is not { } owner || LinkOf(owner) is not { } link)
            throw new InvalidOperationException($"The destination shard's owner is unreachable; retry.");
        var reply = await link.RequestAsync("handoff-query-owner", query, _stopped.Token).ConfigureAwait(false);
        return reply!.Value.Read<HandoffQueryReply>()!;
    }

    /// <summary>
    /// Routes a destination reconciler's "is the origin's freeze still pending?" to the origin
    /// shard's current owner. An in-flight saga answers "pending" without asking — the freeze
    /// exists by construction while its saga runs.
    /// </summary>
    private async Task<HandoffFreezeQueryReply> HandleFreezeQueryAsync(HandoffFreezeQuery query)
    {
        if (_sagas.ContainsKey(query.HandoffId))
            return new HandoffFreezeQueryReply(true);

        var origin = _membership.GetAssignment(new ShardKey(query.FromShard));
        if (origin?.NodeName is not { } owner || LinkOf(owner) is not { } link)
            throw new InvalidOperationException("The origin shard's owner is unreachable; retry.");
        var reply = await link.RequestAsync("handoff-freeze-query-owner", query, _stopped.Token).ConfigureAwait(false);
        return reply!.Value.Read<HandoffFreezeQueryReply>()!;
    }

    private ShardAssignmentDto[] AssignmentsDto(string nodeName) =>
        [.. _membership.AssignmentsFor(nodeName).Select(ShardAssignmentDto.From)];

    private sealed record ReplicaPlanEntry(ulong Shard, ushort Originator, string Owner);

    // The replica placement as the last rebalance tick left it, by replica node, so a heartbeat
    // reply costs no membership read. Replaced whole, never mutated.
    private Dictionary<string, ReplicaPlanEntry[]> _replicaPlan = new(StringComparer.Ordinal);

    // Each shard's durable LSN as its reporting node last said, and who said it: relayed as the
    // replica's ceiling only when that node is the shard's owner in the plan.
    private readonly ConcurrentDictionary<ulong, (ulong Durable, string Reporter)> _ceilings = new();

    private ReplicaDto[] ReplicasDto(string nodeName) =>
        Volatile.Read(ref _replicaPlan).TryGetValue(nodeName, out var plan)
            ? [.. plan.Select(entry => new ReplicaDto(
                entry.Shard,
                entry.Originator,
                _ceilings.TryGetValue(entry.Shard, out var ceiling) && ceiling.Reporter == entry.Owner ? ceiling.Durable : 0))]
            : [];

    /// <summary>
    /// Keeps <c>Cluster:ShardReplicas</c> warm replicas placed (phase 30 step 2d): every owned shard
    /// gets one on a live node other than its owner, fewest-replicas-first, kept where it is while
    /// that node lives; none at all when the setting is 0 or no second node exists. The membership
    /// store clears a replica whose node died or became the owner, so this only fills gaps.
    /// </summary>
    private void PlaceReplicas(ClusterOptions cluster)
    {
        var live = _membership.Nodes().Where(static n => n.Alive).Select(static n => n.NodeName).ToList();
        var assignments = _membership.AllAssignments().ToList();
        var replicaCounts = live.ToDictionary(
            node => node,
            node => assignments.Count(a => a.ReplicaNode == node),
            StringComparer.Ordinal);
        for (var i = 0; i < assignments.Count; i++)
        {
            var assignment = assignments[i];
            var wanted = assignment.ReplicaNode;
            if (cluster.ShardReplicas <= 0 || assignment.NodeName is null)
            {
                wanted = null;
            }
            else if (wanted is null || wanted == assignment.NodeName || !replicaCounts.ContainsKey(wanted))
            {
                wanted = replicaCounts
                    .Where(pair => pair.Key != assignment.NodeName)
                    .OrderBy(static pair => pair.Value)
                    .ThenBy(static pair => pair.Key, StringComparer.Ordinal)
                    .Select(static pair => pair.Key)
                    .FirstOrDefault();
            }

            if (wanted == assignment.ReplicaNode)
                continue;
            try
            {
                assignments[i] = _membership.SetReplica(assignment.Shard, wanted);
            }
            catch (InvalidOperationException)
            {
                continue; // Raced a death, a move, or a reap; the next tick decides again.
            }

            if (assignment.ReplicaNode is { } previous && replicaCounts.ContainsKey(previous))
                replicaCounts[previous]--;
            if (wanted is not null)
                replicaCounts[wanted]++;
        }

        Volatile.Write(ref _replicaPlan, assignments
            .Where(static a => a.ReplicaNode is not null && a.NodeName is not null)
            .GroupBy(static a => a.ReplicaNode!, StringComparer.Ordinal)
            .ToDictionary(
                static group => group.Key,
                static group => group.Select(static a => new ReplicaPlanEntry(a.Shard.Value, a.Originator, a.NodeName!)).ToArray(),
                StringComparer.Ordinal));
    }

    /// <summary>
    /// One pump per subscribed link: reads the hub log from the node's cursor, filters Replicated
    /// ops, and ships batches — each awaited, so delivery is ordered and flow-controlled by the
    /// node's ack. Log-driven on purpose: there is no queue to overflow or to disagree with the
    /// log, and a reconnecting node just re-subscribes from its persisted cursor.
    /// </summary>
    private void StartReplicaPump(NodeLink link, NodeSession session, ulong fromLsn)
    {
        session.LowerReplicaCursor(fromLsn);
        session.ReplicaPump ??= Task.Run(async () =>
        {
            var ct = _stopped.Token;
            while (!ct.IsCancellationRequested && link.IsAlive)
            {
                try
                {
                    if (session.ReplicaPosition() is not var (cursor, prev))
                        return; // Unreachable: the pump starts only after a subscribe positioned it.

                    // A cursor below the truncation base cannot be served from the log — the
                    // gap's records are gone, and streaming from BaseLsn+1 would silently lose
                    // every Replicated update in between (the phase 08 silent-gap bug class).
                    // Bootstrap instead: full current Replicated state at one LSN.
                    if (cursor < _engine.Log.BaseLsn)
                    {
                        await BootstrapReplicaAsync(link, session, cursor, ct).ConfigureAwait(false);
                        continue;
                    }

                    // Durable, not head: ReadFrom serves nothing beyond the durability watermark,
                    // so judging availability by the head would busy-spin through the gap while a
                    // commit's fsync is still in flight — and a replica must not receive an LSN a
                    // crash on this hub could untell anyway.
                    var head = _engine.Log.DurableLsn;
                    if (cursor < head)
                    {
                        var (lsns, records, scanned) = ReadReplicatedSlice(cursor);
                        if (records.Count > 0)
                        {
                            await link.RequestAsync("replica-batch", new ReplicaBatch([.. lsns], [.. records], PrevLsn: prev), ct)
                                .ConfigureAwait(false);
                        }

                        // Advance only if no re-subscribe moved the cursor back meanwhile.
                        session.AdvanceReplica(cursor, scanned, records.Count > 0 ? lsns[^1] : null);
                        continue;
                    }

                    await session.ReplicaSignal.WaitAsync(TimeSpan.FromMilliseconds(500), ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
                catch (Exception)
                {
                    if (!link.IsAlive)
                        return; // The node re-subscribes on reconnect, from its persisted cursors.
                    try
                    {
                        // A transient batch failure must not end replication for the link's life.
                        await Task.Delay(250, ct).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        return;
                    }
                }
            }
        });
    }

    /// <summary>
    /// Sends the full current Replicated table set, captured under the write lock at one LSN, as
    /// a reset the node applies with upsert-plus-absent-delete semantics — matching phase 08's
    /// Postgres bootstrap rigor, where a pure upsert would resurrect rows deleted during the gap.
    /// The stream then resumes from the snapshot LSN.
    /// </summary>
    private async Task BootstrapReplicaAsync(NodeLink link, NodeSession session, ulong staleCursor, CancellationToken ct)
    {
        var reset = CaptureReplicaReset();
        await link.RequestAsync("replica-reset", reset, ct).ConfigureAwait(false);
        LogReplicaBootstrapped(
            _logger,
            (link.Tag as NodeSession)?.NodeName ?? "?",
            staleCursor,
            _engine.Log.BaseLsn,
            reset.Lsn,
            reset.Tables.Sum(static t => t.Rows.Length));
        // Every shard that took the reset sits at its LSN, which is therefore the predecessor.
        session.AdvanceReplica(staleCursor, reset.Lsn, reset.Lsn);
    }

    /// <summary>
    /// Up to 128 records carrying a Replicated op after <paramref name="cursor"/>, read from the
    /// log up to its durability watermark, and the last LSN the read scanned (which can be past
    /// the last record returned, over records with no Replicated op).
    /// </summary>
    private (List<ulong> Lsns, List<WireOp[]> Records, ulong Scanned) ReadReplicatedSlice(ulong cursor)
    {
        var lsns = new List<ulong>();
        var records = new List<WireOp[]>();
        var scanned = cursor;
        foreach (var record in _engine.Log.ReadFrom(cursor + 1))
        {
            scanned = record.Lsn;

            // A node whose replica cursor lagged across an additive schema migration must
            // receive current-shape rows — its engine stores what this stream sends verbatim.
            var replicated = ReplicatedOps(_engine.TransformToCurrentShape(record));
            if (replicated.Length > 0)
            {
                lsns.Add(record.Lsn);
                records.Add(replicated);
            }

            if (records.Count >= 128)
                break;
        }

        return (lsns, records, scanned);
    }

    /// <summary>
    /// One slice of the Replicated stream, pulled by a node catching a shard up before it serves
    /// (#283; see <see cref="ReplicaRead"/>). The reply's head is this hub's head when the request
    /// arrived, made durable first: every Replicated row committed by then is what the shard must
    /// hold before it takes a call. A cursor below the truncation base gets a full reset instead,
    /// as the pushed stream does.
    /// </summary>
    private ReplicaReadReply ReadReplicaForOpen(ulong cursor)
    {
        var head = _engine.Log.HeadLsn;
        _engine.Log.WaitDurable(head);
        if (cursor < _engine.Log.BaseLsn)
        {
            var reset = CaptureReplicaReset();
            return new ReplicaReadReply(Math.Max(head, reset.Lsn), reset.Lsn, [], [], reset);
        }

        var (lsns, records, scanned) = ReadReplicatedSlice(cursor);
        return new ReplicaReadReply(head, scanned, [.. lsns], [.. records]);
    }

    /// <summary>The full current Replicated table set at one durable LSN, for a reset.</summary>
    private ReplicaReset CaptureReplicaReset()
    {
        ulong resetLsn = 0;
        var tables = new List<ReplicaTableSnapshot>();
        // Off the write lock, against a view pinned at the reset LSN: a whole-table scan under it
        // stalls every hub commit for its length (#208, where the same scan on a shard's border
        // reset got a live node fenced).
        _engine.ReadAtHead((head, store) =>
        {
            resetLsn = head;
            foreach (var table in _engine.Schema.Tables)
            {
                if (table.Placement != Placement.Replicated)
                    continue;
                var rows = store.Scan(table.Id)
                    .Select(pair => new WireOp((byte)RowOpKind.Insert, table.Id.Value, pair.Key.ToArray(), pair.Value.ToArray()))
                    .ToArray();
                tables.Add(new ReplicaTableSnapshot(table.Id.Value, rows));
            }
        });

        // The reset names an LSN the replica's cursor will count from, so it must be durable
        // before the state leaves this hub — the same untellable-LSN rule as every egress gate.
        _engine.Log.WaitDurable(resetLsn);
        return new ReplicaReset(resetLsn, [.. tables]);
    }

    private WireOp[] ReplicatedOps(CommitRecord record)
    {
        List<WireOp>? ops = null;
        foreach (var op in record.WriteSet)
        {
            if (_engine.Schema.TryGet(op.Table, out var table) && table.Placement == Placement.Replicated)
                (ops ??= []).Add(WireOp.From(op));
        }

        return ops is null ? [] : [.. ops];
    }

    private sealed class ReplicaSignaller(HubRuntime hub) : ICommitObserver
    {
        public void OnCommit(CommitRecord record)
        {
            foreach (var link in hub._linksByNode.Values)
            {
                if (link.Tag is NodeSession session)
                {
                    try
                    {
                        session.ReplicaSignal.Release();
                    }
                    catch (SemaphoreFullException)
                    {
                    }
                }
            }
        }
    }

    /// <summary>
    /// The failure detector's tick. Guarded: it runs on a bare timer callback, where an exception
    /// (a membership-store outage, say) is unhandled and takes the hub process down (#217). A
    /// failed tick logs and the next tick tries again.
    /// </summary>
    private void SweepDeadNodes()
    {
        try
        {
            SweepDeadNodesCore();
        }
        catch (Exception exception)
        {
            LogDeadNodeSweepFailed(_logger, exception.Message, exception);
        }
    }

    /// <summary>
    /// Refuses a node-originated message about a shard the sending node does not currently own
    /// (#218). Border batches, border resets, and forwarded events carry a source shard and no
    /// fencing token; without this check, a node the hub has fenced and reassigned away from could
    /// keep feeding its border copies to neighbours and its events to handlers. The refusal is an
    /// error reply, which the sender's pump treats as a failed send and retries; a node that really
    /// lost the shard closes it on its next heartbeat and stops.
    /// </summary>
    private void RequireOwnedBy(NodeSession session, ulong shardValue, string messageType)
    {
        if (IsCurrentOwner(session.NodeName, shardValue))
            return;
        var owner = _membership.GetAssignment(new ShardKey(shardValue))?.NodeName;
        LogUnownedSourceRefused(_logger, messageType, shardValue, session.NodeName ?? "(unauthenticated)", owner ?? "(none)");
        throw new InvalidOperationException(
            $"'{messageType}' for shard {shardValue} refused: node '{session.NodeName}' does not own it (owner: {owner ?? "none"}).");
    }

    /// <summary>Whether <paramref name="nodeName"/> is the shard's current owner in membership; see <see cref="RequireOwnedBy"/>.</summary>
    internal bool IsCurrentOwner(string? nodeName, ulong shardValue) =>
        nodeName is not null
        && string.Equals(_membership.GetAssignment(new ShardKey(shardValue))?.NodeName, nodeName, StringComparison.Ordinal);

    private void SweepDeadNodesCore()
    {
        var now = _time.GetUtcNow();
        var timeout = TimeSpan.FromMilliseconds(Cluster.FailureTimeoutMs);
        lock (_deathLock)
        {
            foreach (var node in _membership.Nodes())
            {
                if (!node.Alive)
                    continue;
                long? heard = _heardTimestamps.TryGetValue(node.NodeName, out var h) ? h : null;
                var silence = _time.GetElapsedTime(heard ?? _startedTimestamp);
                if (silence <= timeout)
                    continue;
                DeclareDeadLocked(node.NodeName, heard, silence, now, linkLost: false);
            }
        }

        // The rate-limit memory is bounded: entries older than any conceivable window are noise.
        var floor = now.AddMilliseconds(-10L * Math.Max(1, Cluster.HandoffMinIntervalMs)).UtcTicks;
        foreach (var (player, ticks) in _lastHandoffStartTicks)
        {
            if (ticks < floor)
                _lastHandoffStartTicks.TryRemove(new KeyValuePair<Identity, long>(player, ticks));
        }
    }

    /// <summary>
    /// The failure detector's fine-grained half: every node this hub has heard from, checked
    /// against its exact deadline from memory alone, touching membership only to declare a death
    /// (#201). With <c>Cluster:FastFailoverOnLinkLoss</c> on, a node whose link closed and stayed
    /// closed for a heartbeat interval is declared too; see that option for the storage it needs.
    /// </summary>
    private void CheckDeadlines()
    {
        try
        {
            var cluster = Cluster;
            var timeout = TimeSpan.FromMilliseconds(cluster.FailureTimeoutMs);
            var grace = TimeSpan.FromMilliseconds(cluster.HeartbeatIntervalMs);
            var now = _time.GetUtcNow();
            foreach (var (name, heard) in _heardTimestamps)
            {
                var silence = _time.GetElapsedTime(heard);
                var linkLost = cluster.FastFailoverOnLinkLoss
                    && _linkLostTimestamps.TryGetValue(name, out var lost)
                    && _time.GetElapsedTime(lost) > grace
                    && !_linksByNode.ContainsKey(name);
                if (silence <= timeout && !linkLost)
                    continue;
                lock (_deathLock)
                {
                    // Re-read under the lock: a heartbeat or a re-registration may have landed.
                    if (!_heardTimestamps.TryGetValue(name, out var heardNow))
                        continue;
                    silence = _time.GetElapsedTime(heardNow);
                    linkLost = linkLost && _linkLostTimestamps.ContainsKey(name) && !_linksByNode.ContainsKey(name);
                    if (silence <= timeout && !linkLost)
                        continue;
                    DeclareDeadLocked(name, heardNow, silence, now, linkLost && silence <= timeout);
                }
            }
        }
        catch (Exception exception)
        {
            LogDeadNodeSweepFailed(_logger, exception.Message, exception);
        }
    }

    /// <summary>
    /// Takes a heartbeat's arrival into the deadline table, recording the gap since the node's
    /// previous one: the margin a healthy node keeps below <c>Cluster:FailureTimeoutMs</c>, which
    /// is what a shorter timeout has to be chosen against. The first heartbeat after registration
    /// measures from the registration.
    /// </summary>
    private void RecordHeartbeat(string nodeName)
    {
        var now = _time.GetTimestamp();
        if (_heardTimestamps.TryGetValue(nodeName, out var previous))
            RecordGap(nodeName, previous, now);
        _heardTimestamps[nodeName] = now;
    }

    private void RecordGap(string nodeName, long previous, long now)
    {
        var gap = _time.GetElapsedTime(previous, now);
        Metrics.HeartbeatGaps.Record(gap);
        _heartbeatGap.Record(gap.TotalMilliseconds, new KeyValuePair<string, object?>("node", nodeName));
    }

    /// <summary>
    /// The liveness ping, answered on the node link's reader thread (never queued for the thread
    /// pool, which is what starves under load and delayed heartbeats from healthy nodes by seconds).
    /// It only moves the node's deadline: loads, assignments and revival stay with the heartbeat.
    /// <para>
    /// A ping never revives a node declared dead. Its reply renews the node's lease, and unlike a
    /// heartbeat's reply it carries no assignments to take away the shards the hub just
    /// reassigned. So it is accepted only by a compare-and-swap on the node's deadline entry, which
    /// fails once a declaration has removed that entry; the declaration removes it by a
    /// compare-and-remove against the timestamp it judged, so a ping that lands first cancels it.
    /// </para>
    /// </summary>
    private object? AcceptPing(NodeSession session)
    {
        var name = session.NodeName ?? throw new InvalidOperationException("The link is not authenticated.");
        while (true)
        {
            if (!_heardTimestamps.TryGetValue(name, out var previous))
                throw new InvalidOperationException("This node is not live at the hub; its next heartbeat re-registers it.");
            var now = _time.GetTimestamp();
            if (_heardTimestamps.TryUpdate(name, now, previous))
            {
                RecordGap(name, previous, now);
                return null;
            }
        }
    }

    /// <summary>
    /// Marks a node dead and reassigns its shards under bumped fencing tokens. Under
    /// <see cref="_deathLock"/>. The node leaves the in-memory deadline table, so neither check
    /// declares it twice; its next heartbeat or registration puts it back.
    /// </summary>
    private void DeclareDeadLocked(string nodeName, long? heard, TimeSpan silence, DateTimeOffset now, bool linkLost)
    {
        // Claim the death first, against the very timestamp judged silent: a ping or heartbeat
        // that landed since then wins, and a ping arriving after this is refused (AcceptPing).
        if (heard is { } judged)
        {
            if (!_heardTimestamps.TryRemove(new KeyValuePair<string, long>(nodeName, judged)))
                return;
        }
        else
        {
            _heardTimestamps.TryRemove(nodeName, out _);
        }

        IReadOnlyList<ShardAssignment> moved;
        try
        {
            moved = _membership.MarkDead(nodeName, now);
        }
        catch
        {
            // Not dead after all, as far as anyone can tell: the next check judges it again.
            if (heard is { } restore)
                _heardTimestamps.TryAdd(nodeName, restore);
            throw;
        }

        _linkLostTimestamps.TryRemove(nodeName, out _);
        Metrics.NodeDeclaredDead();
        _nodesDeclaredDead.Add(1, new KeyValuePair<string, object?>("reason", linkLost ? "link_lost" : "timeout"));
        if (linkLost)
            LogNodeLinkLostDeclaredDead(_logger, nodeName, silence.TotalMilliseconds, moved.Count);
        else
            LogNodeSuspectedDead(_logger, nodeName, silence.TotalMilliseconds, moved.Count);
    }

    public void Dispose()
    {
        _stopped.Cancel();
        _deadlineTimer?.Dispose();
        _sweepTimer?.Dispose();
        _rebalanceTimer?.Dispose();
        _listener?.Stop();
        foreach (var link in _linksByNode.Values)
            link.Dispose();
        Load.Dispose();
        _capacityMeter.Dispose();

        // Last: the closed links fail every saga's pending step, and what resumes from that still
        // runs, on the pool once the scheduler is gone.
        _handoffScheduler.Dispose();
    }

    [LoggerMessage(EventId = 1700, EventName = "ClusterHubStarted", Level = LogLevel.Information,
        Message = "Cluster hub started: node-link listener on port {Port}.")]
    private static partial void LogHubStarted(ILogger logger, int port);

    [LoggerMessage(EventId = 1701, EventName = "ClusterNodeRegistered", Level = LogLevel.Information,
        Message = "Shard node '{NodeName}' registered at {PublicAddress}.")]
    private static partial void LogNodeRegistered(ILogger logger, string nodeName, string publicAddress);

    [LoggerMessage(EventId = 1702, EventName = "ClusterNodeSuspectedDead", Level = LogLevel.Warning,
        Message = "Shard node '{NodeName}' silent for {SilenceMs:F0}ms (past Cluster:FailureTimeoutMs); marked dead and {MovedShards} shard(s) reassigned with bumped fencing tokens.")]
    private static partial void LogNodeSuspectedDead(ILogger logger, string nodeName, double silenceMs, int movedShards);

    [LoggerMessage(EventId = 1703, EventName = "ClusterLinkAuthFailed", Level = LogLevel.Warning,
        Message = "A node link claiming to be '{NodeName}' failed cluster-secret authentication and was refused.")]
    private static partial void LogLinkAuthFailed(ILogger logger, string nodeName);

    [LoggerMessage(EventId = 1774, EventName = "NodeLinkFormatRefused", Level = LogLevel.Error,
        Message = "Refused node '{NodeName}' at authentication: {Refusal} Logged once per node name; the node logs the same reason each time it retries.")]
    private static partial void LogNodeLinkFormatRefused(ILogger logger, string nodeName, string refusal);

    [LoggerMessage(EventId = 1705, EventName = "HandoffCompleted", Level = LogLevel.Information,
        Message = "Handoff {HandoffId}: player {Player} moved shard {FromShard} -> {ToShard}.")]
    private static partial void LogHandoffCompleted(ILogger logger, string handoffId, string player, ulong fromShard, ulong toShard);

    [LoggerMessage(EventId = 1706, EventName = "HandoffAborted", Level = LogLevel.Warning,
        Message = "Handoff {HandoffId}: import failed; player {Player} stays on shard {FromShard} (destination was {ToShard}).")]
    private static partial void LogHandoffAborted(ILogger logger, string handoffId, string player, ulong fromShard, ulong toShard);

    // Which nodes have said they cannot reach which shard's storage, and when: a shard is not moved
    // back to one of them for a while. With the storage out altogether every node says it, and each
    // shard then stays where it last was until the memory lapses.
    private readonly ConcurrentDictionary<(ulong Shard, string Node), long> _storageRefusals = new();

    private TimeSpan StorageRefusalMemory => TimeSpan.FromMilliseconds(Math.Max(30_000, 6L * Cluster.FailureTimeoutMs));

    /// <summary>
    /// A node that cannot reach a shard's storage while its heartbeats still arrive must not keep
    /// the shard (road-to-0.6 phase 39). It has closed it already; this gives it to another live
    /// node that has not said the same, the shard's replica first, under a new fencing token. With
    /// no such node the shard stays, and the node goes on trying to open it.
    /// </summary>
    private void MoveShardsOff(string nodeName, ulong[] shards)
    {
        var memory = StorageRefusalMemory;
        foreach (var (key, at) in _storageRefusals)
        {
            if (_time.GetElapsedTime(at) > memory)
                _storageRefusals.TryRemove(new KeyValuePair<(ulong, string), long>(key, at));
        }

        foreach (var value in shards)
        {
            var shard = new ShardKey(value);
            try
            {
                lock (_deathLock)
                {
                    if (_membership.GetAssignment(shard) is not { } assignment || assignment.NodeName != nodeName
                        || _drainsInFlight.ContainsKey(shard))
                    {
                        continue;
                    }

                    _storageRefusals[(value, nodeName)] = _time.GetTimestamp();
                    var owned = _membership.AllAssignments()
                        .Where(static a => a.NodeName is not null)
                        .GroupBy(static a => a.NodeName!, StringComparer.Ordinal)
                        .ToDictionary(static g => g.Key, static g => g.Count(), StringComparer.Ordinal);
                    var target = _membership.Nodes()
                        .Where(node => node.Alive && node.NodeName != nodeName && !_storageRefusals.ContainsKey((value, node.NodeName)))
                        .Select(static node => node.NodeName)
                        .OrderBy(name => name == assignment.ReplicaNode ? 0 : 1)
                        .ThenBy(name => owned.GetValueOrDefault(name))
                        .ThenBy(static name => name, StringComparer.Ordinal)
                        .FirstOrDefault();
                    if (target is null)
                    {
                        LogNoNodeForUnreachableShard(_logger, value, nodeName);
                        continue;
                    }

                    var next = _membership.Reassign(shard, target, _time.GetUtcNow());
                    LogShardMovedOffStorageFailure(_logger, value, nodeName, target, next.FencingToken);
                }
            }
            catch (Exception exception)
            {
                // The node reports again when its next open fails; the heartbeat itself must not.
                LogShardStorageMoveFailed(_logger, value, nodeName, exception.Message);
            }
        }
    }

    [LoggerMessage(EventId = 1778, EventName = "ShardMovedOffStorageFailure", Level = LogLevel.Warning,
        Message = "Shard {Shard} was moved from node '{NodeName}', which cannot reach its storage, to '{Destination}' under fencing token {FencingToken}.")]
    private static partial void LogShardMovedOffStorageFailure(ILogger logger, ulong shard, string nodeName, string destination, long fencingToken);

    [LoggerMessage(EventId = 1779, EventName = "NoNodeForUnreachableShard", Level = LogLevel.Error,
        Message = "Node '{NodeName}' cannot reach the storage of shard {Shard}, and no other live node is left to take it: every other one has " +
            "said the same lately, or there is none. The shard stays assigned there and is not served until a node reaches its storage. " +
            "If every node reports this, the storage account itself is unreachable.")]
    private static partial void LogNoNodeForUnreachableShard(ILogger logger, ulong shard, string nodeName);

    [LoggerMessage(EventId = 1781, EventName = "ShardStorageMoveFailed", Level = LogLevel.Warning,
        Message = "Shard {Shard} could not be moved off node '{NodeName}', which cannot reach its storage ({Reason}); it reports again.")]
    private static partial void LogShardStorageMoveFailed(ILogger logger, ulong shard, string nodeName, string reason);

    /// <summary>
    /// Takes a node's reports of shards whose logs refused to open because they are already at a
    /// higher ownership term than the node holds (#314). The store minted that term and has since
    /// forgotten it, so the shard is refused by every node until its token passes the log's term.
    /// The store raises it only for a report that is still current: the shard is still the node's,
    /// under the token the node tried.
    /// </summary>
    private void RaiseStaleTerms(string nodeName, StaleTermDto[] reports)
    {
        foreach (var report in reports)
        {
            try
            {
                if (_membership.RaiseTerm(new ShardKey(report.Shard), nodeName, report.HeldToken, report.LogTerm) is { } raised)
                    LogShardTermRaised(_logger, report.Shard, nodeName, report.HeldToken, report.LogTerm, raised.FencingToken);
            }
            catch (Exception exception)
            {
                // The node reports again on its next heartbeat; the heartbeat itself must not fail.
                LogShardTermRaiseFailed(_logger, report.Shard, nodeName, exception.Message, exception);
            }
        }
    }

    /// <summary>
    /// Takes the originators shard directories record, from a node's registration or from the
    /// report of an open its record refused (#335), and makes the membership store agree with them:
    /// see <see cref="IMembershipStore.AdoptOriginators"/>. A failure is logged and left for the
    /// next registration or refused open; the link itself must not fail over it.
    /// </summary>
    private void AdoptRecordedOriginators(string nodeName, RecordedOriginatorDto[] reports)
    {
        try
        {
            var adoption = _membership.AdoptOriginators([.. reports.Select(static r => r.ToRecorded())]);
            foreach (var changed in adoption.Changed)
                LogShardOriginatorAdopted(_logger, changed.Shard.Value, changed.Originator, nodeName);
            foreach (var contested in adoption.Collisions)
                LogShardOriginatorContested(_logger, contested.Shard.Value, contested.Originator, nodeName);
        }
        catch (Exception exception)
        {
            LogShardOriginatorAdoptFailed(_logger, nodeName, exception.Message, exception);
        }
    }

    [LoggerMessage(EventId = 1770, EventName = "ShardOriginatorAdopted", Level = LogLevel.Warning,
        Message = "Shard {Shard} now mints AutoInc ids under originator {Originator}, from the originator records node '{NodeName}' " +
            "reported: its own directory's record, or a fresh number because another shard's directory records the one it held. The " +
            "membership store had forgotten the originators it minted. Expected once per shard after a hub restart on an in-memory " +
            "store, a store restored from an older backup, or a cluster restored from an archive.")]
    private static partial void LogShardOriginatorAdopted(ILogger logger, ulong shard, ushort originator, string nodeName);

    [LoggerMessage(EventId = 1771, EventName = "ShardOriginatorContested", Level = LogLevel.Error,
        Message = "Shard {Shard}'s directory records AutoInc originator {Originator}, and so does another shard's (read by node " +
            "'{NodeName}'). Two shards minting under one prefix can repeat each other's ids, so neither record is adopted, and a " +
            "shard whose assignment disagrees with its record stays closed. An operator has to decide which shard keeps the originator.")]
    private static partial void LogShardOriginatorContested(ILogger logger, ulong shard, ushort originator, string nodeName);

    [LoggerMessage(EventId = 1772, EventName = "ShardOriginatorAdoptFailed", Level = LogLevel.Warning,
        Message = "Could not adopt the originators node '{NodeName}' reported ({Reason}); the node reports them again on its next registration or refused open.")]
    private static partial void LogShardOriginatorAdoptFailed(ILogger logger, string nodeName, string reason, Exception exception);

    [LoggerMessage(EventId = 1767, EventName = "ShardTermRaised", Level = LogLevel.Warning,
        Message = "Shard {Shard}: node '{NodeName}' found its log at ownership term {LogTerm}, past the token {HeldToken} the " +
            "membership store holds, so the store had forgotten a term it minted; the token is now {FencingToken} and the node " +
            "reopens the shard under it. Expected once per moved shard after a hub restart on an in-memory store, or a store " +
            "restored from an older backup.")]
    private static partial void LogShardTermRaised(ILogger logger, ulong shard, string nodeName, long heldToken, long logTerm, long fencingToken);

    [LoggerMessage(EventId = 1768, EventName = "ShardTermRaiseFailed", Level = LogLevel.Warning,
        Message = "Shard {Shard}: could not raise its fencing token for node '{NodeName}' ({Reason}); the node reports it again on its next heartbeat.")]
    private static partial void LogShardTermRaiseFailed(ILogger logger, ulong shard, string nodeName, string reason, Exception exception);

    [LoggerMessage(EventId = 1766, EventName = "HandoffAbortedBeforeImport", Level = LogLevel.Warning,
        Message = "Handoff {HandoffId}: failed before any import was sent, so nothing was imported; player {Player} stays on " +
            "shard {FromShard} (destination was {ToShard}).")]
    private static partial void LogHandoffAbortedBeforeImport(
        ILogger logger, string handoffId, string player, ulong fromShard, ulong toShard, Exception failure);

    [LoggerMessage(EventId = 1710, EventName = "HandoffUnresolved", Level = LogLevel.Warning,
        Message = "Handoff {HandoffId}: the import request to shard {ToShard}'s owner timed out or the link died — the " +
            "destination may or may not hold the import. Player {Player} stays frozen on shard {FromShard} until the " +
            "origin's reconciler learns the truth from the destination's log; unavailable beats duplicated.")]
    private static partial void LogHandoffUnresolved(ILogger logger, string handoffId, string player, ulong fromShard, ulong toShard);

    [LoggerMessage(EventId = 1722, EventName = "HandoffRequestStale", Level = LogLevel.Debug,
        Message = "Dropped a transfer request for {Player} from shard {FromShard}: sender '{SenderNode}' vs owner '{OwnerNode}', token {OwnerToken} vs {RequestToken}.")]
    private static partial void LogHandoffRequestStale(
        ILogger logger, string player, ulong fromShard, string senderNode, string? ownerNode, long ownerToken, long requestToken);

    [LoggerMessage(EventId = 1712, EventName = "HandoffRequested", Level = LogLevel.Information,
        Message = "Player {Player} crossed shard {FromShard}'s boundary past the margin; the origin requested a transfer to shard {ToShard}.")]
    private static partial void LogHandoffRequested(ILogger logger, string player, ulong fromShard, ulong toShard);

    [LoggerMessage(EventId = 1713, EventName = "HandoffRateLimited", Level = LogLevel.Debug,
        Message = "Suppressed a boundary-triggered transfer of player {Player} (shard {FromShard} -> {ToShard}): within " +
            "Cluster:HandoffMinIntervalMs ({MinIntervalMs}ms) of the previous transfer. Hysteresis working as intended.")]
    private static partial void LogHandoffRateLimited(ILogger logger, string player, ulong fromShard, ulong toShard, int minIntervalMs);

    [LoggerMessage(EventId = 1714, EventName = "HandoffResolvedRemotely", Level = LogLevel.Information,
        Message = "Handoff {HandoffId}: a node's reconciler resolved the stranded saga for player {Player} — released: " +
            "{Released} (shard {FromShard} -> {ToShard}); session maps and gateways were notified late but correctly.")]
    private static partial void LogHandoffResolvedRemotely(
        ILogger logger, string handoffId, string player, bool released, ulong fromShard, ulong toShard);

    [LoggerMessage(EventId = 1717, EventName = "TransferListenerFailed", Level = LogLevel.Error,
        Message = "IShardTransferListener '{Listener}' threw for player {Player}; the transfer itself is durable, but the " +
            "application's session map may be stale until the listener is invoked again (it is idempotent by contract).")]
    private static partial void LogTransferListenerFailed(ILogger logger, string listener, string player, Exception exception);

    [LoggerMessage(EventId = 1724, EventName = "ShardDrainCompleted", Level = LogLevel.Information,
        Message = "Shard {Shard} drained from node '{Origin}' to node '{Destination}' under fencing token {FencingToken}: " +
            "quiesce (snapshot + close) {QuiesceMs:F0}ms, destination open (recovery) {OpenMs:F0}ms. Gateways swapped; clients observed a pause, not a disconnect.")]
    private static partial void LogDrainCompleted(
        ILogger logger, ulong shard, string origin, string destination, long fencingToken, double quiesceMs, double openMs);

    [LoggerMessage(EventId = 1725, EventName = "ShardDrainFailed", Level = LogLevel.Warning,
        Message = "The drain of shard {Shard} from node '{Origin}' to node '{Destination}' failed ({Reason}). " +
            "If the shard was already quiesced it was handed back to the origin (or reopens there when the draining mark expires); queued gateway calls flushed to the current owner.")]
    private static partial void LogDrainFailed(ILogger logger, ulong shard, string origin, string destination, string reason);

    [LoggerMessage(EventId = 1729, EventName = "ShardDrainApplyPushFailed", Level = LogLevel.Warning,
        Message = "The drain of shard {Shard} could not push assignments to destination '{Destination}' ({Reason}); membership already records the move, " +
            "so the destination opens the shard on its next heartbeat and gateway connect retries cover the gap.")]
    private static partial void LogDrainApplyPushFailed(ILogger logger, ulong shard, string destination, string reason);

    [LoggerMessage(EventId = 1731, EventName = "RebalanceMoving", Level = LogLevel.Information,
        Message = "Rebalance: node '{Origin}' is sustained-hot ({OriginUtilization:P0} over Cluster:RebalanceWindowSeconds, past Cluster:RebalanceHotUtilization); " +
            "moving shard {Shard} (its own sustained load {ShardUtilization:P0}) to '{Target}' ({TargetUtilization:P0}) — the pair's maximum strictly improves.")]
    private static partial void LogRebalanceMoving(
        ILogger logger, ulong shard, string origin, double originUtilization, string target, double targetUtilization, double shardUtilization);

    [LoggerMessage(EventId = 1732, EventName = "RebalanceSingleShardHot", Level = LogLevel.Warning,
        Message = "Node '{Node}' is sustained-hot ({Utilization:P0}) but owns a single shard ({Shard}) — nothing can be shed. This is the granularity " +
            "ceiling: the unit of elasticity is the shard, and this node's whole load lives in one. Finer split lines at strategy registration are the fix " +
            "(docs/design/elastic-rebalancing.md); no cluster size changes this. Logged at most once per Cluster:ShardMoveMinIntervalMs.")]
    private static partial void LogRebalanceSingleShardHot(ILogger logger, string node, double utilization, ulong shard);

    [LoggerMessage(EventId = 1733, EventName = "RebalanceNoFit", Level = LogLevel.Warning,
        Message = "Node '{Node}' is sustained-hot ({Utilization:P0}) but no move helps: every candidate shard is inside its move floor, has no sustained " +
            "load of its own, or would not lower the pair's maximum against '{Target}' ({TargetUtilization:P0}) by Cluster:RebalanceMinGain — relocating a " +
            "whole hotspot, or a shard too small to matter, is not a rebalance. Logged at most once per Cluster:ShardMoveMinIntervalMs.")]
    private static partial void LogRebalanceNoFit(ILogger logger, string node, double utilization, string target, double targetUtilization);

    [LoggerMessage(EventId = 1735, EventName = "ProvisionTicketIssued", Level = LogLevel.Information,
        Message = "Capacity: provision ticket '{TicketId}' issued for node '{NodeName}' (attempt {Attempt}): {Reason}. " +
                  "Waiting Cluster:ProvisionTicketTimeoutMs for it to join membership.")]
    private static partial void LogProvisionTicketIssued(ILogger logger, string ticketId, string nodeName, int attempt, string reason);

    [LoggerMessage(EventId = 1736, EventName = "ProvisionFulfilled", Level = LogLevel.Information,
        Message = "Capacity: node '{NodeName}' joined membership, fulfilling ticket '{TicketId}' after {LatencyMs:F0}ms; " +
                  "the rebalance loop spreads onto it from here.")]
    private static partial void LogProvisionFulfilled(ILogger logger, string nodeName, string ticketId, double latencyMs);

    [LoggerMessage(EventId = 1737, EventName = "ProvisionTicketExpired", Level = LogLevel.Warning,
        Message = "Capacity: ticket '{TicketId}' expired — node '{NodeName}' did not join within Cluster:ProvisionTicketTimeoutMs " +
                  "({TimeoutMs}ms). This was attempt {Attempt}; should it still arrive, it will be decommissioned unless shards were waiting for it.")]
    private static partial void LogProvisionTicketExpired(ILogger logger, string ticketId, string nodeName, int timeoutMs, int attempt);

    [LoggerMessage(EventId = 1738, EventName = "ProvisionGaveUp", Level = LogLevel.Error,
        Message = "Capacity: {Attempts} provision attempts failed or expired; the loop has stopped asking and the " +
                  "melange-capacity health check is now unhealthy. Money is involved, so repeated failure means a human: " +
                  "fix the provisioner (or add a node by hand) — a ticket-named node joining clears this.")]
    private static partial void LogProvisionGaveUp(ILogger logger, int attempts);

    [LoggerMessage(EventId = 1739, EventName = "ProvisionLateArrivalDecommissioned", Level = LogLevel.Warning,
        Message = "Capacity: node '{NodeName}' arrived after its ticket '{TicketId}' expired and owns nothing; " +
                  "decommissioning the surplus. At-least-once provisioning made safe by fencing — a cost, never a correctness problem.")]
    private static partial void LogProvisionLateArrivalDecommissioned(ILogger logger, string nodeName, string ticketId);

    [LoggerMessage(EventId = 1740, EventName = "ProvisionerCallFailed", Level = LogLevel.Warning,
        Message = "Capacity: the provisioner's {Operation} threw: {Reason}")]
    private static partial void LogProvisionerCallFailed(ILogger logger, string operation, string reason);

    [LoggerMessage(EventId = 1741, EventName = "ProvisionSkippedGranularity", Level = LogLevel.Warning,
        Message = "Capacity: every one of the {LiveNodes} live node(s) is sustained-hot, but only {TotalShards} shard(s) exist — " +
                  "a new node could not receive a whole shard, so provisioning is refused. The granularity ceiling: " +
                  "relief needs more shards (finer boundaries at strategy registration), not more nodes.")]
    private static partial void LogProvisionSkippedGranularity(ILogger logger, int liveNodes, int totalShards);

    [LoggerMessage(EventId = 1742, EventName = "ProvisionAtCeiling", Level = LogLevel.Warning,
        Message = "Capacity: every one of the {LiveNodes} live node(s) is sustained-hot (hottest {HottestUtilization:P0}) and the " +
                  "fleet is at Cluster:MaxNodes ({MaxNodes}). The ceiling is doing its job; raising it is a spending decision, so it is yours.")]
    private static partial void LogProvisionAtCeiling(ILogger logger, int liveNodes, int maxNodes, double hottestUtilization);

    [LoggerMessage(EventId = 1743, EventName = "ProvisionLateArrivalKept", Level = LogLevel.Information,
        Message = "Capacity: node '{NodeName}' arrived after its ticket '{TicketId}' expired, but registration assigned it " +
                  "shards that were waiting for an owner — capacity arrived late but arrived, so it stays.")]
    private static partial void LogProvisionLateArrivalKept(ILogger logger, string nodeName, string ticketId);

    [LoggerMessage(EventId = 1744, EventName = "ScaleInStarting", Level = LogLevel.Information,
        Message = "Scale-in: aggregate sustained load {Aggregate:F2} across {LiveNodes} node(s) fits on one fewer at " +
                  "{Remainder:P0}, under Cluster:RebalanceColdUtilization ({Cold}); consolidating the emptiest node " +
                  "'{Victim}' ({VictimUtilization:P0}, {Shards} shard(s)) onto the rest.")]
    private static partial void LogScaleInStarting(
        ILogger logger, string victim, double victimUtilization, double aggregate, int liveNodes, double remainder, double cold, int shards);

    [LoggerMessage(EventId = 1745, EventName = "ScaleInDecommissioning", Level = LogLevel.Information,
        Message = "Scale-in: node '{NodeName}' owns nothing and the fleet is still cold at the last-moment re-check; " +
                  "handing it back to the provisioner.")]
    private static partial void LogScaleInDecommissioning(ILogger logger, string nodeName);

    [LoggerMessage(EventId = 1746, EventName = "ScaleInAborted", Level = LogLevel.Warning,
        Message = "Scale-in of '{NodeName}' stopped: {Reason}. The node stays and nothing was lost — consolidation is an " +
                  "optimization, and aborting one is free.")]
    private static partial void LogScaleInAborted(ILogger logger, string nodeName, string reason);

    [LoggerMessage(EventId = 1748, EventName = "ShardReaped", Level = LogLevel.Warning,
        Message = "Shard {Shard} was reaped: '{Owner}' confirmed it held nothing of its own and deleted it, and the hub " +
            "has forgotten the assignment. Its originator is retired rather than reused; visiting the shard key again " +
            "creates a new shard.")]
    private static partial void LogShardReaped(ILogger logger, ulong shard, string owner);

    [LoggerMessage(EventId = 1752, EventName = "ShardReapDeleteFailed", Level = LogLevel.Error,
        Message = "Shard {Shard} was reaped — its membership row is gone and its originator is retired — but node '{Owner}' did not confirm the " +
            "delete of its directory ({Reason}). The shard is out of the cluster and no ids can collide; what is left is an orphaned directory on " +
            "that node, or the shard's data in the shard storage, to be removed by hand. Visiting the key again creates a new shard under a " +
            "new originator.")]
    private static partial void LogShardReapDeleteFailed(ILogger logger, ulong shard, string owner, string reason);

    [LoggerMessage(EventId = 1749, EventName = "ShardReapRefused", Level = LogLevel.Information,
        Message = "Reap of shard {Shard} refused by its owner '{Owner}': {Reason}. The hub asks from a sampled view and " +
            "the owner settles it under the shard's own lock, so a refusal is the check working rather than a failure.")]
    private static partial void LogShardReapRefused(ILogger logger, ulong shard, string owner, string reason);

    [LoggerMessage(EventId = 1759, EventName = "NodeLinkLostDeclaredDead", Level = LogLevel.Warning,
        Message = "Shard node '{NodeName}' lost its node link and did not reconnect within a heartbeat interval; declared dead {SilenceMs:F0}ms after its last heartbeat (Cluster:FastFailoverOnLinkLoss), and {Moved} shard(s) reassigned with bumped fencing tokens.")]
    private static partial void LogNodeLinkLostDeclaredDead(ILogger logger, string nodeName, double silenceMs, int moved);

    [LoggerMessage(EventId = 1755, EventName = "DeadNodeSweepFailed", Level = LogLevel.Error,
        Message = "The dead-node sweep failed ({Reason}); no node was declared dead this tick, and the next tick tries again.")]
    private static partial void LogDeadNodeSweepFailed(ILogger logger, string reason, Exception exception);

    [LoggerMessage(EventId = 1758, EventName = "UnownedSourceRefused", Level = LogLevel.Warning,
        Message = "Refused '{MessageType}' for shard {Shard} from node '{NodeName}', which does not own it (owner: {Owner}). A fenced node is still publishing; it stops once it learns it lost the shard.")]
    private static partial void LogUnownedSourceRefused(ILogger logger, string messageType, ulong shard, string nodeName, string owner);

    [LoggerMessage(EventId = 1734, EventName = "RebalanceEvaluationFailed", Level = LogLevel.Warning,
        Message = "A rebalance tick failed to evaluate ({Reason}); the loop continues on its next tick.")]
    private static partial void LogRebalanceEvaluationFailed(ILogger logger, string reason);

    [LoggerMessage(EventId = 1711, EventName = "ReplicaStreamBootstrapped", Level = LogLevel.Warning,
        Message = "Node '{NodeName}' subscribed replication from LSN {StaleCursor}, below the hub log's truncation base " +
            "{BaseLsn}; the gap cannot be served from the log, so the full Replicated state ({Rows} row(s)) was sent as a " +
            "reset at LSN {ResetLsn} and the stream resumes from there.")]
    private static partial void LogReplicaBootstrapped(
        ILogger logger, string nodeName, ulong staleCursor, ulong baseLsn, ulong resetLsn, int rows);
}
