namespace MelangeDB.Core;

/// <summary>How a shard's warm replica holds its tables (<c>Cluster:ReplicaResidency</c>).</summary>
public enum ReplicaResidency
{
    /// <summary>As the owner does: the same <c>Residency:*</c> resolution, the same memory cost.</summary>
    Owner,

    /// <summary>Every table paged, whatever its attribute or <c>Residency:*</c> says.</summary>
    Paged,
}

/// <summary>Where a cluster's shards live (<c>Cluster:ShardStorage</c>), the same on every node.</summary>
public enum ShardStorageKind
{
    /// <summary>The default: <c>Cluster:ShardDataPath</c> on a filesystem every shard node reaches.</summary>
    FileSystem,

    /// <summary>
    /// Azure Blob Storage, from the <c>MelangeDB.Storage.Azure</c> package
    /// (<c>UseAzureBlobShardStorage()</c>); <c>Cluster:ShardDataPath</c> is then a node-local working
    /// directory that must not be shared. Not shipped in 0.6.0: the package is not published, only
    /// built from source, until the commit path no longer holds a pool thread per call (docs/CLUSTERING.md).
    /// </summary>
    AzureBlob,

    /// <summary>
    /// Beta. Azure Files, through its REST API (no mounted share), from the
    /// <c>MelangeDB.Storage.Azure</c> package (<c>UseAzureFilesShardStorage()</c>);
    /// <c>Cluster:ShardDataPath</c> is then a node-local working directory that must not be shared.
    /// </summary>
    AzureFiles,
}

/// <summary>
/// The Azure Blob shard storage's settings (<c>Cluster:AzureBlob:*</c>), read when
/// <see cref="ClusterOptions.ShardStorage"/> is <see cref="ShardStorageKind.AzureBlob"/>.
/// </summary>
public sealed class AzureBlobShardStorageOptions
{
    /// <summary>
    /// The storage account's blob endpoint, such as <c>https://{account}.blob.core.windows.net</c>,
    /// authenticated with <c>DefaultAzureCredential</c> (a managed identity in Azure). Set this or
    /// <see cref="ConnectionString"/>, not both.
    /// </summary>
    public string ServiceUri { get; set; } = "";

    /// <summary>A connection string instead of <see cref="ServiceUri"/>, for the emulator or where identity isn't available. A secret.</summary>
    public string ConnectionString { get; set; } = "";

    /// <summary>The blob container, created if missing.</summary>
    public string Container { get; set; } = "melange-shards";

    /// <summary>A name prefix inside the container, so several clusters can share one. Empty for none.</summary>
    public string Prefix { get; set; } = "";

    /// <summary>
    /// Under <c>CommitLog:FsyncPolicy = OnCommit</c>, the shortest time between the start of two
    /// appends on one shard: it bounds the request bill, and adds up to this long to a commit.
    /// </summary>
    public int MinAppendIntervalMs { get; set; } = 50;

    /// <summary>
    /// The most threads the storage keeps for its own requests: saved files' uploads, segment
    /// preparations and seals, replicas' refreshes, and ranged reads' helpers, which then never wait
    /// for or hold a thread of the .NET thread pool. 0, the default, is twice the logical processors,
    /// from 16 to 64; at most 1024. Threads start as work arrives and end when idle.
    /// </summary>
    public int IoThreads { get; set; }
}

/// <summary>
/// The Azure Files shard storage's settings (<c>Cluster:AzureFiles:*</c>), read when
/// <see cref="ClusterOptions.ShardStorage"/> is <see cref="ShardStorageKind.AzureFiles"/>. The share is
/// reached through the Files REST API only; it is never mounted.
/// </summary>
public sealed class AzureFilesShardStorageOptions
{
    /// <summary>
    /// The storage account's file endpoint, such as <c>https://{account}.file.core.windows.net</c>,
    /// authenticated with <c>DefaultAzureCredential</c> (a managed identity in Azure), which needs a
    /// role such as Storage File Data Privileged Contributor on the share. Set this or
    /// <see cref="ConnectionString"/>, not both.
    /// </summary>
    public string ServiceUri { get; set; } = "";

    /// <summary>A connection string instead of <see cref="ServiceUri"/>, where identity isn't available. A secret.</summary>
    public string ConnectionString { get; set; } = "";

    /// <summary>The file share, on the SMB protocol. It must exist: the driver never creates or resizes a share.</summary>
    public string Share { get; set; } = "melange-shards";

    /// <summary>A directory inside the share, so several clusters can share one. Empty for the share's root.</summary>
    public string Prefix { get; set; } = "";

    /// <summary>
    /// Under <c>CommitLog:FsyncPolicy = OnCommit</c>, the shortest time between the start of two
    /// appends on one shard: it bounds how much of the share's IOPS a busy shard takes, and adds up
    /// to this long to a commit.
    /// </summary>
    public int MinAppendIntervalMs { get; set; } = 20;

    /// <summary>
    /// The size of each log segment file, set when it is created: a share counts every file's whole
    /// size against its provisioned capacity, written or not, and each open shard holds its live
    /// segment and the one prepared next. 1 MiB to 1 GiB; a batch larger than this gets a segment of
    /// its own size.
    /// </summary>
    public long SegmentBytes { get; set; } = 16L * 1024 * 1024;

    /// <summary>
    /// The most threads the storage keeps for its own requests: saved files' uploads, segment
    /// preparations, replicas' refreshes, and ranged reads' helpers, which then never wait for or hold
    /// a thread of the .NET thread pool. 0, the default, is twice the logical processors, from 16 to
    /// 64; at most 1024. Threads start as work arrives and end when idle.
    /// </summary>
    public int IoThreads { get; set; }
}

/// <summary>The role a node plays in a cluster (<c>Cluster:Role</c>).</summary>
public enum ClusterRole
{
    /// <summary>
    /// Not clustered. The default — a single-node deployment ignores placement entirely and
    /// behaves exactly as it did before clustering existed.
    /// </summary>
    None,

    /// <summary>
    /// The hub: identity, <c>Global</c> and <c>Replicated</c> tables, the Postgres tier, shard
    /// assignment, and the gateway. Exactly one per cluster.
    /// </summary>
    Hub,

    /// <summary>
    /// A shard node: <c>Partitioned</c> tables for its assigned shards, and the scheduled
    /// reducers whose timer rows live in those shards.
    /// </summary>
    Shard,
}

/// <summary>When the shard-span debug check runs (<c>Cluster:ShardSpanCheck</c>).</summary>
public enum ShardSpanCheckMode
{
    /// <summary>
    /// Enabled when the entry assembly is a Debug build (JIT tracking enabled) — the check exists
    /// to turn a placement mistake into a test failure, not to tax the production hot path. The
    /// default.
    /// </summary>
    DebugOnly,

    /// <summary>Always enabled, Release builds included.</summary>
    Always,

    /// <summary>Never enabled.</summary>
    Off,
}

/// <summary>How a gateway reaches shard nodes for its players (<c>Cluster:GatewayUpstream</c>).</summary>
public enum GatewayUpstreamMode
{
    /// <summary>
    /// One websocket per shard node, carrying every player's session as a stream of its own. A
    /// handoff opens a session, not a connection, so it costs no local port and leaves nothing in
    /// TIME_WAIT. The default.
    /// </summary>
    Shared,

    /// <summary>
    /// One websocket per player per node, as before phase 31. Each handoff closes one and opens
    /// another. Kept so a deployment can step back without a release.
    /// </summary>
    PerSession,
}

/// <summary>
/// Clustering options (<c>MelangeDb:Cluster:*</c>). Everything here is restart-only: a node's
/// role, name, and addresses are its identity in the cluster, and changing them live would be a
/// different node. <c>Role = None</c> (the default) disables all of it.
/// </summary>
public sealed class ClusterOptions
{
    /// <summary>See <see cref="ClusterRole"/>. The default, <c>None</c>, means not clustered.</summary>
    public ClusterRole Role { get; set; } = ClusterRole.None;

    /// <summary>
    /// This node's stable name — the membership store's key for assignments and fencing. Required
    /// for shard nodes; the hub defaults to <c>hub</c>.
    /// </summary>
    public string NodeName { get; set; } = "";

    /// <summary>
    /// The cluster secret: the HMAC key behind node-link mutual authentication and hub-minted
    /// identity assertions. Required whenever <see cref="Role"/> is not <c>None</c>; every node
    /// presents the same secret. Treat it like a database password — anyone holding it can join
    /// the cluster and impersonate any player (see docs/THREAT-MODEL.md).
    /// </summary>
    public string Secret { get; set; } = "";

    /// <summary>
    /// Hub only: the TCP port the node-link listener binds. 0 binds an ephemeral port (useful for
    /// tests; the bound port is logged and exposed to the process).
    /// </summary>
    public int NodeListenPort { get; set; }

    /// <summary>
    /// Hub only: the interface address the node-link listener binds. The default,
    /// <c>127.0.0.1</c>, only admits same-machine nodes — safe by construction. A multi-machine
    /// cluster sets <c>0.0.0.0</c> or a specific internal interface; every connection still has
    /// to prove the cluster secret, but widening the bind should be paired with network-level
    /// controls (see docs/THREAT-MODEL.md).
    /// </summary>
    public string NodeListenAddress { get; set; } = "127.0.0.1";

    /// <summary>Shard only: the hub's node-link address, as <c>host:port</c>.</summary>
    public string HubAddress { get; set; } = "";

    /// <summary>
    /// Shard only: the base HTTP address where this node's shard websocket endpoints are
    /// reachable by the gateway (e.g. <c>http://10.0.0.5:5001</c>). Internal infrastructure —
    /// never exposed to clients.
    /// </summary>
    public string PublicAddress { get; set; } = "";

    /// <summary>
    /// Lifetime of a hub-minted internal identity assertion. Assertions are re-minted on client
    /// re-auth; the TTL only bounds how long a captured assertion stays redeemable.
    /// </summary>
    public int AssertionTtlSeconds { get; set; } = 300;

    /// <summary>
    /// How often a shard node heartbeats the hub over its node link, and how often its dedicated
    /// liveness thread pings it. 250 ms since phase 30 (was 1000), chosen with
    /// <see cref="FailureTimeoutMs"/> from a measured soak; see docs/LOAD-TESTING.md.
    /// </summary>
    public int HeartbeatIntervalMs { get; set; } = 250;

    /// <summary>
    /// Silence after which the hub suspects a shard node dead and reassigns its shards — and,
    /// symmetrically, after which a node that cannot reach the hub considers its own shard leases
    /// expired and fences itself. The self-fencing side is what makes a wrongly-suspected-dead
    /// node stop writing players it no longer owns. 5 s since phase 30 (was 10 s): with the liveness
    /// ping, no healthy node went silent that long at any load measured, collapse included.
    /// </summary>
    public int FailureTimeoutMs { get; set; } = 5_000;

    /// <summary>
    /// Hub only, off by default: declare a node dead as soon as its node link closes and it has
    /// not reconnected within one <see cref="HeartbeatIntervalMs"/>, instead of waiting out
    /// <see cref="FailureTimeoutMs"/>. A dead process drops its link at once, so this cuts process
    /// death's detection from about the failure timeout to about a heartbeat.
    /// <para>
    /// <b>Requires shared storage that enforces exclusive file locks across hosts</b> (SMB,
    /// NFSv4 with locking, most cloud file services). The node whose link dropped may still be
    /// alive and still hold its lease; what keeps the new owner from opening the shard beside it
    /// is the old engine's lock on the shard's log, which the node holds until it dies or parks
    /// its shards at lease expiry. On storage that ignores that lock across hosts, this setting
    /// allows two writers. Phase 30's per-term log segments will remove the requirement.
    /// </para>
    /// </summary>
    public bool FastFailoverOnLinkLoss { get; set; }

    /// <summary>See <see cref="ShardSpanCheckMode"/>.</summary>
    public ShardSpanCheckMode ShardSpanCheck { get; set; } = ShardSpanCheckMode.DebugOnly;

    /// <summary>Hub only. See <see cref="GatewayUpstreamMode"/>. Read per connect, so a change applies to new sessions.</summary>
    public GatewayUpstreamMode GatewayUpstream { get; set; } = GatewayUpstreamMode.Shared;

    /// <summary>
    /// Hub only, with <see cref="GatewayUpstream"/> <c>Shared</c>: links to each shard node, new
    /// sessions taking them in turn. Clamped to 1-64. Read per session open.
    /// </summary>
    public int GatewayLinksPerNode { get; set; } = 4;

    /// <summary>
    /// Shard only: the directory per-shard engines root their commit logs and hot stores under;
    /// shard <c>k</c> lives in <c>{ShardDataPath}/shard-k</c>. With <see cref="ShardStorage"/> =
    /// <see cref="ShardStorageKind.FileSystem"/> the new owner of a reassigned shard opens the same
    /// directory, so it must be storage reachable from every shard node (phase 09 assumes shared or
    /// re-attachable volumes). With any other storage it is this node's working copy, which must
    /// <b>not</b> be shared.
    /// </summary>
    public string ShardDataPath { get; set; } = "./data/shards";

    /// <summary>Where shards are stored; see <see cref="ShardStorageKind"/>. The same on every node.</summary>
    public ShardStorageKind ShardStorage { get; set; } = ShardStorageKind.FileSystem;

    /// <summary>The Azure Blob shard storage's settings (<c>Cluster:AzureBlob:*</c>).</summary>
    public AzureBlobShardStorageOptions AzureBlob { get; set; } = new();

    /// <summary>The Azure Files shard storage's settings (<c>Cluster:AzureFiles:*</c>).</summary>
    public AzureFilesShardStorageOptions AzureFiles { get; set; } = new();

    /// <summary>
    /// Warm replicas per shard (road-to-0.4 phase 30): a second node keeps each shard's hot store
    /// current by following its log, so promoting it costs the unapplied tail instead of a full
    /// recovery. 1 (the default) places one whenever a second live shard node exists; 0 opts out.
    /// More than one is refused at startup. A replica costs its shard's resident memory again, on
    /// another node.
    /// </summary>
    public int ShardReplicas { get; set; } = 1;

    /// <summary>
    /// How a warm replica holds its shard's tables. <see cref="ReplicaResidency.Owner"/> (the
    /// default) resolves residency exactly as the owner does, so a promoted replica serves at the
    /// owner's speed from its first call. <see cref="ReplicaResidency.Paged"/> pages every table,
    /// for deployments short of memory: the replica costs disk rather than RAM, and a promoted one
    /// faults its working set in from disk as it is used.
    /// </summary>
    public ReplicaResidency ReplicaResidency { get; set; } = ReplicaResidency.Owner;

    /// <summary>
    /// Where a shard node keeps the scratch that is its own: shard hot stores (owned and replica
    /// alike), which are rebuilt on every open and never read by another node. Empty means a
    /// <c>cluster</c> folder under <c>HotStore:Path</c>. Node-local storage, never the shared
    /// <see cref="ShardDataPath"/>.
    /// </summary>
    public string LocalScratchPath { get; set; } = "";

    /// <summary>
    /// Spatial strategy only: how deep (in chunks) each shard's read-only border band reaches into
    /// its neighbours. Deeper is smoother and costs bandwidth plus memory on every node. The
    /// default is derived, not guessed: the band must cover
    /// <c>HandoffMarginChunks</c> plus the distance an entity travels during one handoff window
    /// (crossing detection + saga), which for the reference workload is
    /// 1 + ceil(8 m/s x ~1 s / 64 m per chunk) = 2 (docs/CLUSTERING.md shows the derivation).
    /// Must exceed <see cref="HandoffMarginChunks"/>; values below 1 are clamped to 1.
    /// </summary>
    public int BorderBandChunks { get; set; } = 2;

    /// <summary>
    /// Spatial strategy only: the hysteresis margin, in chunks. A handoff triggers only once an
    /// entity is strictly more than this many chunks past a block boundary, so pacing across the
    /// line never triggers one per step — after a transfer the entity must travel back through
    /// the full margin before the reverse transfer can fire. 0 disables the margin (entities
    /// transfer on first crossing, which is what creatures use regardless).
    /// </summary>
    public int HandoffMarginChunks { get; set; } = 1;

    /// <summary>
    /// The rate limit on automatic (boundary-triggered) handoffs: the hub will not start a new
    /// transfer for an entity within this many milliseconds of its previous one. The second half
    /// of hysteresis — even an entity oscillating deeper than the margin triggers a bounded
    /// number of transfers per unit time, never one per step.
    /// </summary>
    public int HandoffMinIntervalMs { get; set; } = 2_000;

    /// <summary>
    /// How long the gateway queues a drained shard's reducer calls before answering queued
    /// callers with a retryable error. Deliberately far above the handoff queue's patience:
    /// recovering a shard is slower than importing one player, and this cap exists to bound a
    /// <em>wedged</em> drain, not a normal one.
    /// </summary>
    public int DrainQueueTimeoutMs { get; set; } = 60_000;

    /// <summary>
    /// The hub's rebalance loop — off means the load view and the operator drain exist, but
    /// nothing moves a shard automatically. Off by default because a loop that relocates the
    /// world should be a decision, not a surprise.
    /// </summary>
    public bool RebalanceEnabled { get; set; }

    /// <summary>
    /// The sustained-load window: the loop acts on the window's mean, never a single heartbeat
    /// sample, and not at all until the load history actually covers the window. The first
    /// hysteresis layer.
    /// </summary>
    public int RebalanceWindowSeconds { get; set; } = 60;

    /// <summary>
    /// Sustained utilization above which a node counts as hot — the sum of its shards' write-lock
    /// busy fractions over the window. The loop then moves the largest shard whose departure
    /// provably lowers the pair's maximum (see the rebalance loop's decision rule); a hot node it
    /// cannot help is logged, not churned.
    /// </summary>
    public double RebalanceHotUtilization { get; set; } = 0.75;

    /// <summary>
    /// The least a move must lower the pair's maximum by, as a fraction of the hot node's sustained
    /// load. Without it any strict improvement justifies a drain, so once two nodes are near
    /// level, a shard with almost no load (one whose only write-lock time is its own load sampling)
    /// gets moved for a gain inside the measurement's noise. A drain pauses that shard's players;
    /// the gain has to be worth it.
    /// </summary>
    public double RebalanceMinGain { get; set; } = 0.1;

    /// <summary>
    /// The floor of the dead zone between scaling out and consolidating. In phase 13 nothing acts
    /// on cold — the gap between the two thresholds exists so the loop never chases its own wake;
    /// phase 14's scale-in is what eventually consumes it.
    /// </summary>
    public double RebalanceColdUtilization { get; set; } = 0.25;

    /// <summary>
    /// Per-shard floor between automatic moves (the <c>HandoffMinIntervalMs</c> precedent, at
    /// fleet scale): a shard that just moved — by the loop or by an operator — is not moved again
    /// by the loop for this long, whatever the load view says. Operator drains themselves are
    /// never blocked by it.
    /// </summary>
    public int ShardMoveMinIntervalMs { get; set; } = 300_000;

    /// <summary>
    /// Hub only: the hard ceiling on fleet size — the rebalance loop never provisions past it.
    /// <b>Deliberately unset by default</b> (0): when a node provisioner is registered this must
    /// be set explicitly or the hub refuses to start, because every default is wrong — a low one
    /// silently caps a deployment that meant to scale, a high one is a silent spending
    /// authorization. Irrelevant when no provisioner is registered.
    /// </summary>
    public int MaxNodes { get; set; }

    /// <summary>
    /// How long the hub waits for a provision ticket's named node to join membership before
    /// declaring the ticket expired. An expiry triggers exactly one re-request — and a second
    /// expiry raises an operator alert (EventId 1738, the <c>melange-capacity</c> health check)
    /// and stops asking. Money is involved: the posture on repeated failure is
    /// <em>tell a human</em>, never <em>keep trying</em>. Also bounds each individual provisioner
    /// call, so user code on this seam can stall neither the loop nor the hub.
    /// </summary>
    public int ProvisionTicketTimeoutMs { get; set; } = 600_000;

    /// <summary>
    /// Hub only: gates consolidation and decommissioning separately from
    /// <see cref="RebalanceEnabled"/> — giving nodes back is the half with sharp edges, and a
    /// fleet that only grows still solves the 2 p.m. problem (just not the 2 a.m. bill).
    /// </summary>
    public bool ScaleInEnabled { get; set; }

    /// <summary>
    /// Hub only: the floor on fleet size — scale-in never drains below it. Values below 1 are
    /// treated as 1.
    /// </summary>
    public int MinNodes { get; set; } = 1;

    /// <summary>
    /// Scale-in's pacing, twice over: a node the loop just provisioned is exempt from
    /// consolidation for this long (the newest node is the emptiest by definition, and the two
    /// fleet moves must never take turns), and consecutive consolidations are spaced at least
    /// this far apart. Long by default on purpose — the dead zone between
    /// <see cref="RebalanceHotUtilization"/> and <see cref="RebalanceColdUtilization"/> does the
    /// moment-to-moment damping; this floor is for the hour scale.
    /// </summary>
    public int ScaleInCooldownMs { get; set; } = 1_800_000;
}
