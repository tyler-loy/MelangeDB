# Configuration reference

Every configurable setting MelangeDB exposes, in one place.

> **The rule:** when a phase introduces a configuration item, it is added to this document **in the same
> change** that introduces it. A setting that isn't listed here doesn't exist as far as users are concerned —
> undocumented knobs are how a library becomes folklore.

This applies to every phase, not just the one that created this file.

## Status

Every row is `planned` until the phase that owns it lands, at which point its status becomes `shipped` and its
default is verified against the code rather than the plan. Treat this as a design register that becomes a
reference.

**Shipped as of phase 01** (defaults verified against `MelangeDbOptions` and friends in `MelangeDB.Core`):
`HotStore:Path`, `CommitLog:Path`, `CommitLog:FsyncPolicy`, `CommitLog:FsyncIntervalMs`, `Telemetry:Enabled`,
`Telemetry:IncludeCallerIdentity`, `Telemetry:IncludeReducerArguments`. `HotStore:Path` is created and
reserved by the engine; the in-memory store persists nothing in it until the paging engine lands in phase 07.

**Shipped as of phase 02**: `Validation:RejectNonFiniteFloats`, `Validation:MaxStringLength`,
`Validation:MaxCollectionLength`, and `Telemetry:SlowReducerMs` (defaults verified against
`ValidationOptions`/`TelemetryOptions`). Phase 02's `AddMelangeDb` also delivered the binding itself: the
whole `MelangeDb:` section binds through `IOptions<T>`/`IOptionsMonitor<T>`, so `appsettings.json`,
environment variables, and Azure App Configuration all work with no MelangeDB-specific code, and `live` keys
reach the running engine through the hosted service's reload bridge — a configuration change takes effect on
the next operation with no restart. One doc correction made when it shipped: `Diagnostics:EmitGeneratedFiles`
is a build-time switch and lives in the project file, not in `appsettings.json` — see its row.

**Shipped as of phase 03** (defaults verified against `TransportOptions`, `SubscriptionsOptions`, and
`ResumeOptions`): every `Transport:*` key, every `Subscriptions:*` key, `Resume:RetentionWindowSeconds`, and
`Telemetry:DeltaSpanSampleRatio`. One doc correction made when it shipped: the default of
`Subscriptions:BackpressurePolicy` is **`DropAndResync`**, not the `Buffer` this register originally planned —
`MaxBufferedBytes` exists to bound per-connection memory, and a default that buffers without bound past its own
trigger would make the trigger meaningless. `Buffer` remains as an explicit opt-in for trusted links.

**Shipped as of phase 05** (defaults verified against `SchedulerOptions`): every `Scheduler:*` key. Two doc
corrections made when it shipped: (1) `Scheduler:CatchUpAfterDowntime` is **`restart`**, not the `live` this
register planned — it is read exactly once, at scheduler start after recovery, which is the only moment
downtime catch-up can mean anything, and a "live" label on a startup-only key would be an empty promise;
(2) `Scheduler:MaxConcurrentTicks` shipped **accepted-and-reserved at its default of 1**: the scheduler is
a single-threaded dispatch loop on purpose, because reducer transactions serialize end to end on the
engine's single-writer lock — which covers each body, not merely each commit — and a tick worker pool
would parallelize nothing that matters (see
docs/road-to-0.1/plan-phase-05.md, scheduler fairness). Values above 1 bind and validate but do not change dispatch.

**Shipped as of phase 06** (defaults verified against `EventsOptions`): every `Events:*` key. Two notes made
when it shipped: (1) `Events:RetryBackoffMs` is the **base of an exponential backoff** — each retry doubles it,
capped at 30 seconds — not a fixed delay, and the doc now says so; (2) `Events:MaxQueueDepth` bounds the
in-memory delivery *window*, not delivery itself: overflow evicts the oldest window entries and a lagging
subscriber replays from the commit log, which is the buffer that actually holds the events. Nothing is dropped;
the subscriber's checkpoint lag is the honest measure of how far behind it is.

**Shipped as of phase 07** (defaults verified against `HotStoreOptions`, `ResidencyOptions`, and
`SnapshotsOptions`): `HotStore:Engine`, `HotStore:MemoryBudgetBytes`, every `Residency:*` key, every
`Snapshots:*` key, and `CommitLog:GroupCommit`. Three notes made when it shipped: (1)
`HotStore:MemoryBudgetBytes` planned no default and shipped with a real one — `134217728` (128 MiB) —
because a paging store with an unset cap is unbounded, which is the failure mode this phase exists to
remove. (2) `CommitLog:GroupCommit` shipped **accepted-and-reserved** at its default of `true` (the
`Scheduler:MaxConcurrentTicks` precedent): at the time the engine's single-writer lock was held
across each whole transaction, fsync included, so no two appends were ever in flight for one fsync
to cover; the knob bound and validated so a future concurrent commit path could honor it without a
config break — which phase 17 did, when the durability wait moved outside the lock and batches
became real. (3) `Residency:Default` is consulted only for tables whose attribute leaves residency
unspecified — and because `Paged` is the attribute's default value, an attribute explicitly declaring
`Paged` is indistinguishable from silence; under a non-`Paged` configured default, the per-table
override is how a table is pinned back down. `Residency:<TableName>` is `careful` as planned: a
changed override applies to the running store per table (pinning faults the table wholly in,
unpinning migrates it to the buffer pool) when the store supports runtime residency control; the
in-memory store, which does not page, takes the label at restart.

**Shipped as of phase 08** (defaults verified against `PostgresOptions`, `SqlOptions`, `DiagnosticsOptions`,
and `HealthChecksOptions`): every `Postgres:*` key, `Sql:AdHocEnabled`, `Sql:OwnerRole` (a new key — see below),
`Diagnostics:ReportApplierLag`, and `HealthChecks:ApplierLagThreshold`. Three notes made when it shipped:
(1) `Sql:AdHocEnabled` gates the whole `/melange/sql` endpoint — off answers `403 sql_disabled` — and shipped
at its planned default of `false`, which is a behavior change from phases 04–07, where the endpoint answered
unconditionally; the register's row was always the contract, the endpoint simply predated it. (2) The
owner-mode per-caller authorization deferred from phase 04 landed as **a role claim**, `Sql:OwnerRole`,
following the `Auth:GuestRole` precedent — the IdP is the gate, owner capability is a claim it issues, and in
`Owner` mode a caller without the claim is refused (`403 owner_required`), never silently downgraded to
policy-enforced. (3) `Diagnostics:ReportApplierLag` gates only the *periodic re-logging* of a continuing
stall; the first stall (EventId 1601) and the recovery (1602) always log, because a silent stall is the
failure mode the phase exists to prevent.

**Shipped as of phase 04** (defaults verified against `AuthOptions`, `PoliciesOptions`, `RateLimitOptions`,
and `SqlOptions`): every `Auth:*`, `Policies:*`, and `RateLimit:*` key, plus `Sql:AdHocMode` — shipped ahead
of its phase-08 row because `/melange/sql` already returns rows, so the policy contract could not wait. Three
doc corrections made when it shipped: (1) the planned `Auth:Authority` and `Auth:Audience` keys were
**removed** rather than implemented — token validation reads the host's own JWT bearer scheme registration
(`Auth:Scheme`, a new key), and duplicating the host's authority/audience settings here would eventually
disagree with them, the same reasoning as the deliberate absence of TLS knobs; (2)
`Policies:DefaultReducerPosture` is `live`, not the `restart` this register planned — it is read per call
through the options monitor, and a cheaper-than-planned semantic is recorded, not rounded down; (3)
`Policies:UnpolicedReducerReport` stays `restart` as planned (it acts at startup only).

**Shipped as of phase 09** (defaults verified against `ClusterOptions`): every `Cluster:*` key in the table
below. The register's planned rows were reshaped when they met the implementation, and the corrections are the
design record: (1) `Cluster:Enabled` was **removed** — `Cluster:Role = None` (the default) *is* the off
switch, and two switches that can disagree are one too many; the planned `Standalone` value is spelled `None`.
(2) `Cluster:Shards` (a seed assignment list) was **removed**: shards are created at runtime
(`MelangeClusterCoordinator.EnsureShard`, or implicitly by the gateway routing to a new instance) and
ownership lives only in the membership store — a config-file copy of it would be a second source of truth.
(3) `Cluster:MembershipStore` is **not a configuration string**: the store is a DI registration —
`AddMelangeCluster()` defaults to in-memory, `AddPostgresClusterMembership()` opts into the hub's Postgres —
because a store is a component with a connection, not a name. (4) `Cluster:ShardSpanCheck` shipped as
`DebugOnly | Always | Off` rather than the planned four values: `Warn` was dropped (a warning about a
distributed commit on the hot path is a page nobody reads until it is an outage), and `ThrowInDevelopment`
is spelled `DebugOnly`, probing the entry assembly's build configuration. (5) The planned
`Cluster:FencingTokenTimeoutMs` is spelled `Cluster:FailureTimeoutMs`, because one number serves both sides
by design: the hub suspects a node dead after this much silence, and the node self-fences its writes on the
same clock — which is exactly what stops a wrongly-suspected-dead node from writing players it no longer
owns. It is `restart`, not the planned `live`: the two sides must agree on the value, and nodes learn it at
registration.

**Shipped as of phase 10** (defaults verified against `ClusterOptions`): `Cluster:BorderBandChunks`,
`Cluster:HandoffMarginChunks`, and `Cluster:HandoffMinIntervalMs`. The register's planned rows were reshaped
when they met the implementation: (1) the planned `Cluster:HandoffHysteresisMeters` is spelled in **chunks**,
not meters — MelangeDB never learns the world's metric scale (chunk decoding is the developer's
`SpatialGeometry`), so a meters knob would have been a unit the library cannot interpret — and it split into
the margin (`HandoffMarginChunks`, the crossing depth that triggers) and the rate limit
(`HandoffMinIntervalMs`, the floor between an entity's transfers), because hysteresis needs both a distance
and a time to bound pacing. (2) `Cluster:BorderBandChunks` shipped at its planned default of 2 with the
derivation documented rather than guessed (margin + one handoff window of travel; docs/road-to-0.1/plan-phase-10.md
shows the arithmetic), validated loudly at strategy construction (`≥ 1`, `> HandoffMarginChunks`, `≤` the
block dimension) and clamped on live reads — `careful` because deepening it only fully materializes on the
next border re-subscribe, when the owner sends a full band reset.

**Shipped as of phase 13** ([road-to-0.2](road-to-0.2/README.md), defaults verified against
`ClusterOptions`): `Cluster:DrainQueueTimeoutMs`, `Cluster:RebalanceEnabled`,
`Cluster:RebalanceWindowSeconds`, `Cluster:RebalanceHotUtilization`,
`Cluster:RebalanceColdUtilization`, and `Cluster:ShardMoveMinIntervalMs`. Two notes made when it
shipped: (1) `Cluster:RebalanceColdUtilization` shipped **accepted-and-reserved** (the
`GroupCommit` precedent) — phase 13's loop acts on hot only, and the key exists now so phase 14's
scale-in can honor it without a config break; (2) the hot threshold's metric is the *sum* of a
node's per-shard write-lock busy fractions, which can legitimately exceed 1.0 on a node running
several busy shard engines — the row says so, because a threshold read as "percent of one CPU"
would be tuned wrong.

**Shipped as of phase 14** (defaults verified against `ClusterOptions`): `Cluster:MaxNodes`,
`Cluster:MinNodes`, `Cluster:ScaleInEnabled`, `Cluster:ProvisionTicketTimeoutMs`, and
`Cluster:ScaleInCooldownMs` — the last a key the plan's list did not name (scale-in's pacing
needed an explicit number; see the phase's Shipped notes). `Cluster:RebalanceColdUtilization`'s
phase-13 reservation is hereby redeemed: scale-in is its consumer. The deliberate absence decided
at planning time stands: the node provisioner is a **DI registration, not a configuration string**
(`INodeProvisioner`, the membership-store precedent) — a provisioner is a component with
credentials, not a name.

**Shipped as of phase 15** (defaults verified against `BackupOptions`): `Backup:Enabled`,
`Backup:OwnerRole`, and `Backup:StreamStallTimeoutMs` — the online backup gate. The offline verbs
(`melange backup <data-dir>`, `melange backup verify`, `melange restore`) deliberately have no
configuration at all: they act on files, and the archive format is versioned in the file, not in
options. Phase 19's additions keep that posture — `restore --at-lsn`, `restore --check`, and
`melange clone` are arguments to an invocation, not settings a deployment carries. See
[BACKUP.md](BACKUP.md). Phase 21's `melange inspect` has none either, for the same reason: it reads
files, read-only, and every choice it makes is a flag ([INSPECT.md](INSPECT.md)). Phase 39's
`melange shards push|pull` is not in the 0.6.0 tool, which carries no Azure SDK while the Azure drivers
are unshipped. Built from source with them, it reads no configuration file either: `--azure-blob`,
`--container` and `--prefix` name the place the cluster's `Cluster:AzureBlob:*` settings name (phase 40
adds `--azure-files` and `--share` for `Cluster:AzureFiles:*`), and a connection string comes from an
environment variable (`env:NAME`), never the command line
([CLUSTERING.md](CLUSTERING.md#moving-a-cluster-between-a-filesystem-and-azure-blob-storage)).

**Shipped with issue #31** (defaults verified against `BulkOptions`): `Bulk:Enabled` and `Bulk:OwnerRole` —
the bulk ingestion gate. A behavior change from phases 03–12, where `/melange/bulk` answered any valid
bearer token: bulk writes bypass every reducer and its policies, so the endpoint now follows the `Sql:*`
posture — off unless opted into, and owner-role-gated when on. See the Bulk ingestion section below.

## Conventions

- **Everything lives under the `MelangeDb:` configuration section**, so a host can bind it from
  `appsettings.json`, environment variables (`MelangeDb__HotStore__Path`), Azure App Configuration, or any
  other `IConfiguration` provider with no MelangeDB-specific code. That is the point of the DI-first design —
  configuration is not a special case.
- **Bound through `IOptions<T>` / `IOptionsMonitor<T>`.** Anything marked hot-reloadable is read through
  `IOptionsMonitor<T>` and takes effect without a restart; everything else is read once at startup.
- **The builder API is sugar over configuration, never a parallel path.** `melange.UseHotStore(o => ...)` sets
  the same options object the configuration section binds, so there is exactly one source of truth and code
  wins over file only because it runs last.
- **Reload semantics:**
  - `live` — takes effect on the next operation.
  - `restart` — read at startup; changing it later requires a restart.
  - `careful` — can change at runtime, but changing it has a cost (rebuilding an index, faulting a table into
    memory) and is rate-limited.

## Core — storage and log

| Key | Type | Default | Reload | Phase | Notes |
| --- | --- | --- | --- | --- | --- |
| `HotStore:Path` | string | `./data/hot` | restart | 01 | Directory for the hot store's files: the paged store's MelangeLog segments (`main.mlog.N`, `blob.mlog.N`), deleted when the store closes and swept when it opens. Since 0.6 the paged store also deletes, once, the `main.hlog.N` and `blob.hlog.N` files a killed 0.5 process left from the FASTER engine (EventId 1521); they are never read. |
| `HotStore:Engine` | enum | `Auto` | restart | 07, 0.6 | `InMemory` \| `Paged` \| `Auto`. `Auto` picks `Paged` when the paged store package (`MelangeDB.Storage.Paged`, `UsePagedHotStore()`) is registered, else `InMemory` — selection by registration, not by path, since `HotStore:Path` always has a default. `InMemory` is a legitimate choice, not just a test double. `Paged` was called `Faster` before 0.6, after the engine the store no longer contains; `Faster` still selects the paged store through 0.6, logging EventId 1103 (Warning) each time a store is created, and stops being accepted in 0.7. `Paged` keeps the number `Faster` had (2). |
| `HotStore:PagedEngine` | — | — | — | 0.5.0, removed 0.6 | **Removed in 0.6**, with the FASTER engine: MelangeLog is the paged store's only engine. `Faster` (any case), or any value other than `MelangeLog`, **refuses to start**, naming the key and the fix, which is to remove it: running MelangeLog anyway would answer a question the operator did not ask. `MelangeLog` is accepted and ignored, since it asks for exactly what runs. Nothing migrates either way; the store is rebuilt from the commit log on every start. What it chose between, and the measurements, are in [design/hot-store-bakeoff.md](design/hot-store-bakeoff.md) and [PERFORMANCE.md](PERFORMANCE.md). MelangeLog itself: in-place updates in memory, blind appends otherwise, a background flusher, reads of flushed records through memory-mapped segments (`HotStore:MelangeLog:ReadMode`), compaction while running (`HotStore:Compaction:*`), and any primary key the commit log can record (since 0.6, #307). It preallocates its 64 MiB segment files, one ahead of the one being written, so disk use runs a segment ahead of the log. A failed disk *write* closes the database to writes (EventId 1517). EventId 1512 logs the engine in use. |
| `HotStore:NativeDirectory` | bool | `true` | restart | 0.5.0 | Keeps the paged store's key directory and secondary indexes in native copy-on-write B+trees instead of persistent trees on the managed heap. A paged row with one index costs about 30–60 bytes of native memory and no GC objects, against about 300 bytes and five objects on the managed heap; full collections no longer mark per-row objects. Each commit supersedes a version of the trees, and a superseded version's pages are freed as soon as nothing still reads it: read views and lazy key walks hold a lease on the version they read and release it when disposed or finished, so native memory tracks the live data without waiting for a collection. `HotStoreStatistics.NativeDirectoryBytes` and `melange.store.directory.native_bytes` report it; it is outside the GC heap, so dashboards and `DOTNET_GCHeapHardLimit` sizing that watch only the managed heap miss it. The store is rebuilt from the log on every start, so switching needs only a restart; `false` keeps the managed trees. |
| `HotStore:MemoryBudgetBytes` | long | `134217728` | restart | 07 | Cap on the paging buffer pool. **Excludes** resident tables, which are accounted separately — total footprint is this plus the residency report. Planned with no default; shipped with 128 MiB, because an unset cap is unbounded. Ignored by the in-memory engine, which does not page. |
| `HotStore:HashBuckets` | long | `0` (derive) | restart | 07 | The paged store's starting key-index size in buckets, rounded up to a power of two and clamped to [2^16, 2^26]. Zero derives it from `MemoryBudgetBytes`. MelangeLog's index grows by incremental rehash past 75% load, so a figure that is too small costs growth steps while a table fills; under the FASTER engine before 0.6, whose index was fixed for the store's life, it lengthened hash chains for good, which is why the setting exists (it replaced a hardcoded 65,536). Set it when the row count is known and far from what the budget implies. Ignored by the in-memory engine, which has no hash index. |
| `HotStore:Compaction:Enabled` | bool | `true` | restart | 0.5.0 | Whether the paged store reclaims log space while it runs ([#287](https://github.com/tyler-loy/MelangeDB/issues/287)). An append-only engine writes a new record for each update of a row that has left memory and keeps the old one; compaction copies a log segment's live records forward and deletes the segment, on one background thread per store, in steps of about 1 MiB that hold the store lock only for the copy, so writes and reads interleave. A segment with nothing live is deleted without copying. Off, disk grows with write volume until a restart. `melange.store.log_bytes` against `melange.store.live_bytes` shows the backlog, and EventIds 1514–1516 log its progress and failures. |
| `HotStore:Compaction:TriggerRatio` | double | `2.0` | restart | 0.5.0 | Compaction runs while a space's log is more than this many times its live bytes, and at least two segments of it are garbage. It copies the segment with the fewest live bytes first. Lower keeps disk closer to the data's size and copies more to get there; at 2 the log settles near twice the live data, plus the in-memory ring and a few segments. At least 1.1; lower is refused at startup. |
| `HotStore:Compaction:MaxBytesPerSecond` | long | `0` (uncapped) | restart | 0.5.0 | Cap on the bytes compaction copies per second, across both spaces. Uncapped, it still gives the store lock back after every step. Set it when compaction's disk writes compete with something that matters more; too low a cap lets garbage outpace it on a write-heavy table. `melange.store.compaction.relocated_bytes` is its write rate. |
| `HotStore:Compaction:MaxLogBytes` | long | `0` (none) | restart | 0.5.0 | A soft cap on the paged logs' combined size (both spaces; `melange.store.log_bytes` summed). Above it, compaction runs as hard as it can: down to a ratio of 1.1, ignoring `MaxBytesPerSecond`, and EventId 1519 warns when it starts, every five minutes while it lasts, and once when it clears. It never refuses writes: live data larger than the cap is a sizing error, and failing the store over it would only rebuild into the same state. Only `MelangeLog` compacts. |
| `HotStore:Compaction:MinFreeDiskBytes` | long | `1073741824` (1 GiB) | restart | 0.5.0 | Free space on the hot store's disk (`HotStore:Path`'s file system) below which compaction runs as hard as it can, as over `MaxLogBytes`, and EventId 1518 warns. Checked once a second; zero turns it off. If the disk fills anyway, the write that hits it fails and the database closes to writes (EventId 1517) until a restart. |
| `HotStore:MelangeLog:ReadMode` | enum | `Mmap` | restart | 0.5.0 | How `MelangeLog` reads records that have left memory: `Mmap` (a read-only memory map of each segment: a page fault rather than a system call and a copy, the faster path) \| `Pread` (`RandomAccess.Read` through the OS page cache). The difference that matters is a disk read error: under `Mmap` it is a signal (SIGBUS on Linux) that ends the process, which restarts and rebuilds; under `Pread` it is an exception, reported for the one row (EventId 1511 on a scan). Choose `Pread` where a process restart costs more than slower cold reads. Each segment is mapped whole, one map per 64 MiB of log, so a very large log (Linux allows 65,530 maps a process by default, about 4 TiB of log) needs `vm.max_map_count` raised or `Pread`. |
| `CommitLog:Path` | string | `./data/log` | restart | 01 | On a cluster hub without `AddPostgresClusterMembership()`, also where the membership store is kept (`melange.membership.json`). |
| `CommitLog:FsyncPolicy` | enum | `OnCommit` | live | 01 | `OnCommit` \| `Interval` \| `OsBuffered`. `OnCommit` is the only durable choice; the others trade a bounded window of committed-but-lost transactions for throughput and must say so in their XML docs. **This is the first throughput ceiling you will hit** — see the note below. A live change is a **durability boundary**: everything appended under the outgoing policy is fsynced before the new one takes effect, so leaving `OnCommit` can never publish a buffered LSN as durable (issue #91). On a cluster shard with `Cluster:ShardStorage = AzureBlob` (driver not published in 0.6.0), "durable" means **accepted by the storage account**: `OnCommit` commits wait for their append, at least `Cluster:AzureBlob:MinAppendIntervalMs` apart; `Interval` commits do not wait, and what built up is appended every `FsyncIntervalMs`, so a node failure **or a mere process crash** loses up to one interval (a restarted node trusts only the account). Replica ceilings, forwarded events, border copies, saved cursors and truncation are held to what has been appended under either policy, and handoff markers wait for their append even under `Interval`. `OsBuffered` is refused at startup there. |
| `CommitLog:FsyncIntervalMs` | int | `100` | live | 01 | Only read when `FsyncPolicy = Interval`. This is the size of the data-loss window. With `Cluster:ShardStorage = AzureBlob` it is also how often a busy shard appends, which sets its request bill. |
| `CommitLog:GroupCommit` | bool | `true` | live | 07/17 | Batch concurrent commits into one fsync — **honored since phase 17**, which is the concurrent commit path the phase-07 reservation waited for. Improves throughput without weakening durability: a reducer that returns has committed durably, batched or not. Only read under `FsyncPolicy = OnCommit`; `false` restores the phase-01 inline fsync, whose only argument is distrust of the batching, and the fault-injection suite is the answer to that. Like `FsyncPolicy`, a live change is a durability boundary: everything appended under the outgoing setting is fsynced before the new one takes effect. `false` is refused at startup with `Cluster:ShardStorage = AzureBlob`. |
| `Snapshots:Enabled` | bool | `true` | live | 07 | |
| `Snapshots:IntervalTransactions` | long | `100000` | live | 07 | |
| `Snapshots:IntervalBytes` | long | `268435456` (256 MiB) | live | 0.5.0 | Also snapshot once this many bytes of log have been appended since the last snapshot, short of `IntervalTransactions`. It bounds the log of a node that commits rarely but in bulk, which the transaction count alone never reached: a cluster's out-of-world shards taking only border-band mirrors, or a blob-heavy table. Each snapshot writes the whole hot store, so on a store far larger than this, raise it rather than snapshot every few hundred MiB. `0` turns the byte trigger off. |
| `Snapshots:TruncateLog` | bool | `true` | live | 07 | Truncation never passes the slowest applier or event-subscriber checkpoint regardless of this setting. Since phase 18 every one of those holders is a *named* truncation floor, and each truncation decision logs which one governed — including the decision that removes nothing. Off means the log grows without bound by design, which is also what `melange-retention` reports. |
| — | — | — | — | — | **There is deliberately no setting for reducer randomness.** `ctx.Random` comes from an `IReducerRandomProvider` resolved from DI, defaulting to `SeededReducerRandomProvider` (reproducible across processes, distinct per transaction attempt — issue #156). Replacing it is a registration, `services.AddSingleton<IReducerRandomProvider>(...)`, which is a test's business rather than a deployment's; a seed in configuration would invite production to pin one. |
| `Schema:AllowAdoption` | bool | `false` | restart | 19 | Whether a boot may adopt the running code's schema as the meaning of records already on disk — what happens the first time a directory that predates the shape sidecar boots. Sound exactly when the upgrade rule was followed (boot the old schema once, then change it), which the engine cannot verify, so **the default refuses** and the message names both branches. Turn it on for that one boot and turn it back off; the adoption logs **EventId 1008** when it proceeds. The two errors are not symmetric: refusing costs one boot and one setting, assuming wrongly costs silently mis-read rows found arbitrarily later. A once-per-directory gate by construction — a directory written by a build that has the sidecar always carries one — and adoption over an *empty* directory is a new world naming its first shape, never gated, so a fresh install never meets this. See [MIGRATION.md](MIGRATION.md). |

### Choosing an fsync policy

This is the single setting with the largest effect on write throughput, and the published ceilings
([CLUSTERING.md](CLUSTERING.md), re-measured with phase 17's group commit) still span more than an
order of magnitude:

| Policy | Sustained commits/s, one shard | What you lose on a crash |
| --- | ---: | --- |
| `OnCommit` (default), sequential caller | ~500 | Nothing. A record is on stable storage before the commit returns. |
| `OnCommit` (default), 16 concurrent callers | ~4,000 (mean 8 commits/fsync) | Nothing — group commit batches fsyncs, never skips them. |
| `Interval` (50 ms) | ~12,000 | Up to `FsyncIntervalMs` of committed transactions. |
| `OsBuffered` | disk-independent | Whatever the page cache held. |

The choice is per deployment, not per reducer, so pick for the **least forgiving** thing in the
database. Two rules of thumb:

- **Simulation state — positions, health, AI ticks, terrain edits.** `Interval` is the right
  default. The data is reconstructible or quickly re-diverges from a stale value anyway, and even
  the group-commit ceiling is a fraction of the loop's own. Note that the ceiling is *per shard*
  and adding nodes does not raise it: one crowded town square is one writer.
- **Money, inventory transfers, authentication, anything a player can dispute.** `OnCommit`. A
  bounded loss window is still a window in which a purchase can vanish.

If both live in one database, `OnCommit` is the answer and the ceiling is the cost of it. Splitting
durability classes across separate shards is possible but buys less than it looks like: the
throughput of the shard holding the strict tables is unchanged, and cross-shard reducers are the
expensive kind.

`GroupCommit` is accepted and reserved rather than effective — under the single-writer model there
are no concurrent commits to batch — so it is not a way around the `OnCommit` ceiling.

## Residency

Per-table residency, overriding the `[Table(Residency = ...)]` attribute in code.

```json
{
  "MelangeDb": {
    "Residency": {
      "ItemDefinition": "Resident",
      "PlacedBuilding": "Resident",
      "TerrainChunkData": "Paged"
    }
  }
}
```

| Key | Type | Default | Reload | Phase | Notes |
| --- | --- | --- | --- | --- | --- |
| `Residency:<TableName>` | enum | attribute value | careful | 07 | `Resident` \| `Paged` \| `Auto`. Overrides the attribute. |
| `Residency:Default` | enum | `Paged` | restart | 07 | The global default. **Leaving this at `Paged` is deliberate** — a resident-by-default store reproduces the RAM ceiling MelangeDB exists to remove, and does it as a cliff that arrives under production load. |
| `Residency:AutoThresholdBytes` | long | `8388608` | restart | 07 | Only read for tables set to `Auto`. |
| `Residency:ReportOnStartup` | bool | `true` | restart | 07 | Logs each resident table's row count and measured bytes, plus the total. The memory budget has to be observable, not theoretical. |

**Why this is configurable and not code-only:** the right residency set depends on deployment size — a 2km test
world and a 20km production world want different answers — and an operator hitting a slow scan should be able
to fix it without a code change and a redeploy.

## Relational backplane

| Key | Type | Default | Reload | Phase | Notes |
| --- | --- | --- | --- | --- | --- |
| `Postgres:ConnectionString` | string | — | restart | 08 | Absent means no relational backplane. A deployment with no backplane tables needs no Postgres at all; one that declares backplane tables without configuring this runs anyway (rows stay in the hot store) and is told so loudly at startup (EventId 1607). |
| `Postgres:Schema` | string | `melange` | restart | 08 | The Postgres schema (namespace) relational tables and the applier checkpoint live in. The schema and the checkpoint table are always created — they are the tier's own plumbing; `AutoMigrate` governs user tables only. |
| `Postgres:ApplyBatchSize` | int | `100` | live | 08 | Log records per Postgres transaction. The applier checkpoint advances only with the batch — batch and checkpoint commit atomically — so batching stays correct. |
| `Postgres:ArchiveLogRetentionHours` | double | `0` (off) | live | 25 | While archive tables are declared, keep the commit log's records from the last this-many hours, as the `archive-retention` truncation floor. Archive rows are in no hot store, so once the log truncates past one, Postgres holds the only copy — and a Postgres restored from a plain dump comes back with an older checkpoint the log can no longer serve (EventId 1611 names the lost range). Set it to at least the dump interval plus margin (`26` for nightly dumps) and such a restore catches up from the log. Leave it off when Postgres has point-in-time recovery. Costs log disk proportional to the window; inert without archive tables. Fractional hours are allowed. |
| `Postgres:AutoMigrate` | bool | `false` | restart | 08 | Off by default: schema changes against a production database should be deliberate. Governs only **additive** DDL (create table, add column); destructive disagreement is refused loudly (EventId 1604) in both settings. Off, the applier validates and stalls with the exact pending DDL in the log; running it manually recovers without a restart. |
| `Sql:AdHocEnabled` | bool | `false` | live | 08 | Gates the whole `/melange/sql` endpoint; off answers `403 sql_disabled`. Ad-hoc SQL is a tooling surface, and a deployment that never opted in should not be exposing one. |
| `Sql:AdHocMode` | enum | `PolicyEnforced` | live | 04 | `PolicyEnforced` \| `Owner`. There is no third mode and no default-to-owner — ambiguity here is a security hole. Shipped with 04 because `/melange/sql` already returns rows; `PolicyEnforced` applies row and column policies exactly as a subscription would, `Owner` deliberately bypasses them, and `[ServerOnly]` columns are excluded in **both** modes. Since 08, `Owner` additionally requires the caller's `Sql:OwnerRole` claim, may name private *relational-backplane* tables, and is the only mode that runs aggregates. |
| `Sql:OwnerRole` | string | `melange-owner` | live | 08 | The role claim that authorizes a caller when `AdHocMode` is `Owner` — the per-caller half of the two-mode contract, per the `Auth:GuestRole` precedent (the IdP is the gate). A caller without it is refused (`403 owner_required`), never silently downgraded to policy-enforced. Empty makes owner mode unusable by everyone. |

## Bulk ingestion

| Key | Type | Default | Reload | Phase | Notes |
| --- | --- | --- | --- | --- | --- |
| `Bulk:Enabled` | bool | `false` | live | #31 | Gates the whole `/melange/bulk` endpoint; off answers `403 bulk_disabled`. Off by default because bulk ingestion is a trusted-pipeline surface: rows land with **no reducer policy, no argument validation, and no reducer-body invariants** — a deployment that never opted in should not be exposing one. |
| `Bulk:OwnerRole` | string | `melange-bulk-owner` | live | #31 | The role claim that authorizes a caller on `/melange/bulk`, per the `Sql:OwnerRole` precedent (the IdP is the gate). Deliberately a **distinct key from `Sql:OwnerRole`** — read-everything and write-anything are different capabilities; an operator who wants one god-role sets both keys to the same value. A caller without it is refused (`403 owner_required`), never silently downgraded. Empty makes bulk ingestion unusable by everyone. |
| `Bulk:CreateShards` | bool | `false` | live | #115 | Whether a hub's bulk fan-out may bring destination shards into existence. Off by default: a world generator touching thousands of shard keys would otherwise turn one POST into thousands of shards, originators, and data directories, and reaping an empty one (#112) is a deliberate operator action rather than something that happens on its own — code is revertible where durable directories are not. Off, a batch routing to a shard that does not exist is refused whole **before any engine writes**, naming the shards to pre-declare with `MelangeClusterCoordinator.EnsureShard`. On, the hub creates *and opens* every missing destination up front. Ignored outside `Cluster:Role = Hub`. |

**Why this exists** (issue #31): `/melange/bulk` is the one write path where "the reducer is the
authorization boundary" does not hold — it bypasses all reducers at once, so a syntactically valid bearer
token (which, in a game, every player holds) must not be enough. `Transport:HttpEndpointsEnabled` still
turns off all plain-HTTP endpoints together; these keys gate bulk independently, so a host can serve `/sql`
to its admin console without also serving unauthenticated-in-effect bulk writes to its players.

## Backup

| Key | Type | Default | Reload | Phase | Notes |
| --- | --- | --- | --- | --- | --- |
| `Backup:Enabled` | bool | `false` | live | 15 | Gates the `/melange/backup` endpoint — the online form of `melange backup`; off answers `403 backup_disabled`. Off by default per the `Sql:*`/`Bulk:*` posture: backup reads **everything**, every table, every row, no policy — a deployment that never opted in should not be exposing that. The offline form (`melange backup <data-dir>` against a stopped server's files) needs no configuration at all. |
| `Backup:OwnerRole` | string | `melange-backup-owner` | live | 15 | The role claim that authorizes a caller on `/melange/backup`, per the `Sql:OwnerRole` precedent (the IdP is the gate). Deliberately its own key — read-everything-as-archive, read-everything-as-queries, and write-anything are three capabilities; an operator who wants one god-role sets the keys to one value. A caller without it is refused (`403 owner_required`), never silently downgraded. Empty makes the endpoint unusable by everyone. |
| `Backup:StreamStallTimeoutMs` | int | `60000` | live | 15 | How long the backup stream tolerates a stalled client before aborting and releasing the truncation pin. The pin is what makes an online backup consistent, and like every truncation pin (saga markers, subscriber checkpoints) it must be bounded — a wedged backup client must not become a full disk. |

## Agent endpoint (MCP)

**Shipped as of road-to-0.4 phase 29** (defaults verified against `McpOptions`): the gate for
`MelangeDB.Mcp`'s endpoint. The reducer allowlist is deliberately not configuration: it is named
in code (`AddMelangeMcp(mcp => mcp.AllowReducers(...))`), so a grant is visible in review and
cannot be widened by an environment variable. See [MCP.md](MCP.md).

| Key | Type | Default | Reload | Phase | Notes |
| --- | --- | --- | --- | --- | --- |
| `Mcp:Enabled` | bool | `false` | live | 29 | Gates the MCP endpoint (`{Transport:Path}/mcp`); off answers `403 mcp_disabled`. Off by default per the `Sql:*` posture: an endpoint that answers SQL is a production surface the moment it is on. |
| `Mcp:OwnerRole` | string | `melange-agent` | live | 29 | The role claim that authorizes a caller on the MCP endpoint, its own key per the `Bulk:OwnerRole`/`Backup:OwnerRole` precedent: "an agent may look" is a different capability from "a person may query". A caller without it is refused (`403 owner_required`). It grants the endpoint only; `query` still runs under `Sql:*`, so owner SQL still needs `Sql:OwnerRole`. Empty makes the endpoint unusable by everyone. |
| `Mcp:AllowReducersInProduction` | bool | `false` | live | 29 | Whether the reducers named with `AllowReducers` may be called outside the Development environment. Off, `call_reducer` refuses everywhere but Development; reads are unaffected. The failure it prevents is a write-capable agent endpoint nobody remembers is live. |

## Transport and subscriptions

| Key | Type | Default | Reload | Phase | Notes |
| --- | --- | --- | --- | --- | --- |
| `Transport:Path` | string | `/melange` | restart | 03 | |
| — | — | — | — | 03 | **There is deliberately no MelangeDB setting for HTTP version or TLS.** Those come from the host's Kestrel listener (`HttpProtocols.Http1AndHttp2AndHttp3`, default-on since .NET 8). MelangeDB maps an endpoint; it doesn't own a listener. Adding a knob here would duplicate the host's configuration and eventually disagree with it. |
| `Transport:MaxMessageBytes` | int | `4194304` | live | 03 | |
| `Transport:Serializer` | enum | `MessagePack` | restart | 03 | Behind `IMelangeSerializer`. |
| `Validation:RejectNonFiniteFloats` | bool | `true` | live | 02 | Rejects `NaN` / `±Infinity` reducer arguments during decode. A `NaN` position propagates through terrain and chunk math and poisons rows that then replicate to every client. Turning this off should feel alarming. |
| `Validation:MaxStringLength` | int | `4096` | live | 02 | |
| `Validation:MaxCollectionLength` | int | `4096` | live | 02 | |
| `Transport:CompressionEnabled` | bool | `true` | restart | 03 | `permessage-deflate`. Terrain blobs are already RLE-compressed; delta frames of many small rows are what benefit. |
| `Transport:HeartbeatIntervalMs` | int | `15000` | live | 03 | |
| `Transport:HeartbeatTimeoutMs` | int | `45000` | live | 03 | A closed socket is not the only way a client goes away; this is what makes `ClientDisconnected` fire on ungraceful drops. |
| `Transport:HttpEndpointsEnabled` | bool | `true` | restart | 03 | One-shot reducer calls, producer calls (`POST {path}/producers/{name}`, phase 26), bulk ingestion, tickets. WebSocket is the wrong shape for CLI tools and admin consoles. Bulk ingestion additionally requires its own opt-in — see the Bulk ingestion section. |
| `Transport:SchemaEndpointEnabled` | bool? | *(unset)* | live | 12 | Serves the module's [schema manifest](CLIENT-BINDINGS.md) at `{path}/schema` — the Swagger pattern. Unset follows the host environment (on in Development, off elsewhere); `true`/`false` overrides in either direction. Anonymous while on, by design: the manifest carries only what every client already receives. Off means a plain 404. |
| `Transport:MaxInitialSetChunkBytes` | int | `262144` | live | 03 | Large initial sets are chunked and interleaved so a 30MB terrain subscription can't block a movement reducer response. |
| `Resume:RetentionWindowSeconds` | int | `300` | live | 03 | How far back a reconnecting client can resume. Too small and every blip becomes a full resync; too large and it fights log compaction. |
| `Subscriptions:MaxPerConnection` | int | `64` | live | 03 | |
| `Subscriptions:BackpressurePolicy` | enum | `DropAndResync` | live | 03 | `DropAndResync` \| `Buffer` \| `Disconnect`. Applied when buffered deltas exceed `MaxBufferedBytes`: drop the delta stream and tell the client to re-establish (default, bounded memory), keep buffering (explicit opt-in, unbounded), or close the socket. Matters most during bulk terrain streaming to a slow client. |
| `Subscriptions:MaxBufferedBytes` | long | `16777216` | live | 03 | Per connection; the trigger for the policy above. |
| `Subscriptions:MaxRowsPerSubscription` | long | `100000` | live | 03 | Ceiling on an initial result set. Rejected before execution, not mid-stream. |
| `Subscriptions:MaxBytesPerSubscription` | long | `67108864` | live | 03 | The one that actually matters for blob tables. |
| `Subscriptions:MaxRangeSpan` | long | `1024` | live | 03 | Maximum width of a `BETWEEN` predicate. Lets a client stream a ring around itself but not the whole map. Does **not** apply to `col <> 0`, which has no span by construction — that shape is bounded by the row and byte ceilings alone (issue #122). |
| `Subscriptions:RequirePredicateOn` | string[] | — | live | 03 | Tables where an unbounded subscription is rejected. An entry is a table name (any predicate satisfies) or `Table.Column` (the predicate must constrain that column). Terrain and blob tables belong here. |

## Client dispatch (`MelangeClientOptions`)

The client's knobs live on `MelangeClientOptions` — a client is constructed in code, not bound from the
`MelangeDb:` configuration section — but they follow the same rule as every server key: named here in the
change that adds them. Added by the frame-tick pump, issue #26.

| Option | Type | Default | Notes |
| --- | --- | --- | --- |
| `Dispatch` | `DispatchMode` | `Immediate` | `Immediate` \| `Manual`. `Immediate` applies data frames and raises events on the receive loop as they arrive — the pre-pump behaviour, unchanged for every existing consumer. `Manual` queues whole frames and applies them only inside `MelangeClient.FrameTick()`, on the caller's thread — the game-loop mode, for hosts (Godot, Unity) whose scene graph may only be touched from their own thread. A `Manual` client that is never ticked applies nothing and completes no subscribe/reconnect; `FrameTick` on an `Immediate` client throws, so the misconfiguration is loud either way. See [CLIENT-BINDINGS.md](CLIENT-BINDINGS.md), threading. |
| `DispatchQueueLimit` | int | `65536` | Manual dispatch only: the ceiling on entries (whole frames) queued between ticks. On overflow the client synthesizes a `dispatch_overflow` error at the **head** of the queue and aborts its own socket — never dropping a delta silently (the cache would diverge without a trace) and never blocking the receive loop (a blocked loop stops answering pings, and the server convicts the client as dead illegibly). The default is deliberately in the tens of thousands: at a sustained 1,000 commits/second it is over a minute of not ticking — far past any loading screen or alt-tab — while still bounding worst-case memory. Recovery is the ordinary `ReconnectAsync` resume path once the app ticks again: the cursor never advanced past the dropped frame, so the replay picks up exactly there. |
| `Reconnect` | `ReconnectPolicy?` | `null` | Automatic reconnect (road-to-0.4 phase 28). Null leaves reconnecting to the application (`ReconnectAsync`), the pre-0.4 behaviour. Set, a dropped connection is re-dialed with backoff through the same `ReconnectAsync` resume path, so caches, subscriptions, and handlers survive the drop; `OnReconnecting`, `OnReconnected`, and `OnReconnectFailed` report it, and `OnDisconnected` fires once per outage rather than once per failed attempt. The loop stops on dispose, on `ReconnectPolicy.MaxAttempts`, and on a refusal retrying cannot fix: `unauthorized`, `denied`, `unsupported_version`, `identity_changed`, or `token_expired` without a `TokenProvider`. A reconnect welcomed as a different identity is refused before any subscription resumes. |
| `Reconnect.InitialDelay` | `TimeSpan` | `250 ms` | The wait before the first attempt. Short, because most drops are blips. |
| `Reconnect.MaxDelay` | `TimeSpan` | `30 s` | The ceiling on the wait between attempts. |
| `Reconnect.Multiplier` | double | `2.0` | How much each wait grows over the last, before jitter. |
| `Reconnect.Jitter` | double | `0.2` | The fraction of each wait taken off at random (0–1), so a restarted server is not met by every client at once. Jitter only ever shortens a wait. |
| `Reconnect.MaxAttempts` | int? | `null` | Attempts before giving up with `OnReconnectFailed`; null keeps trying for the client's lifetime. |
| `Reconnect.AttemptTimeout` | `TimeSpan` | `10 s` | How long one attempt (dial, handshake, resume) may take before it counts as failed and the next backoff starts. |
| `TokenProvider` | `Func<CancellationToken, ValueTask<string>>?` | `null` | Supplies the token for every dial (the first connect and every reconnect), taking precedence over `Token` and `TokenStore`. For expiring credentials: a dial after expiry presents a fresh token, so `token_expired` stops being fatal to automatic reconnect. A token for a different identity still refuses the reconnect. |

## Identity and policies

| Key | Type | Default | Reload | Phase | Notes |
| --- | --- | --- | --- | --- | --- |
| `Auth:Scheme` | string | `Bearer` | live | 04 | The host authentication scheme whose `JwtBearerOptions` connection tokens are validated against — `MapMelangeSocket` fails fast if it is not registered. |
| — | — | — | — | 04 | **There are deliberately no MelangeDB settings for authority, audience, or signing keys.** Those live on the host's own `AddAuthentication().AddJwtBearer(...)` registration — the IdP is the gate, and duplicating its settings here would eventually disagree with them (the same reasoning as the absent TLS knob above). The originally planned `Auth:Authority`/`Auth:Audience` rows were removed when phase 04 shipped; this row is the record. |
| `Auth:GuestRole` | string | `guest` | live | 04 | Role claim value marking IdP-issued guest tokens. **The IdP is the gate**: every connection presents a valid token, MelangeDB mints no identities, and guest-issuance throttling is the IdP's job. This setting only lets policies and caps treat guests differently; empty disables guest-specific treatment. |
| `Auth:CaptureClaims` | string[] | *(empty)* | restart | 04 | Claim types copied from a validated token onto `ReducerContext.Claims`, where a reducer can read them. Empty by default: **nothing is captured until a host names what it reads**. An allow-list rather than the whole principal, because captured claims are connection-scoped state held for a session's life, stored against a connect ticket, and — clustered — carried inside every internal identity assertion the gateway mints; an unbounded `ClaimsPrincipal` would make a large token a per-connection cost nobody declared. Matching is ordinal on the type as the token spells it, so an IdP emitting a URI-shaped type wants that URI. A repeated claim keeps every value (`GetValues`); the indexer answers the first. These are validated claims, not client-supplied arguments — which is the point: an application can record who a caller *is* according to the IdP without trusting the client to say so. Restart rather than live, because a connection's claims are fixed at authentication and a live change would apply only to sessions opened after it. |
| `Auth:TicketTtlSeconds` | int | `30` | live | 04 | Connect tickets are single-use and short-lived, so a leaked one is near-worthless. Exists because browsers cannot set WebSocket headers. |
| `Auth:ReauthGraceSeconds` | int | `120` | live | 04 | How long past token expiry a connection survives while awaiting `Reauthenticate`. Zero means expiry drops the socket — correct for a bank, wrong for a game. |
| `Auth:MaxConnectionsPerIdentity` | int | `4` | live | 04 | Without this, a valid token holds unlimited sockets, subscriptions, and rate-limit buckets. |
| `Policies:UnpolicedReducerReport` | enum | `Warn` | restart | 04 | `Off` \| `Warn` \| `Fail`. Lists client-callable reducers with no authorization policy at startup (EventId 1104). Turns "did we forget one?" into a build artifact; `Fail` refuses to start. |
| `Policies:DefaultReducerPosture` | enum | `Allow` | live | 04 | `Allow` \| `Deny`. `Deny` is safer but annotates every ordinary gameplay reducer; pair `Allow` with the report above. Governs client-originated calls only — in-process dispatch is the host's own code. |
| `RateLimit:Enabled` | bool | `true` | live | 04 | |
| `RateLimit:ReducerCallsPerSecond` | int | `20` | live | 04 | Default sustained rate; the bucket is per identity **per reducer**, so one spammed reducer cannot starve the rest of a player's actions. Rejected before a transaction opens, so it costs no log volume. Client-originated calls only. |
| `RateLimit:BurstCapacity` | int | `60` | live | 04 | Bursts pass at human click speed; sustained rates are what actually stop macros. Buckets that have refilled to this are evicted, which changes no decision: a bucket is created full, so a refilled one is indistinguishable from one that never existed. A caller mid-burst is never evicted, so the sweep can never be a way through the limit. |
| `RateLimit:PerReducer:<ReducerName>` | int | — | live | 04 | Per-reducer override of the global rate. Producers share these buckets' settings, keyed by the producer's name (one namespace with reducers), each with a bucket of its own. |
| `Producers:TimeoutSeconds` | double | `10` | live | 26 | How long one producer call may run. At the deadline its `CancellationToken` fires and the call answers `timeout`, whether or not the body honours the token — a body that ignores it is abandoned, and its pinned read view released. This is also the bound on how long one call makes the hot store keep superseded row versions. |
| `Producers:MaxResponseBytes` | int | `1048576` | live | 26 | The largest encoded producer result. Encoding stops at the cap rather than building the whole answer, and the call answers `too_many_bytes`. Page a large history through the producer's own arguments. |
| `Producers:MaxConcurrentPerConnection` | int | `4` | live | 26 | Producer calls one socket connection may have in flight. Each holds a pinned read view while it runs, so this bounds the superseded versions one client can make the hot store keep. A call past it answers `rate_limited` without running. Socket only: an HTTP call is one request. |

## Scheduling

| Key | Type | Default | Reload | Phase | Notes |
| --- | --- | --- | --- | --- | --- |
| `Scheduler:Enabled` | bool | `true` | live | 05 | Off is useful for tooling processes that must not tick the world. Timer rows are untouched while off; re-enabling fires whatever is due. |
| `Scheduler:OverrunPolicy` | enum | `Skip` | live | 05 | `Skip` \| `RunImmediately` \| `Coalesce`. Applied when a tick ran past its own interval: skip the missed fires and resume one interval after the slow tick (default — silent pile-up is how a simulation death-spirals under load), replay every missed fire back to back, or collapse them into one immediate fire. All three log (EventId 1301) and count `melange.scheduler.overruns`. |
| `Scheduler:CatchUpAfterDowntime` | enum | `FireOnce` | restart | 05 | `FireOnce` \| `CatchUpAll`, applied to repeating timers overdue at recovery. `FireOnce` is right for a simulation (the world was paused); `CatchUpAll` fires once per missed interval and is right for billing. Downtime is measured from the recovered log's tail record, since repeating timers persist no per-fire bookkeeping. Was planned `live`; corrected — it acts at scheduler start only. |
| `Scheduler:MaxConcurrentTicks` | int | `1` | live | 05 | Default 1 keeps transactions serialized. Shipped accepted-and-reserved: dispatch is a single-threaded loop because the engine's single-writer lock serializes tick transactions anyway; see the phase 05 note above. |

**There is no key for the tick cadence, and the one that matters is not configurable: the platform
timer's quantum.** A wait is rounded up to it — 15.625ms on Windows at the default system timer
resolution, finer on Linux — which is the real floor under `ScheduleAt.Interval`. Above one quantum
a repeating timer holds its cadence: the next fire is scheduled from the entry's *due* time, not
from when the tick finished, so a body costing less than the interval accumulates no lag. Below one
quantum it cannot: the fires arrive in small bursts at quantum boundaries, and
`Scheduler:OverrunPolicy` governs the rest. A 60Hz (16.67ms) interval is above the Windows quantum
and does hold.

Buying that costs a fire being **up to 2ms early** — including a one-shot `ScheduleAt.Instant`,
which may run just before the instant it names. A residual smaller than that cannot be waited for
on any of these platforms, only spun on, so the scheduler fires instead. Until it did, the re-arm
delay was rounded *up* to 16ms, one tick above the Windows quantum, so every short wait took two
quanta (~31ms) and a 16.67ms interval logged EventId 1301 on every other fire — an overrun invented
by the waiter after the reducer had already finished ([#154](https://github.com/tyler-loy/MelangeDB/issues/154)).

## Event bus

| Key | Type | Default | Reload | Phase | Notes |
| --- | --- | --- | --- | --- | --- |
| `Events:MaxQueueDepth` | int | `10000` | live | 06 | Bounded on purpose: a slow handler must not be able to grow memory without limit. Bounds the in-memory delivery window; overflow evicts the oldest entries and a lagging subscriber replays from the log — the log is the buffer, so nothing is lost. |
| `Events:HandlerRetries` | int | `3` | live | 06 | Retries after the first failed attempt; exhaustion dead-letters the event and delivery moves on. |
| `Events:RetryBackoffMs` | int | `500` | live | 06 | The **base** of an exponential backoff: each retry doubles it, capped at 30 seconds. |
| `Events:DeadLetterPath` | string | `./data/deadletter` | restart | 06 | One JSON line per poisoned event in `melange.deadletter.ndjson`: subscriber, event type, LSN, attempts, error, payload. |
| `Events:MaxPublishDepth` | int | `4` | live | 06 | Cycle guard for handlers that call reducers that publish. Each event carries its publish depth durably; a publish at the limit throws, aborting the reducer, and the handler failure dead-letters — the cycle ends loudly. |
| `Events:SubscriberExpirySeconds` | int | `604800` | live | 06 | A checkpoint whose subscriber no longer exists (handler deleted, service retired) would pin log truncation forever — a full disk on a timer. Idle past this window, it is evicted with a loud log; a returning subscriber has lost its place and starts from current state. Seven days default. |

## Cluster

Ignored entirely by single-node deployments.

Everything here is restart-only by design: a node's role, name, and addresses are its identity in the
cluster, and changing them live would be a different node. See the phase 09 status note for the planned keys
that were reshaped or removed when this shipped.

**`Cluster:ShardStorage = AzureBlob` and the `Cluster:AzureBlob:*` keys exist in 0.6.0, but the driver
package that reads them, `MelangeDB.Storage.Azure`, is not published in 0.6.0**: it is built from
source only, until the commit path no longer holds a thread-pool thread per call
([CLUSTERING.md](CLUSTERING.md#shards-on-azure-blob-storage-not-shipped-in-060)). Without it, `AzureBlob`
fails at startup naming the missing registration. The rows below describe the driver as built.

| Key | Type | Default | Reload | Phase | Notes |
| --- | --- | --- | --- | --- | --- |
| `Cluster:Role` | enum | `None` | restart | 09 | `None` \| `Hub` \| `Shard`. `None` (the default) is the whole off switch: a single-node deployment ignores placement entirely and behaves exactly as in M1. |
| `Cluster:NodeName` | string | `""` | restart | 09 | This node's stable name — the membership store's key for assignments and fencing. Required for shard nodes; the hub is `hub`. |
| `Cluster:Secret` | string | `""` | restart | 09 | The cluster secret: HMAC key behind node-link mutual authentication and hub-minted identity assertions. Required whenever `Role != None`; treat like a database password — see docs/THREAT-MODEL.md for the trust boundary it draws. |
| `Cluster:NodeListenPort` | int | `0` | restart | 09 | Hub only: the TCP port the node-link listener binds. `0` binds an ephemeral port (tests); production names one. |
| `Cluster:NodeListenAddress` | string | `127.0.0.1` | restart | 09 | Hub only: the interface the node-link listener binds. The default admits only same-machine nodes — safe by construction; a multi-machine cluster sets `0.0.0.0` or a specific internal interface. Every connection still proves the cluster secret, but widening the bind should be paired with network-level controls — see docs/THREAT-MODEL.md. |
| `Cluster:HubAddress` | string | `""` | restart | 09 | Shard only: the hub's node-link address as `host:port`. |
| `Cluster:PublicAddress` | string | `""` | restart | 09 | Shard only: the base HTTP address where this node's per-shard websocket endpoints are reachable **by the gateway**. Internal infrastructure — never handed to clients. The gateway's connects to it are bounded: each handshake (connect, Hello, Welcome) gets `Cluster:FailureTimeoutMs / 4`, held between 1 and 5 s, and a shard attachment retries for `2 × Cluster:FailureTimeoutMs` (at least 5 s) before the call it carries fails. Derived, not configured, so they move with the failure timeout they have to outlast ([#200](https://github.com/tyler-loy/MelangeDB/issues/200)). |
| `Cluster:AssertionTtlSeconds` | int | `300` | restart | 09 | How long an internal identity assertion can be redeemed (never past the client token it vouches for), which bounds how long a captured one stays usable. It does not bound the session the assertion opens: that lives by the client token's expiry plus `Auth:ReauthGraceSeconds`, as it would on a single node. |
| `Cluster:HeartbeatIntervalMs` | int | `250` | restart | 09, 30 | How often a shard node heartbeats the hub, and how often it pings it. Heartbeats renew the node's lease and piggyback assignment changes. The liveness ping renews the lease too, from a dedicated thread the hub answers inline, so a node whose thread pool is starved is not taken for dead (phase 30). |
| `Cluster:FailureTimeoutMs` | int | `5000` | restart | 09, 30 | One number, both sides: silence after which the hub suspects a node dead and reassigns its shards (bumping fencing tokens), and after which the node itself considers its lease expired and fences its own writes. The self-fencing half is what stops a wrongly-suspected-dead node from writing players it no longer owns. **The hub's value governs both halves:** a node takes it from the hub at registration and logs EventId 1757 if its own setting differs. The node's lease runs from when its last acknowledged heartbeat was *sent*, for 90% of the timeout, on a monotonic clock, and the hub measures silence on its own monotonic clock, so the lease always ends before the hub can declare death ([#214](https://github.com/tyler-loy/MelangeDB/issues/214)). With `Cluster:ShardStorage = AzureBlob` the node's value is also the storage deadline: a request is retried for this long, after which the commits waiting on it fail with an unknown outcome and the shard's log rejects writes; the node then closes the shard and asks the hub to give it to another node (EventIds 1777-1779). The hub does not hand it back to a node that said it could not reach it for six times its own `FailureTimeoutMs`, at least 30 s. When the lease ends the node refuses every commit, internal ones included ([#215](https://github.com/tyler-loy/MelangeDB/issues/215)), and parks its shards, releasing their logs (EventId 1756, [#216](https://github.com/tyler-loy/MelangeDB/issues/216)). **The hub checks each node's deadline every `FailureTimeoutMs/20` ms (25–250 ms)**, from memory, so a death is declared within a twentieth of the timeout after it expires ([#201](https://github.com/tyler-loy/MelangeDB/issues/201); it used to be up to half a timeout, 10.6–13.4 s measured at the then-default 10 s). **Defaults since phase 30: 250 ms heartbeat, 5 s timeout** (were 1 s and 10 s), chosen from a soak: with the liveness ping, the longest silence from a healthy node was 0.28 s at sustainable load, 1.8 s past the capacity knee, and 3.2 s at collapse (LOAD-TESTING.md). Raise it where nodes see longer pauses, such as multi-second garbage collections of very large heaps; `melange.cluster.heartbeat.gap` shows yours. A membership-store sweep still runs every `max(250, FailureTimeoutMs/2)` ms, for nodes the hub has not heard from since it restarted. See also `Cluster:FastFailoverOnLinkLoss`. |
| `Cluster:FastFailoverOnLinkLoss` | bool | `false` | live | 30 | Hub only. Declares a node dead as soon as its node link closes and stays closed for one `Cluster:HeartbeatIntervalMs`, instead of at `Cluster:FailureTimeoutMs`: a dead process drops its link at once, so its shards move in about a heartbeat (EventId 1759). Machine death and partitions still take the timeout. **Requires shared storage that enforces exclusive file locks across hosts** (SMB, NFSv4 with locking, most cloud file services): the node whose link dropped may still be alive and leased, and only its lock on the shard's log keeps the new owner from opening the shard beside it until that node dies or parks its shards at lease expiry. On storage that ignores the lock across hosts this allows two writers; leave it off there. Phase 30's per-term log segments will remove the requirement ([design/shard-ha.md](design/shard-ha.md)). |
| `Cluster:ShardSpanCheck` | enum | `DebugOnly` | live | 09 | `DebugOnly` \| `Always` \| `Off`. Catches the one contract MelangeDB cannot verify statically: rows mutated in one transaction must resolve to one shard. `DebugOnly` probes whether the entry assembly is a Debug build; a violation throws `ShardSpanException` and aborts with zero trace. Also armed on single-node deployments that register an `IShardStrategy` and call `AddMelangeCluster()`. |
| `Cluster:GatewayUpstream` | enum | `Shared` | live | 31 | Hub only. `Shared` \| `PerSession`. How the gateway reaches shard nodes for its players. `Shared` keeps one websocket per node (`{Transport:Path}/mux`) and carries every player's session over it as a stream with its own flow control, so a handoff opens a session rather than a connection; `PerSession` is the pre-phase-31 behaviour, one websocket per player per node (`{Transport:Path}/shard/{key}`), kept as a fallback. Nodes serve both endpoints. Read per connect: a change applies to sessions opened after it. |
| `Cluster:GatewayLinksPerNode` | int | `4` | live | 31 | Hub only, with `Cluster:GatewayUpstream` `Shared`. How many links the gateway keeps to each shard node; each new player session takes the next in turn. A link has one writer and one reader, so one link per node queues a node's sessions behind each other. Clamped to 1–64. Read per session open: a change applies to sessions opened after it, and existing links stay until they end. |
| `Cluster:ShardReplicas` | int | `1` | live | 30 | Hub only. Warm replicas per shard: a second node follows each shard's log and keeps its hot store current up to the owner's durable LSN, so when the owner dies the hub hands the shard to the replica's node, which promotes it at the cost of the unapplied tail instead of a full recovery (shards without a live replica recover cold, as before). `1` places one whenever a second live shard node exists, never on the owner, fewest-replicas-first; `0` opts out. Other values are refused at startup. Memory: a replicated shard's resident footprint is paid again on its replica's node. With `Cluster:ShardStorage = AzureBlob` (driver not published in 0.6.0) a replica keeps a copy of the shard's snapshot and log under its node's `Cluster:ShardDataPath`, downloads only when the owner's stored LSN is past the copy, at most twice a second, and is never ahead of what the account holds. That costs disk on the replica's node (the snapshot, and up to about 512 MB of log beyond it before the copy starts again from the current snapshot), read requests while the shard is written, and egress if the node is in another region. |
| `Cluster:ReplicaResidency` | enum | `Owner` | restart | 30 | Shard only. How a warm replica holds its tables. `Owner` resolves residency exactly as the owner does (`Residency:*` and the table attributes), so a promoted replica serves at the owner's speed at once. `Paged` pages every table, overriding both: the replica costs disk instead of RAM, and a promoted one faults its working set in from disk as it is used, keeping that residency until the shard next opens cold. Read when a follower starts. |
| `Cluster:LocalScratchPath` | string | `""` | restart | 30 | Node-local scratch for shard hot stores, owned (`shard-{key}`) and replica (`replica-{key}`) alike: rebuilt on every open, never read by another node, so never on shared storage. Empty means a `cluster` folder under `HotStore:Path`. Before phase 30 an owner's hot store lived under `{ShardDataPath}/shard-{key}/hot`. On a hub with `Cluster:ShardStorage = AzureBlob` or `AzureFiles`, the online cluster backup downloads one shard at a time here (`backup-{id}`) and removes it, so it needs room for the largest shard. |
| `Cluster:ShardDataPath` | string | `./data/shards` | restart | 09 | Shard only: the root under which per-shard engines keep their commit logs (`{ShardDataPath}/shard-{key}`; hot stores moved to `Cluster:LocalScratchPath` in phase 30). With `Cluster:ShardStorage = FileSystem` it must be storage every shard node can reach — reassignment means the new owner opens the shard's directory and recovers it from the shard's own log (phase 09 assumes shared or re-attachable volumes). With `AzureBlob` or `AzureFiles` it is the node's **local working directory and must not be shared**: each open of a shard, and each replica of one, gets a directory of its own under `shard-{key}/`, materialized from the account (a promoted replica keeps its copy), and an open removes what earlier ones left there. The driver only removes from a folder it created (marked `melange.workingcopy`), and refuses to open over any other files, so pointing it at a filesystem cluster's shards does not delete them. |
| `Cluster:ShardStorage` | enum | `FileSystem` | restart | 39, 40, 0.6 | `FileSystem` \| `AzureBlob` \| `AzureFiles`, the same on every node, the hub included, **and enforced**: a node states it as it registers, and a hub with another value refuses it before registering it (hub EventId 1782, node 1783), and refuses the online backup while it goes on asking. A node or hub from before the setting states none, which means `FileSystem`, so a 0.5 filesystem cluster upgrades in either order; a node with `AzureBlob` refuses such a hub and stops connecting (EventId 1775). With `AzureBlob` the place is compared too (see `Cluster:AzureBlob:Container`). Where shards live: `FileSystem` is `Cluster:ShardDataPath` on a filesystem every shard node reaches. `AzureBlob` (**not shipped in 0.6.0**: its driver package is not published, only built from source) keeps each shard's log, snapshot and sidecars in Azure Blob Storage, fenced by the storage, with no shared filesystem; it needs the `MelangeDB.Storage.Azure` package and `UseAzureBlobShardStorage()` on every shard node, and asking for it without the registration fails at startup, as an unregistered hot store does. A shard node logs EventId 1776 once at startup. Each shard's AutoInc originator is checked against every shard in the account ([#335](https://github.com/tyler-loy/MelangeDB/issues/335)), so a hub that lost its membership store cannot give one shard another's. Reaping a shard deletes it from the account. The hub's online cluster backup reads the account, and needs the same registration on the hub. Warm replicas follow the account (see `Cluster:ShardReplicas`). `AzureFiles` (phase 40, **not shipped** either, in the same unpublished package) does the same in an Azure Files share reached through the REST API only, never mounted, fenced by file leases; it needs the same package and `UseAzureFilesShardStorage()`, and the place is compared by the identity in `{Prefix}/cluster.id` in the share (see `Cluster:AzureFiles:*`). |
| `Cluster:AzureBlob:ServiceUri` | string | `""` | restart | 39, 0.6 | The storage account's blob endpoint (`https://{account}.blob.core.windows.net`), authenticated with `DefaultAzureCredential` (a managed identity in Azure), which needs the Storage Blob Data Contributor role. Set this or `ConnectionString`, not both. |
| `Cluster:AzureBlob:ConnectionString` | string | `""` | restart | 39, 0.6 | A connection string instead of `ServiceUri`: for Azurite, or where identity isn't available. **A secret**: whoever can write the container controls the data. |
| `Cluster:AzureBlob:Container` | string | `melange-shards` | restart | 39, 0.6 | The blob container, created if missing. The account (`ServiceUri` or `ConnectionString`), `Container` and `Prefix` must name the same place on every node, and that is enforced without comparing the settings: the storage keeps a random identity in `{Prefix}/cluster.id`, each node reads it before it registers (it does not register until it can, EventId 1784) and sends that. The hub refuses a node whose identity is not its own, when the storage is registered on the hub, and otherwise not that of the first node it accepted since it started (EventIds 1782, 1783). Two spellings of one account read the same identity. A container copied with its `cluster.id` is not told apart from the original. |
| `Cluster:AzureBlob:Prefix` | string | `""` | restart | 39, 0.6 | A name prefix inside the container (`{Prefix}/shard-{key}/…`), so several clusters can share one container. The same on every node of a cluster. |
| `Cluster:AzureBlob:MinAppendIntervalMs` | int | `50` | restart | 39, 0.6 | Under `CommitLog:FsyncPolicy = OnCommit`, the shortest time between the start of two appends on one shard. Every append is a billed request, and with one in flight a busy shard otherwise appends as fast as the storage answers (up to 200 a second at 5 ms), so this caps the bill (50 ms: at most 20 appends a second per shard) and adds up to this long to a commit. Commits that wait meanwhile share the next append. Ignored under `Interval`, where `FsyncIntervalMs` sets the pace. The default may move with the real-account measurements. |
| `Cluster:AzureBlob:IoThreads` | int | `0` | restart | 40, 0.6 | The most threads the storage keeps for its own requests: saved files' uploads, log segments' preparations and seals, replicas' refreshes, and the helpers of ranged downloads. They are the storage's own, so none of this waits for or holds a thread of the .NET thread pool, which a node under load can starve (measured on a real account, [phase 40](road-to-0.6/plan-phase-40.md#measured-2026-11-30-the-thread-pool-starved)). `0` is twice the logical processors, from 16 to 64; at most 1024; anything else is refused at startup. One set per node, shared by all its shards: threads start as work arrives and end after 30 s idle. A segment's preparation, which a commit may wait for, always has a thread: the other work leaves it one in eight, and replicas' refreshes take at most half. The commit log's own writes are not on these threads: they run on the committing caller's thread, which waits for them anyway. |
| `Cluster:AzureFiles:ServiceUri` | string | `""` | restart | 40, 0.6 | The storage account's file endpoint (`https://{account}.file.core.windows.net`), authenticated with `DefaultAzureCredential` (a managed identity in Azure). The driver sends the REST API's backup intent (`ShareTokenIntent.Backup`), which the Files REST API requires of an identity, so the identity needs a role such as **Storage File Data Privileged Contributor**, scoped to the share; roles for mounted access do not grant it. Set this or `ConnectionString`, not both. |
| `Cluster:AzureFiles:ConnectionString` | string | `""` | restart | 40, 0.6 | A connection string instead of `ServiceUri`, where identity isn't available. **A secret**: whoever can write the share controls the data, and an account key also mounts it. |
| `Cluster:AzureFiles:Share` | string | `melange-shards` | restart | 40, 0.6 | The file share, which **must exist and use the SMB protocol**: the driver never creates, resizes or reprovisions a share (a provisioned v2 share's size and IOPS are a deployment's decision), refuses a missing share at startup, and refuses one on NFS, which has no REST access, when the credential can read the share's properties. The account, `Share` and `Prefix` must name the same place on every node, enforced by the identity in `{Prefix}/cluster.id` as for `Cluster:AzureBlob:Container`. The share's used capacity counts every file at its full size, written or not: see `Cluster:AzureFiles:SegmentBytes`. A full share is refused with a message naming it (`the share '…' is full; raise its provisioned size`). |
| `Cluster:AzureFiles:Prefix` | string | `""` | restart | 40, 0.6 | A directory inside the share (`{Prefix}/shard-{key}/…`, created if missing), so several clusters can share one. The same on every node of a cluster. |
| `Cluster:AzureFiles:MinAppendIntervalMs` | int | `20` | restart | 40, 0.6 | Under `CommitLog:FsyncPolicy = OnCommit`, the shortest time between the start of two log writes on one shard. A provisioned v2 share bills no request, but every share has an IOPS budget, shared by all its shards, and a busy shard with one write in flight otherwise writes as fast as the share answers (a few milliseconds). 20 ms keeps a busy shard to at most 50 writes a second: 16 busy shards then take about 800 of the 3,000 IOPS of the smallest SSD share, leaving the rest for replicas' reads, takeovers, snapshots and backups. It adds up to this long to a commit; commits that wait meanwhile share the next write. Ignored under `Interval`. Not measured on a real share yet. |
| `Cluster:AzureFiles:SegmentBytes` | long | `16777216` | restart | 40, 0.6 | The size of each log segment file (16 MiB), set when it is created: a file's size does not grow by writing, and a share counts every file at its full size, written or not. Each open shard holds its live segment and the one prepared next, so 2 × this before any data, plus the 2 MiB manifest; retained segments and snapshots come on top ([CLUSTERING.md](CLUSTERING.md#shards-on-azure-files-beta) has the arithmetic). Smaller takes less of the share and truncates in finer steps; it costs a roll (create, rename, lease and a manifest write) every this many bytes of log, which at 16 MiB is rare. A batch larger than a segment gets a file of its own size, so a segment smaller than one write range (4 MiB) still works. 1048576 (1 MiB) to 1073741824 (1 GiB); anything else is refused at startup. The same on every node is not required, but expected. |
| `Cluster:AzureFiles:IoThreads` | int | `0` | restart | 40, 0.6 | As `Cluster:AzureBlob:IoThreads`, for Azure Files: the threads for saved files' uploads, log segments' preparations, replicas' refreshes, and the helpers of ranged reads and of snapshot uploads. `0` is twice the logical processors, from 16 to 64; at most 1024. |
| `Cluster:BorderBandChunks` | int | `2` | careful | 10 | Spatial strategy only: how deep each shard's read-only border band reaches into its neighbours, in chunks. Deeper is smoother and costs bandwidth plus memory on every node. The default is derived (docs/CLUSTERING.md shows the derivation): margin + the distance an entity covers during one handoff window — for the reference workload `1 + ceil(8 m/s x ~1 s / 64 m) = 2`. Must be ≥ 1 and > `HandoffMarginChunks` and ≤ the block dimension — validated loudly at strategy construction; live reads clamp instead of crashing a running node. `careful` because deepening it live only fully materializes on the next border re-subscribe (the owner then sends a full band reset). |
| `Cluster:HandoffMarginChunks` | int | `1` | live | 10 | Spatial strategy only: the hysteresis margin. An automatic handoff triggers only once an entity is *strictly more* than this many chunks past a block boundary, so after a transfer the entity must walk back through the whole margin before the reverse transfer can fire — pacing on the line triggers nothing. `0` disables the margin (creatures transfer on first crossing regardless of this setting). Must be ≥ 0 and < `BorderBandChunks`. |
| `Cluster:HandoffMinIntervalMs` | int | `2000` | live | 10 | Rate limit on automatic (boundary-triggered) handoffs: the hub will not start a new transfer for the same entity within this window. The second half of hysteresis — even an entity oscillating deeper than the margin triggers a bounded number of transfers per unit time. Must be ≥ 0. |
| `Cluster:RebalanceEnabled` | bool | `false` | live | 13 | The hub's rebalance loop — off means the load view and the operator drain exist, but nothing moves a shard automatically. Off by default because a loop that relocates the world should be a decision, not a surprise. |
| `Cluster:RebalanceWindowSeconds` | int | `60` | live | 13 | The sustained-load window: the loop acts on the window's *mean*, never a single heartbeat sample — and not at all until the load history covers the whole window, so a freshly started hub cannot mistake its first samples for sustained load. The first hysteresis layer. |
| `Cluster:RebalanceHotUtilization` | double | `0.75` | live | 13 | Sustained utilization above which a node counts as hot: the sum of its shards' write-lock busy fractions (`melange.cluster.shard.utilization`) over the window — the resource the published hotspot ceilings are ceilings on. Note the sum can legitimately exceed 1.0 on a node running several busy shard engines. |
| `Cluster:RebalanceMinGain` | double | `0.1` | live | 31 | The least a loop move must lower the pair's maximum by, as a fraction of the hot node's sustained load. Without it any strict improvement justified a drain, and once two nodes were near level the loop moved a shard with almost no load (one whose only write-lock time was its own load sampling) for a gain of a few thousandths of a percent. A drain pauses the shard's players, so the gain must be worth it. `0` restores the strict-improvement rule. |
| `Cluster:RebalanceColdUtilization` | double | `0.25` | live | 13 | The floor of the dead zone — the gap between the two thresholds exists so the loop never chases its own wake. Shipped accepted-and-reserved in phase 13; **consumed by phase 14's scale-in**: the fleet consolidates only when its aggregate sustained load fits under this threshold on one node fewer. |
| `Cluster:ShardMoveMinIntervalMs` | int | `300000` | live | 13 | Per-shard floor between automatic moves (the `HandoffMinIntervalMs` precedent, at fleet scale): a shard that just moved — by the loop *or by an operator* — is not moved again by the loop for this long, whatever the load view says. Operator drains themselves are never blocked by it. Also the cadence of the loop's stuck-hot warnings (EventIds 1732/1733). |
| `Cluster:DrainQueueTimeoutMs` | int | `60000` | live | 13 | Cap on gateway call-queueing during a drain before queued callers get a retryable error (EventId 1730). Deliberately its own key, defaulting far above the handoff queue's patience — recovering a shard is slower than importing a player, and this cap exists to bound a *wedged* drain, not a normal one. Also the floor of the drain's per-step link timeout, since quiesce and recovery scale with shard size. |
| `Cluster:MaxNodes` | int | *(unset)* | live | 14 | Hard ceiling on fleet size; the rebalance loop never provisions past it. **Deliberately no default**: a registered `INodeProvisioner` with this unset is refused loudly at startup — startup-fatal, because a deployment that registered a provisioner meant to use it, and every default is wrong: low silently caps a deployment that meant to scale, high is a silent spending authorization. Irrelevant when no provisioner is registered. |
| `Cluster:MinNodes` | int | `1` | live | 14 | Floor on fleet size; scale-in never drains below it. Values below 1 are treated as 1; a floor above the ceiling (`MinNodes > MaxNodes` with scale-in enabled and a provisioner registered) is refused at startup. |
| `Cluster:ScaleInEnabled` | bool | `false` | live | 14 | Gates consolidation and decommissioning separately from `RebalanceEnabled` — giving nodes back is the half with sharp edges, and a fleet that only grows still solves the 2 p.m. problem (just not the 2 a.m. bill). Scale-in acts only on full load-view coverage (never on an underestimate), only in a fully connected fleet, and re-checks the cold condition at the last moment before decommissioning. |
| `Cluster:ScaleInCooldownMs` | int | `1800000` | live | 14 | Scale-in's pacing, twice over: a node the loop just provisioned is exempt from consolidation for this long (the newest node is the emptiest by definition, and the two fleet moves must never take turns), and consecutive consolidations are spaced at least this far apart. Long by default on purpose — the dead zone between the hot and cold thresholds does the moment-to-moment damping; this floor is for the hour scale. |
| `Cluster:ProvisionTicketTimeoutMs` | int | `600000` | live | 14 | How long the hub waits for a provision ticket's named node to join membership before declaring the ticket expired — an expiry triggers exactly one re-request, and a second expiry raises the operator alert (EventId 1738, the `melange-capacity` health check) and stops asking. Money is involved: the posture on repeated failure is *tell a human*, never *keep trying*. Also bounds each individual provisioner call, so user code on the seam can stall neither the loop nor the hub. |

## Diagnostics

| Key | Type | Default | Reload | Phase | Notes |
| --- | --- | --- | --- | --- | --- |
| `Diagnostics:ReportApplierLag` | bool | `true` | live | 08 | A silently stalled Postgres applier — writes succeeding while the tier falls hours behind — is the dangerous failure mode. Not optional in practice. Gates only the periodic (30s) re-logging of a continuing stall's growing lag; the stall itself (EventId 1601) and the recovery (1602) always log. |
| `Diagnostics:EmitGeneratedFiles` | bool | `false` | restart | 02 | Writes source-generator output to disk. Incremental generators fail obscurely; this pays for itself. **Realized as the standard MSBuild property `<EmitCompilerGeneratedFiles>` in the consuming project file** — it acts at compile time, so it cannot be an `appsettings.json` key; the tests and sample set it, and output lands under `obj/.../generated`. |

## Telemetry

MelangeDB emits `ActivitySource` and `Meter` signals named `MelangeDB`; the **host** configures exporters and
sampling through OpenTelemetry's own configuration. These settings only control what MelangeDB emits, never
where it goes. See [OBSERVABILITY.md](OBSERVABILITY.md).

| Key | Type | Default | Reload | Phase | Notes |
| --- | --- | --- | --- | --- | --- |
| `Telemetry:Enabled` | bool | `true` | restart | 01 | Off short-circuits instrumentation entirely. With no listener attached the cost is already negligible, so this is for the paranoid rather than the pragmatic. |
| `Telemetry:IncludeCallerIdentity` | bool | `true` | live | 01 | Adds caller identity to **spans only** — never a metric dimension, which would be one time series per player. Turn off where identity is a privacy requirement. |
| `Telemetry:IncludeReducerArguments` | bool | `false` | live | 01 | Off by default: arguments can contain anything, including secrets, and the commit log already records them. |
| `Telemetry:DeltaSpanSampleRatio` | double | `0.01` | live | 03 | `melange.subscription.delta` is the highest-frequency operation in the system; tracing every one at full rate would cost more than the work. |
| `Telemetry:SlowReducerMs` | int | `50` | live | 02 | Reducers that exceed this threshold get a span event and a log entry. Pick the number as **"how long may one transaction freeze every other writer"** — a global write-latency budget, not a per-caller one. The number compared against it differs by isolation: under the default `Isolation.Serialized` it is the **whole transaction**, since the write lock covers the whole body and the durability wait after it is latency the caller paid, so a stalled disk behind a trivial body still warns. Under `Isolation.Snapshot` it is the **locked portion** alone — the body ran outside the lock and stalled nobody, so a 500 ms snapshot body does not fire this and should not. The `1003` entry carries both numbers (`LockedMs`, `DurationMs`), the isolation, and `FiredMeasure` naming which one crossed, so a reducer that is slow for its caller without being slow for the world stays visible. |
| `HealthChecks:ApplierLagThreshold` | long | `10000` | live | 08 | Transactions behind before the `melange-applier` check reports unhealthy. Applies to every applier — the hot store's included — though a decoupled applier (Postgres) is the one that realistically lags. |
| `HealthChecks:RetentionPinnedThreshold` | long | `1000000` | live | 18 | Records pinned above the log's truncation floor before the `melange-retention` check reports unhealthy — the disk-filling alarm, naming the holder. Records rather than bytes: LSNs are dense and exact, and the byte figure is on every truncation's log line where the size is known for free. **Keep it above `Snapshots:IntervalTransactions`** — the pinned distance reaches one snapshot interval in normal operation, because the head advances between snapshots while the floors are the reading taken at the last one. The default sits an order of magnitude above the default interval; raise both together. |
