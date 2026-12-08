# Glossary

The nouns MelangeDB uses, and what each one means here specifically.

> **The rule, as with [CONFIGURATION.md](CONFIGURATION.md) and [OBSERVABILITY.md](OBSERVABILITY.md):** when a
> phase introduces a concept, its noun is defined here in the same change. Vocabulary drift is how a design
> becomes unexplainable — and it already happened once, with "region" surviving in two documents after the
> concept was generalized to "shard."

## Commonly confused

These sets exist because each member sounds like the others and means something different. If you only read one
section, read this one.

### Where data lives — three independent axes

Conflating any two of these is a design error. A table declares all three.

| | Question it answers | Values |
| --- | --- | --- |
| **Tier** | *Which storage engine holds it?* | `Hot` (default), `HotWithRelationalBackplane` (hot, plus a Postgres copy), or `Archive` (Postgres only) |
| **Placement** | *Which node in a cluster holds it?* | `Partitioned`, `Replicated`, `Global`, `Local` |
| **Residency** | *Must it stay wholly in memory?* | `Resident`, `Paged` (default), `Auto` |

A table can be `Hot` + `Partitioned` + `Paged` (terrain), or `HotWithRelationalBackplane` + `Global` + `Paged` (accounts), or
`Hot` + `Replicated` + `Resident` (item definitions). They don't imply each other.

### Exposure — three levels, not two

| | Meaning |
| --- | --- |
| **Private table** | `Public = false`. Server-internal. No subscription may name it; no policy can reveal it. |
| **Public table** | Syncable to clients, *subject to* row and column policies. Public is permission to be filtered, not permission to be seen. |
| **`[ServerOnly]` column** | A column on a public table that never leaves the process. Compile-time, no per-row cost. |

### Three kinds of policy

| | Decides | Composition |
| --- | --- | --- |
| **Row policy** | Which *rows* a caller sees | **Union** — any policy admitting a row is enough |
| **Column policy** | Which *columns* a caller sees | **Intersection** — every rule must admit the column |
| **Reducer policy** | Whether a caller may *call* a reducer — or a producer, which uses the same `IReducerPolicy` | Single decision |

Rows union, columns intersect. Getting this backwards produces either a leak or an unusable system.

Policies are evaluated **per row op**, when the row they guard is written — not when a table they
*read* changes. A row that becomes visible because a different row changed is not delivered until the
subscription is re-established; neither touching the row nor re-scoping picks it up. See
[THREAT-MODEL.md](THREAT-MODEL.md#when-policies-are-evaluated--and-when-they-are-not).

### Delta vs. domain event

Both flow out of the commit log; they are not the same thing.

- A **delta** is a row change sent to a *client* because it subscribed to a query.
- A **domain event** is an application-level fact (`PlayerDied`) published to *server-side handlers*.

### Identity vs. ConnectionId vs. session

- **Identity** — *who*. Stable across reconnects and restarts.
- **ConnectionId** — *which socket*. One identity may hold several at once.
- **Session** — a client's live attachment. Distinct from "someone ran an admin query," which must not fire
  lifecycle reducers.

### Applier vs. projection

- A **projection** is a *derived copy* of state — the hot store, the Postgres tier, a client's row cache.
- An **applier** is the *component* that advances a projection by consuming the log.

Appliers are the verb; projections are the noun.

### Isolation, and the two meanings of "snapshot"

**Isolation** is a third axis on `[Reducer]`, alongside `Site` and `Policy`. It says how a body is
isolated from other transactions on the same engine — not what triggers it (that is `ReducerKind`) and not
where it runs (that is `ReducerSite`).

- **`Isolation.Serialized`** — the default. The write lock covers the whole body. One global lock around the
  whole transaction *is* serializable, and calling it so is more honest than calling it "normal".
- **`Isolation.Snapshot`** — the body runs outside the lock against a read view pinned at one LSN; only the
  commit serializes. A **snapshot reducer** is one declared this way.

**"Snapshot" means two unrelated things in this codebase, and log lines must never say it unqualified.**

| | What it is |
| --- | --- |
| **Durability snapshot** | A full write-out of hot-store state so the log can be truncated — `SnapshotFile`, `TakeSnapshot()`, `Snapshots:IntervalTransactions`, `1502 SnapshotWritten`. |
| **Snapshot isolation** | The transaction isolation level above. Nothing is written out; a read view is pinned. |

The collision was accepted deliberately rather than by oversight: *snapshot isolation* is the correct
database term, and a reader who knows it knows immediately what was bought and what was given up. The
runner-up, `Reads = Reads.Advisory`, collided with nothing but stated a claim rather than a mechanism. The
cost of the choice is this glossary entry and the discipline of qualifying the word.

### Subscription vs. ad-hoc SQL

- A **subscription** is a standing query that streams deltas as things change. Single-table, no joins, no
  aggregates.
- **Ad-hoc SQL** is one-shot, supports aggregates and joins, and does not stream. For tooling.

## Terms deliberately retired

Recorded so they don't creep back.

| Term | Status |
| --- | --- |
| **Module** | SpacetimeDB's deployable unit. **MelangeDB has none** — your host app *is* the module, so the word has no referent and using it implies a boundary that doesn't exist. |
| **Region** | Superseded by **shard**. "Region" implied spatial partitioning was the only model; it is one strategy among several. |
| **Master / daughter node** | The original framing for what are now **hub** and **shard node**. Kept here only as a synonym, since it's a useful mental image. |
| **Cache** | Residency is **not** caching. A cache is best-effort and unbounded in effect; a `Resident` table is a declared, bounded commitment. Calling it a cache invites the RAM ceiling back. |
| **Replica** | Ambiguous between `Replicated` placement and future Raft replication. Say which. |
| **FASTER store** (`FasterHotStore`, `MelangeDB.Storage.Faster`, `HotStore:Engine = Faster`) | Superseded by **paged store** in 0.6, when the FASTER engine was removed and the store kept only the engine it was not named after. `UseFasterHotStore()` and `HotStore:Engine = Faster` are accepted, with a warning, until 0.7, and the old package id is a one-release forwarder (below). "FASTER" now means only the removed engine, as in the bake-off's measurements. |

## Definitions

**Ad-hoc SQL** — A one-shot query, supporting aggregates, run over a tier for tooling purposes. Has two modes:
policy-enforced and owner. Not a subscription.

**Applier** — A component consuming the commit log to advance one projection, holding its own LSN checkpoint so
it may lag independently and resume where it stopped.

**Attachment** — A client's live connection to one commit log. Single-node deployments have exactly one per
connection; a clustered client (phase 09) holds several — hub plus shard. The resume cursor (log epoch + acked
LSN) is per attachment, never per subscription and never global.

**Approach** — The boundary monitor's early signal: an anchored entity entered the border band toward a
neighbouring shard. The gateway pre-opens a session to the (possibly just-created) destination on it, so the
eventual swap is instant. Not a commitment — most approaches never become crossings.

**Aspire integration** (`MelangeDB.Aspire.Hosting`) — The package an Aspire AppHost uses to run a cluster:
`AddMelangeCluster` adds a **cluster resource** (the generated secret parameter and the data directory; it runs
nothing), and `AddHub` and `AddShardNodes` add the nodes as ordinary project resources, setting the
`MelangeDb:Cluster:*` keys each needs as environment variables. Run mode (local development) only: publishing
with shard nodes refuses. `WithAzureBlobShardStorage` and `WithAzureFilesShardStorage` put the shards in
Azure storage instead of a shared directory. See [ASPIRE.md](ASPIRE.md).

**AutoInc** — A column whose value is assigned from a durable per-table sequence, allocated into the write set
*before* the log append so replay never reassigns different ids. The contract is **unique, not dense** — gaps
are normal, which is what lets each shard allocate from an originator-prefixed range with no coordination.
Ids are 64-bit but allocated within 63 (sign bit clear: 16-bit originator, 47-bit sequence), so a value
round-trips through Postgres `bigint` and signed-only client languages unchanged.

**Block** — Under the spatial strategy, the rectangular group of chunks that is one shard: the shard key packs
the block's two 32-bit coordinates, so a world can grow in any direction without ever migrating key encodings.
Block dimensions are the developer's geometry (`SpatialGeometry`), not MelangeDB's.

**Border band** — In the spatial strategy, the ring of chunks (depth `Cluster:BorderBandChunks`) a shard node
holds read-only copies of so it can serve entities just beyond its own boundary. Derived from `InterestOf`,
narrowed per row by `InterestedInRow`. The band is also the ownership *seam*: an entity its origin still owns
may stand up to the band's depth inside a neighbouring block while its handoff is pending — beyond it, writes
fail loudly, because that means handoffs are not keeping up. The seam licence is about **ownership**, not
geometry: it says a shard *may write* such a row, never that the row *belongs* there. See
[CLUSTERING.md](CLUSTERING.md#the-seam-what-a-transaction-may-write-across-a-block-boundary).

**Border stream** — The at-least-once replication of one owner shard's border slice to one observer shard:
owner node → hub → observer node, log-driven on the owner with the observer's durable cursor as the truth.
Nothing pins the owner's log for it — a cursor the log can no longer serve is answered by a full band reset
(EventId 1715), never silently resumed past. An update that moves a row out of the observer's scope ships as
a retraction, so the observer stops seeing what walked away.

**Borrowed row** — A border-band copy: a row present in a shard engine's store that a *neighbouring* shard
owns. Visible to reads and subscriptions, refused at every commit (`BorderReadOnlyException`) — always
enforced, never debug-only, because a copy silently diverging from its owner is the failure no test surfaces.
The registry of borrowed rows persists as a sidecar beside the shard's log (snapshot-plus-tail, like the
engine's own recovery), since border records below a truncation base are gone while their rows survive in the
snapshot.

**Chunk** — The developer's unit of world space (the reference workload: 64 m squares). MelangeDB never interprets chunk
ids; the spatial strategy is handed a decoder (`SpatialGeometry.DecodeChunk`) and requires the chunk-id column
to be at least 32 bits wide, because a `ushort` encoding (`cx * 157 + cy`) tops out at 65,535 and overflows
when the world grows — a migration trap closed at registration, not discovered in production.

**Boundary monitor** — The origin-decides half of seamless handoff: a commit observer per owned shard that
assesses every committed Partitioned write of an anchored entity against the shard's boundary, notifies the
hub of approaches (the gateway pre-opens on them) and requests a transfer once the entity crosses past the
hysteresis margin. The origin decides because its committed rows are the only trusted position — the client's
claimed position never is. On shard open it re-assesses existing rows once, so an entity that crossed in the
instant before a crash still migrates.

**Buffer pool** — The capped in-memory portion of the paged store's logs, bounded by
`HotStore:MemoryBudgetBytes`. **Excludes** resident tables, which are pinned and accounted separately — the
store's total declared footprint is the pool cap plus the residency report. Split between main records and
out-of-line blobs, so blob churn cannot evict hot main records.

**Bulk ingestion** — A path appending one large write set instead of one transaction per row, for world
generation and similar mass loads. The one write path where the reducer is not the authorization boundary —
no reducer policy, argument validation, or reducer-body invariant runs — so on the wire it is off by default
(`Bulk:Enabled`) and requires the bulk owner role when on (issue #31); `MelangeEngine.BulkInsert` itself
stays ungated because direct engine callers are the host's own code.

**Bulk owner role** — The role claim (`Bulk:OwnerRole`, default `melange-bulk-owner`) that authorizes a
caller on `/melange/bulk`. The IdP is the gate: bulk-write capability is a claim it issues, refused outright
when absent, never silently downgraded. Deliberately distinct from `Sql:OwnerRole` — read-everything and
write-anything are different capabilities; set both keys to the same value for one god-role.

**Call-to-delta latency** — The load-testing tool's headline number: the time from issuing a reducer call to
the matching row change arriving back on the *caller's own subscription*. Measures the full path — gateway
routing, the shard's serialized commit, and subscription fan-out — where call-to-ack would stop at the
commit. See [LOAD-TESTING.md](LOAD-TESTING.md).

**Cold world** — The overwhelming majority of a world's data that no player is near, whose size grows with area
(the N² term). Addressed by paging, not sharding.

**Dead letter** — The durable record of a poisoned event delivery: which subscriber gave up on which event,
after how many attempts, and why — one JSON line under `Events:DeadLetterPath`, payload included. Written when
retries exhaust; delivery then advances past the event, so a poison message can never wedge a subscriber's
checkpoint.

**Column mask** — The set of columns visible to a particular caller for a particular row. On the wire it is a
bitset over the subscription's [wire descriptor](#definitions), empty when every descriptor column is present —
which is every row on a table without column policies. A mask is per *row*, not per subscription: a
[column policy](#three-kinds-of-policy) can narrow one row and not the next.

**Commit log** — The ordered, append-only, LSN-addressed record of committed transactions. **The system of
record.** Every store is a projection of it. One log per shard.

**Channel** — A logical stream within a connection. Frames carry a channel tag and ordering is guaranteed only
*within* a channel, so bulk transfer can't head-of-line block interactive traffic. Deliberately independent of how
channels are carried — interleaved on one socket, several sockets over HTTP/2, or QUIC streams later.

**Connect ticket** — A single-use, short-lived credential exchanged for a JWT over HTTP and presented when
opening a socket. Exists because the browser WebSocket API cannot set headers, so header-based auth would lock
out web clients entirely.

**Conformance corpus** — `conformance/corpus.json`: frames a live server sent, byte for byte, each beside its
exact expected decode, plus key, column, and argument encoding vectors. What a client in another language is
held to; a test fails the build when it drifts from the server. See [CLIENT-CONFORMANCE.md](CLIENT-CONFORMANCE.md).

**Compatibility suite** — `tools/MelangeDB.Compat` (road-to-0.6 phase 35): a hub and two shard nodes as
separate processes, built from the previous release's published packages and from the current source, upgraded
one process at a time in both orders, with clients of older releases connected throughout. What proves the
upgrade window; it runs nightly and before a release publishes, not per PR. See
[RELEASING.md](RELEASING.md#the-upgrade-window).

**Upgrade window** — Which versions may run together: two adjacent minor versions in one cluster, in either
order, and clients up to two minors behind the server. Written down in
[RELEASING.md](RELEASING.md#the-upgrade-window), proven by the compatibility suite, and narrowed only by a
release's own Upgrading notes.

**Commit point** — The single atomic log append. Before it nothing happened; after it the transaction is
durable. This is what buys atomicity across heterogeneous stores with no 2PC.

**ConnectionId** — Identifies one client socket. Distinct from Identity.

**Conflation** — For a table declared `[Table(Conflate = true)]` (road-to-0.6 phase 37), merging a
subscriber's pending updates to one row into one before they are sent: while a connection's newest
frame waits in its **send window**, later commits to the table compose into it the way a client cache
composes ops, and the frame's LSN becomes the last of them. Every row in a conflated frame shows its
state as of that LSN. A client's own commits are never merged, and other tables keep one frame per
commit. No frame type and no protocol change: a conflated frame is an ordinary `TransactionUpdate`
with fewer ops. Merging happens on the node serving the subscription, never at the gateway. C7.4 in
CLIENT-CONFORMANCE.md.

**Delta** — A row insert, update, or delete sent to a subscribed client. May carry a partial row when the
subscription projects columns or a policy masks them.

**Dispatcher** — The component that runs one reducer invocation as one transaction: build the write set
through the overlay, append at the commit point, notify the appliers. In phase 01 it is a method on the
engine; phase 02 hides it behind host integration.

**Dispatch mode (`Immediate` / `Manual`)** — How a `MelangeClient` runs its data frames and connection
events. `Immediate` (the default) applies frames and fires events on the receive loop as they arrive.
`Manual` queues whole frames in arrival order and the frame-tick pump applies them on the host's own
thread — cache mutation and events together, deliberately, so a handler's world always matches its event.
Configured by `MelangeClientOptions.Dispatch`; see [CONFIGURATION.md](CONFIGURATION.md) and the threading
section of [CLIENT-BINDINGS.md](CLIENT-BINDINGS.md).

**Domain event** — An application-level fact published from a reducer via `ctx.Publish`, delivered to
DI-resolved handlers *after* the commit point.

**Load view** — The hub's per-shard load aggregation (`MelangeClusterCoordinator.LoadView()`), fed
by every node's heartbeats: each owned shard's write-lock busy fraction over the last beat, log
head, resident footprint, and borrowed-row count, exported as the `melange.cluster.shard.*`
gauges. The feed the rebalance loop decides from, and the operator's "which island is busy"
answer. Sustained-window questions are answered only once the history covers the whole window —
a spike is never mistaken for sustained.

**Rebalance loop** — The hub's automatic consumer of the load view (`Cluster:RebalanceEnabled`,
off by default): a sustained-hot node sheds its largest-load shard to the least-loaded live node
via a drain, but only when the pair's maximum utilization strictly improves — relocating a whole
hotspot is refused (EventIds 1732/1733), not churned. Hysteresis at every layer: the sustained
window, the per-shard move floor (`Cluster:ShardMoveMinIntervalMs`), one automatic move in flight
at a time.

**Capacity seam (`INodeProvisioner`)** — The DI-registered interface (road-to-0.2 phase 14)
through which the hub obtains one more shard node when every node is sustained-hot and gives the
emptiest back when the fleet is cold. Fire-and-track: a ticket names the node that will join, and
the provisioned node announces itself through ordinary membership registration — there is no
special path. No registration means the fleet is fixed; a registered provisioner requires
`Cluster:MaxNodes` set explicitly, or the hub refuses to start.

**Provision ticket** — The provisioner's promise that a node is on its way (`ProvisionTicket`):
the ticket names the node the new instance will join membership under, and that name is the entire
correlation mechanism — the hub watches membership for it and never talks to the instance any
other way. One outstanding at a time; expiry (`Cluster:ProvisionTicketTimeoutMs`) triggers exactly
one re-request, a second expiry latches the operator alert (EventId 1738), and a node arriving
after its ticket expired is surplus — decommissioned unless shards were genuinely waiting for it.

**Scale-in** — The fleet's reverse move (`Cluster:ScaleInEnabled`, off by default): when aggregate
sustained load fits under `Cluster:RebalanceColdUtilization` on one node fewer, the emptiest live
node's shards drain onto the rest — phase 13 drains, one at a time, re-checking the cold condition
before each and once more at the last moment — and only a node membership confirms owns nothing is
handed to `DecommissionAsync`. Floored by `Cluster:MinNodes`, paced by `Cluster:ScaleInCooldownMs`
(which also exempts freshly provisioned nodes), and free to abort at every step: a partially
drained node is just an emptier node.

**Standby** — A pre-warmed shard node: started ahead of time, registered in membership, owning
zero shards. Costs no machinery — the rebalance loop prefers assigning to an empty node over
provisioning by construction, so a standby turns "provision, then reassign" into just "reassign".
The recommended shape for games that cannot afford minutes of provision latency mid-surge.

**Decommission** — Handing a node's instance back through the capacity seam
(`INodeProvisioner.DecommissionAsync`). Called only for a node membership confirms owns no shards:
the emptiest node after scale-in drained it, or a late arrival whose provision ticket already
expired. Idempotent by expectation — decommissioning an instance that is already gone succeeds
quietly.

**Drain** — The planned move of one shard to another live node while both are up
(`MelangeClusterCoordinator.DrainShardAsync`, road-to-0.2 phase 13): the origin takes a fresh
snapshot and closes the shard's engine, membership moves the shard under a bumped fencing token,
the destination recovers it from the shard's own log on shared storage, and the gateways swap
attached clients — calls queue (bounded by `Cluster:DrainQueueTimeoutMs`) and flush in order,
subscriptions re-scope. An ownership transfer, not a data copy; the node-death reassignment path
made polite. Distinct from a *handoff*, which moves one entity's rows between shards — a drain
moves a whole shard between nodes and no row changes shard.

**Backup archive (`.mbak`)** — One versioned, CRC-framed file holding a deployment's committed
history (road-to-0.2 phase 15): per engine, its identity, its snapshot rows, its log tail above
the snapshot LSN, and its sidecars. The truth, not the projections — no store files, no Postgres
dump — which is why an archive is store-engine agnostic and small in proportion to state, not to
deployment. A cluster archive is the hub engine plus every shard engine under one manifest,
**per-shard consistent, not globally consistent** — there is no global total order to capture.
See [BACKUP.md](BACKUP.md).

**Backup** — The verbs over the archive: `melange backup <data-dir>` (offline, refuses a live
directory), `melange backup <url>` (online: `/melange/backup` streams at a fenced LSN under a
bounded truncation pin — `Backup:Enabled`, `Backup:OwnerRole`), and `melange backup verify`,
which CRC-walks every frame and dry-replays the archive into an in-memory projection. An
unverified backup is a hope, not a backup.

**Restore** — `melange restore <archive> -o <dir>`: materializes data directories ordinary
recovery boots. A rewind, for replacement, not cloning: a fresh epoch is minted always (stale
resume cursors full-resync instead of resuming into history that no longer happened), the target
must be empty, and any failure removes everything written. The Postgres projection is not in the
archive and is refused loudly (EventIds 1605/1608) rather than silently overwritten.

**Point-in-time restore** — `melange restore <archive> -o <dir> --at-lsn <n>` (road-to-0.2 phase
19): a restore whose tail is cut at LSN `n` — the moment just before the mistake. The archive
carries the tail record by record, so the verb collects rather than invents. Bounded by the
archive's own snapshot floor below (that state exists only as a snapshot; an earlier archive in
the series holds the earlier moment) and its captured head above, and refused on cluster archives,
whose engines were captured at different fences. The rewind is total: AutoInc ids allocated above
the cut are free again, because boot re-observes only the records the cut kept, and the fresh
epoch is what forces every consumer outside the world to rebuild rather than carry a stale
reference across the boundary.

**Clone** — `melange clone <archive> -o <dir>` (road-to-0.2 phase 19): materializes an explicitly
*different* world from a production archive — staging seeded from production. Restore's semantics
plus two deltas: subscriber checkpoints are **dropped, not clamped** (a clone has no subscribers,
and inherited delivery state would skip events this world never emitted), and a **provenance**
sidecar records what it is a clone of. A separate verb, not a restore flag, because the semantics
differ in kind. Originators are untouched — they exist so allocators that might meet never
collide, and two worlds that never meet collide nowhere. What the archive cannot carry is the
operator's: its own Postgres schema, data directory, and fleet.

**Clone provenance (`melange.provenance.json`)** — The sidecar a clone leaves beside its log:
source epoch, captured head LSN, archive file name, capture and clone timestamps, and the clone's
own fresh epoch. Directory-local, deliberately not in archives — a backup captures a world, and a
restore of a clone's archive is a rewind of the clone. Read back at every boot and announced
(EventId 1804), so "which world is this, and how stale?" is answered by the server's own log.

**Restore check** — The boot-proof, in two rungs (road-to-0.2 phase 19), each stating what it
proves and what it does not. `melange restore … --check` runs the real recovery machinery — the
`FileCommitLog` constructor, the snapshot under the restored epoch, every sidecar parsed — against
a scratch copy, so a checked restore is byte-identical to an unchecked one. `IHost.CheckRestore`
adds the schema-dependent half: the ordinary engine constructor with the application's registry,
the shape guard, the projection rebuild, and per-table row counts. Verify proves the archive; only
a boot proves the world.

**Shape (`melange.shape`)** — The persisted meaning of a table's row bytes: its key column and
its ordered (name, kind) column list. Row format v1 is positional, so the bytes alone cannot say
what they mean; the shape sidecar beside the log says it — as a *history*, each entry fenced by
the LSN it governs from, because log records outlive deployments. The booting engine compares
the newest entry against the code's schema: identical is the fast path, additive is a migration
boot, destructive refuses (`SchemaShapeException`). Each table's entry also records its **tier**,
which the bytes do not depend on but where the rows live does, so a tier change is detected at boot
like any other. See [MIGRATION.md](MIGRATION.md).

**Migration boot** — A boot whose schema differs additively from the directory's shape: recovery
re-encodes every old-shape row to the new shape *by column name*, an empty marker record opens
the new shape's reign in the log's own timeline, and an immediate snapshot seals the rebuild so
the cost is paid once (EventId 1006). Additive means every persisted column survives with its
name and kind and the key stays put; anything else — removed column or table, changed kind,
moved key, and therefore also a rename — refuses at boot with every reason named.

**Engine (`MelangeEngine`)** — The phase-01 composition root: opens the commit log, rebuilds projections and
AutoInc sequences from it, and dispatches reducers. Phase 02's `AddMelangeDb` wraps it; application code
stops meeting it directly at that point.

**Test world (`MelangeWorld`)** — `MelangeDB.Testing`'s real engine over a throwaway directory, on a
manual clock (road-to-0.4, phase 22): the game's tables and reducers, called through the production
dispatch path, with every commit captured. Not a mock; see [TESTING.md](TESTING.md).

**Manual clock (`ManualClock`)** — The test kit's `TimeProvider`. Time moves only when a test advances
it, and every timer that comes due fires synchronously on the advancing thread, earliest first,
before the advance returns: the guarantee scheduled-reducer tests rest on. `Jump` moves time without
firing anything, as a stalled process would.

**Event bus** — The delivery mechanism for domain events, implemented as a transactional outbox over the commit
log. A projection, not a second source of truth.

**Event handler** — A DI-resolved class implementing `IEventHandler<TEvent>`, invoked outside the emitting
transaction, after the commit point. Delivery is at-least-once, so handlers must be idempotent. Each handler
*type* is one logical subscriber with its own subscriber checkpoint.

**Event transport (`IEventTransport`)** — The seam between the commit point and event delivery: in-process by
default, distributed in a cluster (phase 09's `ClusterEventTransport`, where shard-published events forward
to the hub from each shard's log with an acked cursor and are handled there). Handler code never sees it,
which is what lets the transport change underneath unchanged handlers.

**Execution site** — Which node runs a reducer in a cluster: `Hub` when the body provably touches only
`Global` and `Replicated` tables, else `Shard` — resolved at compile time into the reducer descriptor, or
declared with `[Reducer(Site = ...)]` when the analysis cannot see through the body. What the gateway routes
calls by. Ignored on a single node.

**Fencing token** — The monotonically increasing number the membership store mints per shard ownership term,
bumped on every reassignment: a message carrying an older token is from a previous owner and is rejected at
every saga step. Paired with lease-based self-fencing, it is what ensures a node wrongly suspected of being
dead cannot keep writing rows it no longer owns. Tokens persist in the membership store, so a restarted hub
can never re-mint an old one. A store that has forgotten them anyway (an in-memory store, or one restored
from an older backup) is corrected by the shard's owner: its log refuses the lower token, the node reports
the log's term on its next heartbeat, and the hub raises the token past it
([#314](https://github.com/tyler-loy/MelangeDB/issues/314)).

**First-chunk rule** — The one exception to delta-outranks-bulk in the sender's lane priority: the first
chunk of a not-yet-started initial set precedes any committed delta on the wire. Until that chunk is out, a
client whose subscription was re-issued by a gateway swap is still live on the previous attachment's anchor —
an anchor counting against another log — and a delta overtaking the chunk would be judged against it and
silently dropped. The first chunk is what flips the client to buffering; behind it, every delta replays
against the anchor the set names. Closes the phase 10 cross-log soft spot server-side; the epoch-qualified
anchor remains the deferred protocol-level hardening.

**Frame** — One protocol message on the wire: one MessagePack-encoded unit carrying its type, its channel tag,
and its fields. Ordering is guaranteed only within a frame's channel. Rows inside a frame are *not* MessagePack
values: since protocol v2 they are the schema-ordered v1 row bytes the store holds, described by a
[wire descriptor](#definitions).

**Frame-tick pump** — The Manual dispatch mode's drain: `MelangeClient.FrameTick(maxFrames)` applies queued
whole frames — one `TransactionUpdate` frame is one whole commit, so a budgeted tick never observes half a
transaction — and fires queued lifecycle events, on the calling thread, returning how many were applied.
Single-consumer by contract; calling it under Immediate dispatch throws. What lets a Godot client mutate the
scene tree from typed handlers with no `CallDeferred` anywhere (issue #26). Backpressure is a bounded queue
(`DispatchQueueLimit`) that fails the connection loudly on overflow rather than dropping deltas or blocking
the receive loop.

**Gateway** — The one endpoint clients connect to in a cluster. It terminates the client socket on the hub,
validates the IdP token once, and holds the client's dual attachment — a permanent hub session and a moving
shard session, both authenticated with internal identity assertions — routing reducer calls by execution site
and subscriptions by table placement, forwarding node frames to the client verbatim. The client sees one
endpoint, one protocol, and never learns the topology.

**Generated model** — The per-assembly registration the source generator emits: every `[Table]` schema with
its row codec attached, and every `[Reducer]` descriptor. `AddTablesFrom`/`AddReducersFrom` discover it
through an assembly attribute, which is why a new table or reducer needs no manual registration anywhere.

**Global** — Placement: the table lives on the hub only. In practice the relational backplane.

**Guest identity** — An ordinary identity whose token the IdP issued with a guest role claim. MelangeDB mints
nothing — **the IdP is the gate** for guests as for everyone — so "converting" a guest is IdP-side account
linking rather than anything MelangeDB does. Preserve the issuer and subject and the `Identity` never changes.

**Handoff** — Transferring a player's ownership from one shard node to another. Explicit and discrete under
instancing; continuous and implicit under spatial partitioning. The one unavoidable distributed transaction,
run as a saga — freeze on origin, import on destination, confirm, release on origin — with each half appended
as a marker to its own commit log before it is acknowledged, so a crash at any step recovers to exactly one
owner. Between freeze and release the player is writable nowhere — including when an import's fate is
unknowable (a timed-out request), which deliberately leaves the player frozen rather than risk two owners.
Live markers pin log truncation until their saga resolves, and each node's periodic reconciler resolves
stranded halves idempotently; see docs/CLUSTERING.md.

**Handoff set (`IHandoffSet`)** — The developer-supplied selector naming which rows follow a player between
shards — the "player-owned tables share the player's shard key" convention made concrete, on the same
mechanism-versus-meaning line as the shard strategy itself.

**Hot store / hot tier** — The in-process log-structured store holding world state. "Hot" describes *access
pattern*, not volatility: it is durable, and it is not a cache.

**Hub** — The node holding `Global` and `Replicated` tables, identity, the relational backplane, and shard
assignment. Every client holds a permanent hub attachment. Originally "master node."

**Identity** — The stable identifier for who is acting: a hash of a token's **issuer and subject**. Issuer
included so subjects from two token sources can never collide into one identity.

**Interpolation buffer** — `InterpolationBuffer` in both clients (road-to-0.6 phase 37): a delay
line over a row's states, each recorded with its arrival time, that answers with the two states
around render time (now minus a fixed delay), or the two newest past a gap. It does not interpolate:
the curve, the gap policy, and the snap threshold are the caller's, which keeps it genre-neutral. The
client half of smooth motion without UDP; conflation is the server half.

**Initial set** — The rows a subscription matches at registration, computed consistent at one anchor LSN and
streamed as chunks on the subscription's own bulk channel. The delta stream carries only LSNs above the
anchor, which is what makes the boundary gap-free and duplicate-free.

**Inspector (`melange inspect`, `InspectSource`)** — The read-only reader of a world's history (road-to-0.3
phase 21): a data directory or one engine of a `.mbak`, read as a record of who called which reducer when, what
it wrote, and the world as of a commit. It decodes rows from the shape history and arguments from their own
tags, with no application assemblies; never writes; takes no lock, so it reads a live engine's directory; and
reads past every policy, which makes file access its authorization model. Its view is of the moment it opened,
and it reports what moved since. Its **floor** is the LSN at or below which a source holds no record (the
truncation base, or an archive's snapshot LSN). Its `at` view is an in-memory projection, built forward from the
snapshot or from empty, because the log holds no before-images. See [INSPECT.md](INSPECT.md).

**Instance** — Under the instancing strategy, a shard identified by an explicit id column. Instances are
causally disjoint — no interest overlap between them.

**Internal identity assertion** — The HMAC-signed token (cluster secret) the hub mints saying "this
connection acts as identity X": the gateway validated the client's IdP token once, and shard nodes trust the
assertion instead of re-validating JWTs — which also covers identities no external issuer can vouch for. The
trust boundary it draws is stated in docs/THREAT-MODEL.md. Never accepted from clients.

**Interest** — The set of foreign shards a node holds read-only slices of, returned by `InterestOf`.

**Local** — Placement: the table lives on one node and never leaves it. Caches, scratch state, telemetry.

**MelangeLog** — MelangeDB's own append-only log, the paged store's engine: in-place updates while a record
is in memory, blind appends otherwise, a background flusher, reads of flushed records through memory-mapped
segments (`main.mlog.N`, `blob.mlog.N`), and compaction while running. The default from 0.5.0 and the only
paged engine from 0.6. Not the commit log, which is the source of truth; MelangeLog holds a projection of it.

**Key directory** — Per paged table, the pinned managed map from primary key to that row's bookkeeping: which
blob columns are out of line, and the row's encoded index values. It is why `Count`/`Any` are O(1), why a key
walk faults nothing, and why index maintenance never reads an old row back from disk. Store-owned, like the
indexes beside it.

**Init reducer** — `ReducerKind.Init`: a reducer fired once on an engine whose log has no head — a database
(or a shard) that has never committed anything — before its scheduler starts. The seam an application seeds
from, and the only way a lazily-created shard gets the timer rows its `Local` scheduled tables need, since
nothing outside that shard's engine can reach into it. Its `ReducerSite` picks the engine like any other
reducer's: shard-executed ones fire per shard as each opens, hub-executed ones on the hub, both on the single
engine of a deployment that is not clustered. Each fire is its own transaction; a thrower is logged, not
rethrown, and leaves earlier seeds committed. Not client-callable.

**Lifecycle reducer** — A reducer fired on a session transition: `ReducerKind.ClientConnected` on a
completed websocket handshake, `ReducerKind.ClientDisconnected` on graceful close or heartbeat-detected
drop, paired one-to-one per connection. Each fire is its own transaction. Not client-callable, and never
fired by HTTP one-shots, ad-hoc SQL, or ticket minting — a session, not a query.

**Lease** — A shard node's rolling permission to keep writing its shards, renewed by every successful hub
heartbeat and expiring after `Cluster:FailureTimeoutMs` of silence — the same clock on which the hub suspects
the node dead. An expired lease means **self-fencing**: the node's shard engines refuse writes
(`ShardFencedException`) until it re-registers and holds a current fencing token.

**LSN** — Log sequence number. Monotonic within a shard's log. There is **no** cluster-wide ordering.

**`melange` CLI** — The MelangeDB command-line tool (`src/MelangeDB.Cli`, package `MelangeDB.Cli`, installed
with `dotnet tool install`). `melange` is the umbrella command; its one subcommand today is `schema`, which
writes a module's schema manifest to `melange-schema.json` from a built module DLL or from a running dev
server's schema endpoint — the feed-consumer form of the export workflow in
[CLIENT-BINDINGS.md](CLIENT-BINDINGS.md). The name is deliberately the umbrella so future verbs (schema
diff, storage inspection, cluster ops) arrive as subcommands, not as a breaking tool rename.

**Migration anchor (`IMigrationAnchors`)** — The application's declaration of which rows anchor automatic
migration: a player's position row (with hysteresis — pacing on the line must not thrash) or a creature
(immediate — its AI only ticks it on the shard its position resolves to, so a margin would leave it standing
unticked at the boundary). Companion rows follow their anchor via the `IHandoffSet`; terrain anchors nothing
and never migrates.

**Membership store (`IMembershipStore`)** — The cluster's ownership registry: which nodes exist, which node
owns each shard under which fencing token, and each shard's originator id. Owned and written exclusively by
the hub; shard nodes learn assignments over their node links, never by reading the store. Postgres-backed in
production (the hub already has Postgres — the settled alternative to introducing Raft). Otherwise, by default,
a file beside the hub's commit log (`FileMembershipStore`, `melange.membership.json`), so a hub restarted on
its kept data remembers every term and originator it minted. In-memory for tests.

**Node link** — The one mutually authenticated TCP connection between a shard node and the hub: registration
and heartbeats, replication of `Replicated` write sets, event forwarding, and handoff saga steps. Both ends
prove possession of the cluster secret over exchanged nonces at connect. Cluster-internal traffic only — the
client plane is websockets through the gateway. Frames are length-prefixed JSON envelopes; row data (border
batches, replica batches, handoff rows, event payloads, bulk rows) rides after the JSON in a binary
attachment. Only the authentication exchange travels as plain JSON, so a peer of any version can read it,
and a node or hub that does not offer binary frames (one from before 0.5.0) is refused there. Until 0.6 such
a peer kept a JSON link, with row data as base64 inside the JSON.

**Node-local engine** — The ordinary DI-registered engine on a shard node, which owns no shard and therefore
holds only `Local` tables. Shard state lives in the per-shard engines the node opens and closes as
assignments change.

**Originator** — The 16-bit prefix of every AutoInc id, naming which allocator minted it: 0 is the hub, and
the membership store assigns each shard a distinct originator for life — so two shards can never mint the
same value with no coordination on the hot path, and the sequence continues from the shard's own log when
ownership moves. Allocation is a **high-water mark and never a reuse**: ids minted under an originator
outlive their shard, since an entity that crosses a border carries its id into the neighbour, so a shard's
prefix is retired with it rather than handed on. That bounds a cluster to 65,535 shards ever created, not
65,535 at once. Each shard's directory records its originator (`melange.originator`) the first time it opens,
and the shard opens only under that one, so a hub that lost its membership (a restore, an in-memory store)
learns the originators back from the shards rather than minting them again.

**Reap** — Removing a shard that holds nothing of its own: the owner verifies and deletes, then the hub
forgets the assignment. The counterpart `EnsureShard` never had. Refused while the shard owns rows, while
any truncation floor beyond the routine ones is present, while its events are unshipped, or mid-drain — and
the key is not reserved afterwards, so visiting it again creates a new shard with a new
[[Originator]]. See [CLUSTERING.md](CLUSTERING.md#reaping-a-shard-that-holds-nothing).

**Out of line** — Where a large `byte[]` payload (256 bytes and up) lives in the paging store: a separate blob
log, keyed by row and column, while the main record keeps only the column's framing. Scanning a blob table by
key therefore faults no blobs; a blob pages in exactly when its row is materialized. The split and the splice
are byte-exact, because serialized bytes are a row's identity.

**Overlay** — The read path inside a transaction: the uncommitted write set layered over the store, which is
what makes read-your-writes work with no I/O in a reducer body.

**Paged** — Residency: the table may spill to disk, so memory is bounded by working set. The default.

**Paged store (`PagedHotStore`)** — The `IHotStore` that pages: MelangeLog under a key directory and
secondary indexes, spilling to disk past `HotStore:MemoryBudgetBytes`. In the `MelangeDB.Storage.Paged`
package, registered with `UsePagedHotStore()` and selected with `HotStore:Engine = Paged` (or `Auto` when
registered). Called the FASTER store before 0.6. Like every hot store it is a projection: its files are
rebuilt from the commit log on every start.

**Paged engine** — What holds a paged store's row bytes: one implementation of the internal `IPagedKv` seam.
MelangeLog is the only shipped engine since 0.6 (FASTER was the other before that, chosen with the removed
`HotStore:PagedEngine`); the bake-off's LMDB, RocksDB and ZoneTree adapters are the others the seam has held.

**Forwarder package** — `MelangeDB.Storage.Faster` at 0.6: the paged store's old package id, published once
more with no assembly and one dependency, on `MelangeDB.Storage.Paged` at the same version, so a restore that
only bumped the version keeps working. Deprecated on nuget.org after 0.6.0; there is no later version.

**Partitioned** — Placement: rows are split across shard nodes by shard key. **One writer per shard, many
readers** — other nodes may hold read-only slices.

**Placement** — Which node in a cluster holds a table. Ignored entirely by single-node deployments.

**Policy** — A DI-resolved object deciding an access question. See the three kinds above. Because policies run
in-process they may read private tables — the advantage over SQL-string filters.

**Predicate, not-default** — The `col <> <default>` subscription shape (`<> 0` on an unsigned integer column,
`<> false` on a `bool`): the rows where an indexed column has been set at all. The operand must be the column's *own* default, which is what keeps it an index walk that steps over
one value rather than an arbitrary inequality with no index affinity. Supported on `bool` and unsigned integer
columns, whose default is also their minimum; a signed column would need two ranges and says so. Exempt from
`MaxRangeSpan` by construction — a counter has no span, and inventing one to satisfy the parser is what this
shape exists to make unnecessary.

**Projection** — A derived copy of state, rebuilt by replaying the log. The hot store, the Postgres tier, and a
client's row cache are all projections.

**Reducer** — A method invoked as a single transaction against the database, with dependencies injected from DI.
The term is inherited from SpacetimeDB; **it has nothing to do with a fold or `Array.reduce`.** Reducers are
synchronous and perform no I/O.

**ReducerContext (`ctx`)** — The ambient state a reducer is given so it can stay deterministic and replayable:
`Caller`, `ConnectionId`, `Timestamp`, `Random`, `Db`, and `Publish`. Reaching for `DateTime.Now` or
`new Random()` instead is a bug the analyzer reports.

**Reducer random provider (`IReducerRandomProvider`)** — The DI seam that creates `ctx.Random`, once per
transaction attempt, from a `ReducerRandomSeed`: the reducer name, caller, timestamp, and **attempt sequence** —
the engine's count of attempts since it opened, aborted ones included, which is what separates two calls by one
caller in one microsecond. The default, `SeededReducerRandomProvider`, is reproducible across processes and
distinct per attempt, and not cryptographic. Registering another is how a test scripts a roll.

**Reducer descriptor** — One generated reducer registration: the public name the dispatcher keys on, the
DI-resolved class the body lives on, and the generated argument decode/validate delegates. There is no
reflection fallback for reducers.

**Reducer host (`MelangeReducerHost`)** — The dispatch surface phase 02 adds in front of the engine: looks
up the descriptor by name, decodes and validates arguments *before* any transaction opens, creates one DI
scope per call, and invokes the body as one transaction. The transport phases call it; so do tests.

**Owner role** — The `Sql:OwnerRole` claim (default `melange-owner`) that authorizes a caller when ad-hoc SQL
runs in owner mode. The per-caller half of the two-mode contract, per the guest-role precedent: the IdP is the
gate, owner capability is a claim it issues, and a caller without it is refused — never silently downgraded to
policy-enforced.

**Archive tier** — `Tier = Archive`: a table that lives only in Postgres, for unbounded history such as a
wallet ledger whose recent rows stay in a hot table. Writes ride the commit log and the Postgres applier
projects them, but the engine strips them from every record before the hot store sees it, so they are in no
hot store, snapshot, or `.mbak`. Reducers can `Insert` and blind-`Delete` by key, and nothing that reads is
generated. Each row carries the `_melange_lsn` and `_melange_epoch` it was committed at, and an insert whose
key Postgres already holds is dead-lettered into `__melange_archive_dead_letter` rather than overwriting or
stalling (EventId 1612). The one place the log is not the whole truth: once it truncates past an archived row,
Postgres holds the only copy. Requires `AddPostgres(...)`; refused at compile time when Public, `[Unique]`, Scheduled,
Replicated, or declaring a Residency (MELANGE0024–0026). See
[plan-phase-25.md](road-to-0.3/plan-phase-25.md).

**Archive reader (`IArchiveReader`)** — How code outside a reducer reads an archive table: keyset-paginated pages
ordered by primary key, filtered on the key or one indexed column. A page is Postgres at the applier's checkpoint
with the unapplied log tail overlaid, so a just-archived row is never briefly invisible; when that tail is too long
to overlay, the page is Postgres alone and says `Stale`. `AsOfLsn` reads it as of a pinned view's LSN instead of
now, so hot and archive reads answer for one commit. Registered by `AddPostgres`.

**Pinned read view (`PinnedReadView`)** — Committed hot-store state held at one LSN, readable off the write lock,
across awaits and from several threads: `MelangeEngine.OpenReadView()`. What a producer's `ctx.Db` is, and what
policies now read. Holding one keeps superseded row versions alive, so it is held only as long as a call runs.

**Producer** — A `[Producer]` method: a typed, read-only server call a client makes for data,
`T Name(ProducerContext ctx, ...)` or its `Task`/`ValueTask` form. Where a reducer writes and returns nothing, a
producer writes nothing and returns a value, so it may be async and do I/O; it is not in the log and never
replays. `ctx.Db` is the hot store pinned at `ctx.Lsn` for the whole call. Clients reach archive history only
this way. Calls ride protocol version 3 (`CallProducer`/`ProducerResult`) or `POST {path}/producers/{name}`,
are authorized by an `IReducerPolicy`, and are bounded by `Producers:*`. See
[design/producers.md](design/producers.md).

**ProducerContext (`ctx`)** — What a producer is given: `Caller`, `ConnectionId`, `Claims`, `Timestamp`, `Lsn`,
`Db` (the pinned view), and a `CancellationToken` that fires on disconnect or timeout. No `Random` and no
`Publish`: a producer commits nothing.

**Key set (`__keys_<Table>`)** — The key-only hot table behind an archive table declared `KeepKeys = true`: one
key per archived row and no payload, maintained by the engine from the archive's ops, so a reducer can ask
`Contains(key)` — an idempotency check across the hot window — and a duplicate archive insert is refused before
commit rather than dead-lettered after. An ordinary hot table, so snapshots, paging, recovery and backups carry
it. Must be declared when the archive table is created; turning it on later is refused at boot, turning it off
drops a derived set and is not. The prefix is reserved.

**Lineage (`melange.lineage`)** — Which earlier epochs a log descends from, and the LSN it forked from each: a
restore writes its source epoch and restored head, extending the lineage the archive carried. LSNs run on along a
lineage, so an (epoch, LSN) pair is this log's history when the epoch is the current one or an ancestor and the
LSN is at or below its fork point. It is how the Postgres applier tells a projection of this world's past —
reconciled after a restore (EventId 1613), with rewound archive rows moved to `__melange_archive_rewound` — from
one of an unrelated world (refused, 1605).

**Projected-tables registry (`__melange_projected`)** — The Postgres applier's record of which backplane tables
it holds a complete copy of, beside its checkpoint. A declared backplane table missing from it is new to the
projection — its history is behind the checkpoint, skipped while the table was hot — and is copied from the
hot store before the applier resumes (EventId 1609). A table that leaves the backplane leaves the registry,
so declaring it again copies it afresh.

**Postgres applier** — The relational backplane's applier: consumes the commit log on its own dispatch loop, off
the commit path, projecting relational-backplane rows into Postgres in batches whose checkpoint commits *inside*
the same Postgres transaction — which is what makes resume after any failure gap-free and duplicate-free with
no 2PC. Registered as a decoupled applier: tracked for lag and truncation floors, never driven by the commit
path, so Postgres down is not server down.

**Relational backplane** — Opt-in Postgres copy for tables declaring `Tier = HotWithRelationalBackplane`. The
"servicey" half: accounts, registration, statistics. Eventually consistent with the log by design. Settled in
phase 08: a backplane table's rows live in the hot store like any table's — the tier is *additionally
Postgres*, not *instead of the hot store* — so reducer reads, the overlay, uniqueness, and (for public
tables) subscriptions work unchanged, and memory stays bounded by phase 07's paging. Postgres is the extra
projection that serves SQL tooling and aggregates, and can always be rebuilt from the log. Called the
*relational tier*, with the enum value `StorageTier.Relational`, until 0.3 renamed both for what they are
(see [MIGRATION.md](MIGRATION.md#upgrading-to-03-the-relational-backplane-rename)); the old enum name was a
compile error from 0.3 and is gone in 0.6.

**Relational tier** — The 0.2 name for the *relational backplane*, above.

**WaitForApplied** — `PostgresRelationalTier.WaitForAppliedAsync(lsn)`: completes when the tier's checkpoint
reaches the LSN — the narrow primitive for the rare flow that genuinely needs cross-tier read-after-write.
An honest wait: it can take as long as Postgres is down. Most code should not use it; the lag is the design,
and the hot store already serves read-your-writes.

**Re-homing** — What handoff does to a transferred row on the destination: instancing rewrites the explicit
`ShardBy` column (`RowRehoming.RewriteShardBy`); the spatial strategy's rows already carry their location, so
the import leaves the bytes untouched and *asserts* they resolve to the destination
(`RowRehoming.ByContent`) — rewriting a chunk id to a shard key would be silent corruption.

**Replicated** — Placement: a full copy on every node, written only by the hub. Small bounded reference data.

**Resident** — Residency: the table is pinned wholly in memory. Opt-in, because a resident-by-default store
reproduces the RAM ceiling MelangeDB exists to remove.

**Row codec** — A generated per-table serializer implementing the same versioned row format as the
reflection serializer — no reflection, no boxing — carried on the table's schema so the engine and the hot
store dispatch through it. Logs written by either path read through the other.

**RowKey** — The uniform, order-preserving encoded byte form of a primary key (or indexed column value):
big-endian integers with the sign bit flipped when signed, UTF-8 strings, raw `Identity` bytes. Byte-wise
comparison compares values, so the log, the stores, and range indexes share one key shape.

**Log epoch** — The identifier naming one commit log incarnation, carried in `Resume` alongside the LSN so a
cursor can never be applied against the wrong log. A client holds one cursor per attachment; a stale or unknown
epoch is an explicit failure answered with full resync.

**Revocation** — Session-level exclusion of an identity, effective immediately and without restart: live
sessions are terminated, new connections and `Reauthenticate` are refused until reinstated. Held in memory by
`MelangeSessions` on purpose — it answers "the ban must take effect *now*, not when the token expires." The
durable ban belongs at the IdP, which simply stops issuing the subject tokens.

**Resume** — Reconnecting by naming the log epoch and last LSN a client acknowledged, per attachment, and
receiving only the deltas it missed rather than recomputing a full initial set. Falls back to full resync when
the gap can no longer be served — a decision the *server* makes, since a client assuming it can resume would
silently diverge.

**Residency** — Whether a table must stay in memory. Declared, so the memory budget is computable from source
rather than discovered under load.

**Residency report** — The startup artifact (EventId 1501) itemizing each resident table's row count and
measured bytes plus the buffer-pool cap, summing to the store's declared footprint. What turns the computable
budget into an observed one; `melange.store.resident_bytes` is its continuous form.

**Saga** — A multi-step, eventually-consistent operation with compensating actions, used for handoff and the
rare cross-shard case. Explicitly not ACID.

**ScheduleAt** — The discriminated column type a timer row carries: a one-shot **instant** or a repeating
**interval**. A `Scheduled` table declares exactly one, and the type is valid nowhere else. A one-shot's
row is deleted transactionally with its fire; a repeating timer's next fire is *derived* from the interval
rather than persisted per fire — which is what keeps an idle tick from appending anything.

**Scheduled reducer** — A reducer fired by a timer row rather than by a client, with signature
`void Name(ReducerContext ctx, TimerTable timer)` — the timer row is the argument. Not client-callable
(clients are told "unknown"), and excluded from the unpoliced-reducer report for the same reason. Its
timer table is always private and `Local`: declaring it `Public` (MELANGE0032) or with another placement
(MELANGE0022) is a build error.

**Scheduler** — The component that fires timer rows: a projection consumer rebuilt from current rows at
startup and maintained through the commit-observer seam, dispatching from a single-threaded loop over one
`TimeProvider` timer. A tick that outruns its interval follows `Scheduler:OverrunPolicy`; downtime follows
`Scheduler:CatchUpAfterDowntime`. Fires run as `MelangeScheduler.Caller`, exempt from rate limits and
reducer policies — internal dispatch is not a client call.

**Schema endpoint** — The development HTTP endpoint (`{path}/schema`) serving the module's schema manifest,
gated the way Swagger gates its document: on in Development, `Transport:SchemaEndpointEnabled` overrides in
either direction, anonymous while on because the manifest carries only what every client already receives.
`melange schema` fetches from it — generate bindings against the running local dev server, no DLL path.

**Schema hash** — SHA-256 over a manifest's JSON rendered with an empty `schemaHash` field. The generator
stamps it into the manifest and into the client bindings built from it, so a connection wrapper can surface
"these bindings were generated from a different schema" instead of leaving drift to fail as wrong columns.

**Schema manifest** — The client-visible schema a module exports as `melange-schema.json`: public tables
minus `[ServerOnly]` columns, the enum definitions that surface references, and client-callable reducer
signatures. The contract the client binding generator consumes — deliberately JSON, not a shared assembly,
because the wire shares no types and non-C# clients must stay possible. Format documented in
[CLIENT-BINDINGS.md](CLIENT-BINDINGS.md).

**Seam walker** — In the load-testing tool's workload, a simulated player that oscillates across one shard
boundary, one chunk past the hysteresis margin each way, so handoff and border traffic is continuously
exercised rather than left to chance. See [LOAD-TESTING.md](LOAD-TESTING.md).

**`[ServerOnly]`** — A column attribute: never sent to any client, admin included, in any mode — ad-hoc SQL's
owner mode included, because "never leaves the process" has no modes. Enforced on the wire since phase 04:
the column is absent from every frame, an explicit request for it (projection or predicate) is an error
rather than a null, and a change touching only `[ServerOnly]` columns emits no frame at all — an update frame
with unchanged visible columns would still be a timing oracle.

**Shard** — An independently writable slice of the world, owned by exactly one node, with its own commit log.
Internally single-writer, so the reducer model is unchanged; "multi-writer" is a property of the *cluster*.

**Shard key** — The value determining which shard owns a row, derived by the shard strategy. **The contract:**
rows mutated in one transaction must resolve to the same shard key.

**Shard node** — A node owning one or more shards and running their `Partitioned` tables and scheduled
reducers. Originally "daughter node."

**Shard storage (`Cluster:ShardStorage`, `IShardStorage`)** — Where a cluster's shards live, and what fences
a shard's former owner. `FileSystem`, the default, is a directory per shard on a filesystem every shard node
reaches; there the directory is the system of record and the fence is the term-segmented log. `AzureBlob`
(road-to-0.6 phase 39; its driver is not published in 0.6.0, only built from source) keeps the shard in a storage account, and each node works in a **working copy**:
a directory of its own under `{ShardDataPath}/shard-{key}` (marked `melange.workingcopy`) for every open of
a shard and every replica of one, materialized from the account, never shared. The interface is unstable
before 1.0. Every node of a cluster, the hub included, must keep its shards in the same place: a hub
refuses a node that states another kind or reads another **storage identity** (`{Prefix}/cluster.id`, a
random value, not a secret).

**Shard manifest** (Azure Blob storage) — `shard-{key}/manifest.json`, the one pointer of a stored shard:
its owner, the log's segments, the snapshot and the rarely written files. Replaced only if unchanged, so
whoever replaced it last is the owner and every earlier one is refused.

**Shard tombstone** (Azure Blob storage) — What a deleted shard leaves: its manifest, marked deleted, at a
term above every owner's, so that none of them can create it again.

**Shard mirror** (`IShardMirror`) — A warm replica's local copy of a shard whose storage is not a directory it
can follow: refreshed from the storage when the owner has stored more, and handed to the open that promotes it.

**Seal** — Closing an Azure append blob to further appends. A takeover seals every segment the manifest
names, after which a former owner's appends are refused and the length the new owner reads is final.

**Shipping** (`IShardLogShipper`) — What a commit log does instead of `fsync` when shard storage is not its
file: send the new records to the storage and wait for them to be accepted. Under
`CommitLog:FsyncPolicy = Interval`, what has been shipped, not the log's head, bounds what may leave the
process to something that outlives it.

**Shard strategy (`IShardStrategy`)** — The developer-supplied definition of what a shard *means*. MelangeDB
supplies the mechanism; spatial partitioning and instancing are both first-class, and they compose.

**Shard-span check** — A runtime guard failing loudly when a transaction's write set spans shard keys, since
that contract cannot be verified statically.

**Snapshot** — A materialized state capture at an LSN, allowing the log behind it to be truncated — never past
any **truncation floor**: the slowest applier checkpoint, the slowest *live* event-subscriber checkpoint, the
Resume retention window, or any other named holder. Full-format by settled decision (phase 07): one CRC-guarded file beside the log, atomically swapped,
carrying the epoch, the LSN, the AutoInc sequences, and every row. Restart is snapshot plus tail replay.

**Subscriber checkpoint** — An event subscriber's durable applied-LSN, the same shape as an applier's: a
subscriber that was down catches up from it instead of losing events, and log truncation (phase 07) never
passes the slowest live one (`MelangeEventBus.MinimumLiveCheckpointLsn`). Idle past
`Events:SubscriberExpirySeconds` it is evicted loudly, leaving a tombstone; the returning subscriber is told it
lost its place and starts from current state. Persisted in a sidecar beside the log, per the epoch precedent.

**Secondary index** — The store-side map from an indexed column's encoded value to the primary keys holding
it, kept in managed memory beside the data by both storage engines. Held as one sorted set of
*(value, key)* **index entries** rather than a dictionary of nested key sets, which is what lets a range query
seek to its lower bound instead of walking from the leftmost value and discarding everything below the window.
A null column value is not indexed — the zero-length key is the sentinel.

**Send window** — The time a connection's newest queued delta frame waits before its send loop takes it
(road-to-0.6 phase 37). **Conflation** merges a conflated table's later commits into the frame while
it waits. No timer opens or closes it: a client that keeps up has a window of a pool dispatch and a
durability wait and merges little; a client whose socket or mux session is backed up has a long one
and merges a lot.

**Subscription** — A standing single-table query producing an initial result set and then a delta stream.
Anchored to one LSN across that boundary so a client observes no gap or duplicate.

**Table** — A `partial struct` with `[Table]`, declaring `Tier`, `Placement`, `Residency`, and visibility. Value
types keep allocation off the reducer hot path. **The primary key is a row's identity**: `Update` locates the
row by the primary key of the row it is handed, so mutating a primary-key field and calling `Update` is
undefined-by-design — it either finds no row or targets a different one. Changing a row's key is a delete of
the old row and an insert of the new one.

**TableId** — A table's stable 32-bit identifier, derived from its name (FNV-1a) so it never depends on
registration order and survives restarts. Write-set ops and log records are keyed by table id, never by CLR
type. Collisions are detected at schema registration.

**Tier** — Which storage engine holds a table: `Hot`, `HotWithRelationalBackplane`, or `Archive`.

**Truncation floor** — A named holder of the commit log: a mechanism that still needs old records, providing
the highest LSN compaction may remove from its perspective. Log truncation takes the minimum across all of
them and never passes it. The built-in set is `snapshot` (the ceiling — truncation never passes the snapshot
it was decided behind), `resume-window`, `archive-retention`, `event-bus`, `backup-pin`, `shard-freeze`, `shard-import`,
`shard-sidecar`, `cluster-events`, and one per applier name, plus `unnamed` for a floor registered through
`AddTruncationFloor(Func<ulong?>)`. The one whose LSN is lowest is the **governing floor**: the answer to "why
is the log not truncating", named in every truncation's log line, in `melange.log.truncation_floor`'s tag, and
in the `melange-retention` health check. Distinct from a **truncation pin** (`MelangeEngine.PinTruncation`),
which is a scoped lease with an explicit release rather than a permanent registration that decides per
evaluation; the pins collectively appear as the `backup-pin` floor. Floors are evaluated only when truncation
is decided — providers run under the write lock and may have side effects — so the metric is that reading
paired with the live head (phase 18).

**Timer row** — A row in a table declaring `Scheduled`, carrying a `ScheduleAt`. Timers are **data, not code**,
which is what makes scheduling transactional, recoverable, and partitionable — an inline `[Cron(...)]` attribute
could be none of those.

**Token store** — The client SDK's pluggable persistence for its bearer token (`ITokenStore`; in-memory
default, file-backed reference implementation). Matters most for guests: the IdP mints guest identities, so
the token *is* the character, and a client that loses it has lost the character.

**Transaction** — One reducer invocation. Reads through the overlay, accumulates a write set, and commits by a
single log append. Returns to commit, throws to abort with nothing appended. Serialized end to end against
every other transaction on the engine by the **write lock** — the body is inside the critical
section, not only the append.

**Transactional outbox** — The pattern making the event bus safe: events go into the write set and publish only
after the commit point, so an event can never escape for a rolled-back transaction.

**Unpoliced-reducer report** — The startup artifact listing every client-callable reducer with no
authorization policy attached (`Policies:UnpolicedReducerReport`: warn or refuse to start). It turns "did we
forget one?" from a code-review question into a build artifact, and it is asserted in a test so it cannot
silently regress.

**Typed accessor** — The generated, strongly typed view onto a table through `ctx.Db` —
`ctx.Db.Player.Id.Find(id)`, `ctx.Db.Creature.ChunkId.Filter(lo, hi)` — emitted as readonly structs over
`IDbView`, so the ergonomic path and the fast path are the same path.

**Typed cache** — The client's merged per-table row cache (`ClientCache<TRow>`): rows from every subscription
over one table, keyed by encoded primary key, refcounted per key. The server sends a row once *per
subscription* — the engine deduplicates nothing across subscriptions on a connection — so the merge derives
typed events from coverage transitions, never from wire op kinds: first coverage fires `OnInsert`, a value
change fires `OnUpdate` once (an overlapping subscription's identical copy compares equal and stays silent),
and only the last uncovering fires `OnDelete` — whether by delete, scope exit, or unsubscribe.

**Typed subscription** — A live subscription feeding a typed cache (`TypedSubscription<TRow>`): owns rescope
and unsubscribe, while rows and events live on the shared cache. A completed initial set — first subscribe,
re-establishment after resync, or a server-driven rescope — reconciles against that subscription's covered
keys as a diff: deletes for departures, inserts for arrivals, updates for changed survivors. No flush.

**Wire descriptor** — The shape a subscription's rows arrive in: its table, and its columns in row-byte order
with their kinds. Sent once, on the first initial-set chunk, and held for the subscription's life — which is what
lets every row after it be values alone. Stable by construction: re-scoping cannot change a projection, and a
schema change means a new log epoch and therefore a fresh subscribe. A typed client compares it against the shape
its bindings were generated from, once, before any row decodes.

**Write lock** — The engine's single global writer lock, held across the *whole* transaction: reducer body,
commit guards, the buffered log append, commit observers, and any automatic snapshot the commit triggers. Not
just the commit point — **body time is global write latency**, so a 75 ms reducer stalls every other
transaction on that engine for 75 ms. The durability wait is the one step outside it (see **Group commit**),
which is what lets the next transaction's body overlap the previous one's fsync. Readers never take it:
committed reads and subscription fan-out run against a lock-free view throughout. One writer per engine, and
on a shard node one engine per shard, so the lock is per-shard rather than per-node.

**Group commit** — The phase-17 split of the `OnCommit` commit path: the append buffers under the locks, the
committing caller waits for durability after releasing them, and whoever finds the flusher idle fsyncs
everything buffered so far. Batches form from contention itself — no timer, no delay, no batch-size knob; a
lone caller fsyncs immediately at the old inline latency, and under concurrency one flush answers for every
commit that arrived behind the previous one. Semantics are unchanged: a reducer that returns has committed
durably, and a failed batch fsync fails every commit it covered and poisons the log.

**Durable LSN (watermark)** — The newest LSN the configured fsync policy promises will survive a crash:
the fsynced watermark under `OnCommit`, the head under `Interval`/`OsBuffered` (which promise nothing
beyond the OS). Everything that leaves the process — subscription deltas, resume replays, replica and
border streams, the Postgres apply, the online backup — is fenced at it, because recovery truncates a torn
tail without minting an epoch and re-mints the same LSNs for different records: an external party holding
an untold LSN would silently diverge. `ICommitLog.ReadFrom` serves nothing beyond it.

**Write set** — The ordered row operations a transaction produced, keyed by table and primary key. **The
authoritative payload of a log record** — logging the write set rather than the reducer invocation is what lets
projections rebuild without re-executing user code.
