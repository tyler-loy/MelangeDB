# Clustering: placement, node roles, and user-defined shards

[DESIGN.md](DESIGN.md) §10 deferred the clustering model. This is the resolution.

The technical mechanism is the easy half. **The hard half is conveying multi-node in a way a developer
can reason about**, and that is a real risk to the project: a clustering model nobody can hold in their
head gets used wrong, produces mystifying bugs, and gets blamed on the database. So this document leads
with vocabulary and only then describes machinery.

Two commitments shape everything below:

1. **The developer declares placement per table**, from a small fixed vocabulary — four options, not a
   configuration language.
2. **The developer defines the sharding function itself.** MelangeDB does not decide what a shard *means*.
   A contiguous open world and an instanced MMO city are different answers, and both are correct.

## The four placements

Every table declares exactly one. This is the whole mental model.

| Placement | Lives where | Written by | Use for |
| --- | --- | --- | --- |
| **`Partitioned`** | Split across shard nodes by shard key | The one node owning that shard | World entities: terrain, creatures, buildings, drops |
| **`Replicated`** | Full copy on every node | Hub only; shards get read-only copies | Small bounded reference data: item defs, recipes, species |
| **`Global`** | Hub node only | Hub only | Accounts, registration, social, world statistics |
| **`Local`** | One node, never leaves it | That node | Per-node caches, scratch state, telemetry buffers |

```csharp
[Table(Public = true, Placement = Placement.Partitioned, ShardBy = nameof(ChunkId))]
public partial struct Creature { public ushort ChunkId; /* ... */ }

[Table(Public = true, Placement = Placement.Replicated)]      // pinned resident everywhere
public partial struct ItemDefinition { /* ... */ }

[Table(Placement = Placement.Global, Tier = StorageTier.HotWithRelationalBackplane)]
public partial struct Registration { /* ... */ }
```

`Replicated` converges with two earlier decisions: it is exactly the set that wants
`Residency.Resident` (DESIGN.md §8) and exactly what the audited game's 52 `.Iter()` scans run over.
One declaration, three problems solved — replicate it everywhere, pin it in RAM, scan it freely.

`Global` converges with the Postgres tier: **the hub's `Global` tables are the relational backplane.** The
"servicey" split you'd already built by hand is the same split the cluster needs.

**Archive tables are written on the hub.** An archive table's rows reach Postgres only through the
applier on the engine that wrote them, and shard nodes run none, so shard and node-local engines refuse
archive writes. Declare archive tables `Placement.Global`. Partitioned archive tables — a per-player
ledger written where the player lives — are a recorded follow-up in
[plan-phase-25.md](road-to-0.3/plan-phase-25.md).

### Partitioned tables are readable beyond their owner

"Some tables will be alive *in part* on all nodes" — yes, and this is a distinct thing from `Replicated`.
A `Partitioned` table has exactly one **writer** per shard, but other nodes may hold **read-only** slices
of it. That's what lets a node render players and creatures just across a boundary without being allowed
to mutate them. Interest — which foreign slices a node subscribes to — is derived from the shard strategy,
not hand-configured.

The invariant to teach: **one writer per shard, many readers.**

Shipped in phase 10 as the **border stream**: each shard node keeps one subscription per (owned shard,
interesting neighbour) pair, and the owner ships its border-relevant ops — rows in the observer's band, plus
its own entities strayed into the observer's block mid-handoff — through the hub, in LSN order, at least
once. The copies land in the observer's engine as **borrowed rows**: ordinary rows to every read and
subscription, refused at every commit (`BorderReadOnlyException`, always on — a copy silently diverging from
its owner is the failure no test surfaces). Four properties worth knowing:

- **Owner wins.** A border op never touches a row the observer holds authoritatively (a completed import
  supersedes any stale copy in flight), and a trailing delete from a previous owner cannot erase the new
  owner's fresh copy — during a transfer two neighbours briefly publish the same entity, and the rules make
  that window harmless.
- **Out-of-scope means retracted.** An update that moves a row out of the observer's band ships as a delete,
  so the observer stops seeing what walked away rather than keeping a stale ghost.
- **Nothing pins the owner's log.** A border cursor the log can no longer serve — truncation, epoch change, a
  changed band depth — is answered with a full band reset (upserts plus deletion of absent borrowed rows,
  EventId 1715), never silently resumed past. Staleness is tolerable for a read-only cache; a pinned log is
  not.
- **The borrowed registry survives restarts** via a sidecar beside the shard's log (state at an LSN plus log
  tail replay — the engine's own snapshot pattern), because border records below a truncation base are gone
  while their rows survive in the snapshot. A missing sidecar rebuilds from row content, loudly (EventId
  1716).

One honesty note: `MayCommit`'s seam (an owner writing its strayed entity inside a neighbour's band) is a
*debug net*, not a security boundary — the strategy cannot distinguish "my entity strayed across" from "I
invented a row in my neighbour's territory" by content alone. The borrowed-row guard catches mutation of
every replicated copy; creating fresh rows in a neighbour's near-band is the one contract the application
keeps by convention, the same way it keeps the same-shard transaction contract.

## Node roles: hub and shard

The **hub** / **shard node** split (originally framed as master/daughter — see
[GLOSSARY.md](GLOSSARY.md)) is the right topology. A player holds **two** attachments at once: a permanent one
to the hub, and a moving one to whichever shard node owns where they are.

```
                    ┌─────────────┐
   client ──────────│     HUB     │   Global + Replicated tables, identity,
        │           │             │   Postgres tier, shard assignment
        │           └──────┬──────┘
        │                  │ replicates reference data, owns Global writes
        │        ┌─────────┴─────────┐
        └────────│    SHARD NODE     │   Partitioned tables for its shards,
                 │   (shard 12,13)   │   scheduled reducers for its shards
                 └───────────────────┘
```

The hub is *not* a bottleneck by construction, because its tables are the ones not touched by
moment-to-moment gameplay. That is also the test for what belongs there:

> **A table belongs on the hub only if it is not written in the same transaction as shard-local world state.**

### The trap this rule exists to catch

`InventoryItem` looks like player-owned hub data. It is not — put it on the hub and you have broken the
system.

Gathering is the single most common action in a survival game: decrement a `ResourceNode` (partitioned,
shard node) and add an `InventoryItem` (hub). That is a cross-node transaction on the hottest path in
the game, thousands of times a minute, and it forces distributed commit into the common case — the exact
thing this design avoids everywhere else.

So `InventoryItem`, `PlayerSkill`, `PlayerAttribute`, `EquipmentSlot`, `PlayerCombatState`, and
`PlayerState` are **`Partitioned` and follow the player**, sharing the player's current shard key. They
transfer on handoff. Handoff is comparatively rare; gathering is not.

What genuinely belongs on the hub: `Registration`, accounts and auth, `AdminIdentity`, `WorldStat`,
social/guild/friends state, and trade *history*. None of those are written by a gather, a swing, or a
step.

The general form of the rule: **place tables so that transaction boundaries fall inside a node.** If two
tables are mutated together, they belong in the same place. That single sentence is most of what a
developer needs to get placement right.

### The HTTP surface is node-local

`MapMelangeSocket` maps `/call/{reducer}`, `/producers/{producer}`, `/bulk`, `/sql`, and `/ticket` against the engine
registered in DI — **this node's engine, not a shard's.** A shard node's `ShardRuntime` builds its
own engine per owned shard, so the HTTP endpoints on a shard node reach none of them; the shard
engines are reachable only over the internal gateway link (`/{path}/mux`) and per-session
(`/{path}/shard/{shardKey}`) sockets, whose sessions are hub-assertion authenticated and which are never
exposed to clients.

The consequence worth stating plainly, because it is not what a single-node deployment trains you
to expect:

> **Ad-hoc SQL against a `Partitioned` table is refused in a cluster** (`partitioned_elsewhere`),
> on hub and shard nodes alike. `Partitioned` is the default placement, so this covers every table
> that has not declared otherwise. `Global` and `Replicated` tables answer on the hub as usual, and
> nothing changes single-node, where `Cluster:Role` is `None` and placement is inert.

It is a refusal rather than an empty result on purpose. The endpoint *could* return zero rows and a
200, and that is what it used to do — but an operator console cannot tell "no rows" from "wrong
node", and the empty answer reads as fact. A refusal naming the placement is information; a
successful lie is not.

To read partitioned rows, go through a reducer or a subscription: the gateway routes both to the
owning shard.

**Bulk ingestion is the exception, and it is routed rather than refused.** Refusing would have left
a clustered deployment with no way to seed a world except routed reducer calls, forfeiting bulk's
measured 44× advantage over per-row transactions on every bake — a real cost, unlike ad-hoc SQL,
where the alternative is a subscription that works. So `/bulk` on the **hub** fans the batch out;
see [Bulk ingestion in a cluster](#bulk-ingestion-in-a-cluster). On a shard node it is still the
wrong engine, and now says so at the commit point rather than accepting the rows.

## Shards on Azure Blob storage (not shipped in 0.6.0)

> **Not shipped in 0.6.0, not even as a beta.** The driver, `MelangeDB.Storage.Azure`, is on
> `main` and tested in CI, but no feed publishes it, and the 0.6.0 `melange` tool has no
> `shards push` or `pull`. Under the load tool's game load on a real account (16 shards, about 3,000
> reducer calls/s) each call holds a thread-pool thread until its commit is durable in the account,
> and the pool starves: the run failed with the default pool and passed only with 256 threads forced.
> It ships once a commit can wait for durability without holding a thread
> ([plan-phase-39.md](road-to-0.6/plan-phase-39.md#measured-2026-11-30-thread-pool-starvation-and-not-shipped-in-060)).
> What follows describes the design as built, which is accurate; using it means building the package
> from source.

Shard reassignment needs the new owner to read what the old one wrote. By default that is a
filesystem every shard node reaches (`Cluster:ShardStorage = FileSystem`). With `AzureBlob` the
shard lives in a storage account instead and every node needs only local disk (road-to-0.6
[phase 39](road-to-0.6/plan-phase-39.md)). It was built against the Azurite emulator, its tests
passed against a real Standard and a real Premium account (2026-11-29), and the `IShardStorage`
interface behind it is unstable before 1.0.

**Give `Cluster:ShardDataPath` a disk that can take a whole shard quickly.** A cold takeover
downloads the shard's snapshot and log there before it opens. From a VM in the account's region a
294 MiB shard took about 3 s with the working directory in memory, and a 563 MiB one 14 to 16 s on a 30 GiB
Premium SSD, whose 25 MB/s limit was the bottleneck. Warm replicas (`Cluster:ShardReplicas`) avoid
the download on failover.

**Setting it up.** Reference `MelangeDB.Storage.Azure` (a project reference: the package is not
published in 0.6.0), register it on every shard node and on the hub, and set the same storage on every
node:

```csharp
builder.Services.AddMelangeDb(melange => melange
    .AddTablesFrom(typeof(Mob).Assembly)
    .UseAzureBlobShardStorage());
```

```json
"Cluster": {
  "ShardStorage": "AzureBlob",
  "AzureBlob": { "ServiceUri": "https://<account>.blob.core.windows.net", "Container": "world" },
  "ShardDataPath": "./data/working"
}
```

`ShardDataPath` is then the node's own working directory and must not be shared. The identity needs
Storage Blob Data Contributor, and **whoever can write the container controls the data**. The settings
are in [CONFIGURATION.md](CONFIGURATION.md). From an Aspire AppHost, `WithAzureBlobShardStorage` sets
them on every node, Azurite included ([ASPIRE.md](ASPIRE.md#shards-in-azure-storage)); the node
project still registers the driver.

**The cluster holds every node to it.** A node states its `Cluster:ShardStorage` as it registers; a hub
with another refuses it before it is registered or assigned anything, both sides log why, and the hub
refuses its online backup while the node goes on asking, because the hub may be the side that is wrong.
A node that is refused asks again every few seconds, so putting the hub right and restarting it is
enough. With `AzureBlob` the place is compared as well: the storage keeps a random value in
`{Prefix}/cluster.id`, and a node pointing at another account, container or prefix reads another one.
Register the storage on the hub too, and the hub's own reading is the measure; without it, the first
node accepted since the hub started is, and a cluster moved to a new place needs the hub restarted.
What this does not catch: a container copied with its `cluster.id`, a filesystem cluster whose nodes
mount different directories, and a backup taken after a hub restart before any node has asked.

**How a shard is stored.** The owner writes its log to local disk as it always has; "durable" means
the account accepted the bytes, appended to an append blob. One manifest per shard names the owner's
term, the log's segments and the snapshot, and is only ever replaced conditionally. Taking a shard
seals every segment, after which the account refuses the former owner's appends, then downloads, then
replaces the manifest. That is the fence: the storage enforces it, whatever the former owner believes.

**Durability.** `CommitLog:FsyncPolicy = OnCommit` (the default) waits for each append, at most one in
flight per shard and at least `Cluster:AzureBlob:MinAppendIntervalMs` apart. `Interval` does not wait:
**what was not yet appended is lost when the node fails, and also when only the process crashes**,
because a restarted node trusts nothing local. A client recovers from that by itself: it reaches the
shard through the gateway, which re-subscribes it when the attachment is lost, and the lost rows leave
its cache. Replicas, forwarded events, border copies, saved cursors and truncation are all held to
what the account has, under either policy, and a handoff's markers are appended before the saga moves on.

**Failover, cold and warm.** A node with nothing of the shard downloads the snapshot and the log since
it, so a cold failover grows with the shard. With a [warm replica](design/shard-ha.md) (the default,
`Cluster:ShardReplicas = 1`) the replica's node keeps a copy: it downloads when the owner's stored LSN,
relayed by the hub, passes the copy, at most twice a second, so it is never ahead of the account.
Promotion seals, fetches what the copy lacks and carries on. A copy that truncation has passed is
fetched whole instead.

**A node that cannot reach the storage** while its heartbeats still arrive closes the shard once a
write has failed for `Cluster:FailureTimeoutMs` (or the account refuses its credential), and asks the
hub to give it to another node; the hub prefers the replica, and will not hand it straight back. When
every node says so, the account is down: each shard stays where it is, unserved, and is retried until
it returns. An idle shard writes nothing and is not noticed until something writes to it.

**The storage's own threads, and the thread pool.** The driver's requests block, so they do not run
on the .NET thread pool, which a node under load starves (measured on a real account,
[phase 40](road-to-0.6/plan-phase-40.md#measured-2026-11-30-the-thread-pool-starved)). Saved files'
uploads, log segments' preparations and seals, replicas' refreshes, and the helpers of ranged reads
run on a bounded set of threads of the storage's own, shared by every shard on the node: at most
`Cluster:AzureBlob:IoThreads` (`Cluster:AzureFiles:IoThreads`), by default twice the logical
processors from 16 to 64, started as work arrives and ended when idle. A segment's preparation, which
a commit may wait for, always has one. Closing a shard waits at most 30 s for an upload or a
preparation in flight (EventId 1909 when it gives up on a preparation).

- **A commit's own append runs on the thread that committed**, which waits for it anyway. On a shard
  node that is the reducer call's thread, a pool thread, and it is held for the round trip to the
  storage. The Azure SDK also makes each new connection on the pool, so a request that needs one
  waits for a pool thread, whichever thread made it.
- **So a busy node still needs a larger thread pool than one on a filesystem:** about its call rate
  times the commit latency, with room. At 3,000 calls a second, a 4-vCPU VM failed with the default
  pool and passed with `DOTNET_ThreadPool_ForceMinWorkerThreads=256`. Raise the minimum with that
  variable, `System.Threading.ThreadPool.MinThreads` in `runtimeconfig.json`, or
  `ThreadPool.SetMinThreads` at startup, until a reducer call no longer holds a pool thread while it
  waits for the storage.

**AutoInc originators** are checked against every shard in the account, not only those a node has
opened, and a new one is reserved with a create-if-absent blob
([below](#what-holds-regardless-of-strategy)). **Reaping** deletes the shard from the account and
leaves a tombstone ([above](#reaping-a-shard-that-holds-nothing)). **Backups** are taken by the hub
from the account ([BACKUP.md](BACKUP.md#a-cluster-whose-shards-are-in-azure-blob-storage-not-shipped-in-060)).

**Who can write the container controls the data.** Anyone with write access can forge or roll
back a shard's stored history, and anyone with read access reads the whole world past every policy.
Every node holds the same credential. [THREAT-MODEL.md](THREAT-MODEL.md#shard-storage-on-azure-blob-phase-39)
says what follows for credentials and the account's settings.

**What it costs.** Every append is a billed write: at most 20 a second per busy shard with the default
interval, none when idle. Replicas and backups read, and a replica in another region pays egress.

**Not supported yet:** other object stores (Azure Files is
[below](#shards-on-azure-files-not-shipped)), a mixed cluster, and moving a cluster while it runs. The hub's own log stays on its local disk.

### Moving a cluster between a filesystem and Azure Blob storage

> **The `melange shards push` and `pull` commands are not in the 0.6.0 tool**, so that the tool
> carries no Azure SDK while the driver is unshipped. The driver's own `AzureBlobShardStorage.Push`
> and `Pull`, which the commands called, are what this section describes; call them from code built
> against the driver.

The driver's push and pull move a cluster's shards between a directory laid out as
`Cluster:ShardDataPath` and an account. The hub does not move: its data directory stays where it is,
on either kind of storage.

**From a filesystem cluster to Azure:**

1. Stop the cluster: every shard node, and the hub. The push takes each shard's `melange.lock` and
   refuses a shard an engine has open, since what a running owner wrote meanwhile would be left behind.
2. Push the shared `ShardDataPath` into a container, or a prefix, that holds no shard:

   ```csharp
   // MelangeDB.Storage.Azure, built from source: it is not published in 0.6.0.
   var storage = new AzureBlobShardStorage(new ClusterOptions
   {
       ShardStorage = ShardStorageKind.AzureBlob,
       AzureBlob = { ServiceUri = "https://<account>.blob.core.windows.net", Container = "world" },
   });
   var pushed = storage.Push("/mnt/shared/shards", Console.WriteLine);
   ```

3. Change the configuration as in [setting it up](#shards-on-azure-blob-storage-not-shipped-in-060), on
   the hub and every shard node: `Cluster:ShardStorage = AzureBlob`, the same `Cluster:AzureBlob:*` the
   push was given, `UseAzureBlobShardStorage()`, and a `Cluster:ShardDataPath` that is each node's own empty
   directory. Not the old shared one: the driver refuses to open over a filesystem shard's files rather
   than delete them.
4. Start the hub, then the nodes. The hub keeps its membership, so each shard opens under a later
   term, with every row, the same epoch and the same AutoInc originator.

Keep the old directory until the cluster serves every shard; nothing writes to it any more.

**What the push does.** Each shard's log is read as recovery reads it: a sealed segment up to its cut,
the live one to its last whole record, and every record must follow the one before, or nothing is
written. It becomes sealed append blobs, then the snapshot, the saved cursors and sidecars, and the dead
letters are uploaded, the shard's originator is reserved, and last its manifest is created. Every blob
is created only if it is absent. The account keeps its `cluster.id` if it has one, and gets one
otherwise, so nodes that register afterwards agree with each other.

- **It refuses a container, or prefix, that already holds a shard**, a deleted one's tombstone
  included. Another prefix in the same container is a separate place, with an identity of its own.
- **From its start to its end the account is marked unfinished** (`{Prefix}/push.json`). Meanwhile a
  node cannot read the storage's identity, so it does not register (EventId 1784), and a pull refuses.
  A push that stopped part way is run again with the same arguments: it keeps the shards that arrived
  whole, after checking them against the directory, removes what a stopped attempt left, and writes the
  rest. Run from a different directory, or after a shard in it has changed, it refuses. To start over
  instead, empty the container or prefix.
- The account is named by the same `Cluster:AzureBlob:*` settings the nodes use: `ServiceUri`, signed
  in with `DefaultAzureCredential`, or `ConnectionString`. `Container` defaults to `melange-shards` and
  `Prefix` to none.

**Back to a filesystem:**

```csharp
// MelangeDB.Storage.Azure, built from source: it is not published in 0.6.0.
var storage = new AzureBlobShardStorage(new ClusterOptions
{
    ShardStorage = ShardStorageKind.AzureBlob,
    AzureBlob = { ServiceUri = "https://<account>.blob.core.windows.net", Container = "world" },
});
var pulled = storage.Pull("/mnt/shared/shards", Console.WriteLine);
```

The target must be new or empty. Each shard is read as the hub's backup reads it, without opening or
fencing it, so a shard whose owner is writing is copied as a whole prefix of what the account holds;
for a move, stop the cluster first, so nothing is written after the copy. Deleted shards are left out.
The shards are written beside the target and moved into place once all are there. Then set
`Cluster:ShardStorage = FileSystem` and point every node's `Cluster:ShardDataPath` at the directory.

A cluster archive restores into directories, so it reaches an account the same way: restore, then push
([BACKUP.md](BACKUP.md#restoring-into-azure-blob-storage-restore-then-push)).

## Shards on Azure Files (not shipped)

> **Not shipped.** The Files driver is in the same package as the blob driver, `MelangeDB.Storage.Azure`,
> built from source and not published, for the same reason (see [above](#shards-on-azure-blob-storage-not-shipped-in-060)).

`Cluster:ShardStorage = AzureFiles` keeps each shard in an Azure Files share instead of a blob
container. **The share is reached through the Files REST API only; nothing mounts it.** Each node
needs only local disk, as with `AzureBlob`. **It is beta** (road-to-0.6
[phase 40](road-to-0.6/plan-phase-40.md)). Azure Files has no emulator, so the driver was built and
tested against an in-memory share that behaves as a provisioned v2 SSD share was measured to
(2026-11-29). Its suites have passed against a real provisioned v2 share once. The `IShardStorage` interface behind it is
unstable before 1.0.

Everything in [the Azure Blob section](#shards-on-azure-blob-storage-not-shipped-in-060) holds for Files too:

- the working directory, and the advice on its disk;
- the cluster holding every node to one storage and one place;
- `OnCommit` and `Interval`, and what each loses;
- cold and warm failover;
- a node that cannot reach the storage handing its shards back;
- originators, reaping and the hub's backup;
- the storage's own threads, and the thread pool.

What differs is below.

**Setting it up.** Reference `MelangeDB.Storage.Azure` (the package holds both drivers), call
`UseAzureFilesShardStorage()` on every shard node and on the hub, and give every node the same settings:

```json
"Cluster": {
  "ShardStorage": "AzureFiles",
  "AzureFiles": { "ServiceUri": "https://<account>.file.core.windows.net", "Share": "world-shards" },
  "ShardDataPath": "./data/working"
}
```

- **Provision the share yourself.** The driver never creates, resizes or reprovisions a share. A
  missing share is refused at startup, before the node registers.
- **The share must use the SMB protocol.** A share on NFS has no REST access, and is refused at startup
  when the credential can read the share's properties.
- **With an identity, the Files REST API needs a request intent and a privileged role.** The driver
  sends `ShareTokenIntent.Backup`, and the identity needs a role such as **Storage File Data
  Privileged Contributor** on the share or the account. Roles meant for mounted access, such as Storage File
  Data SMB Share Contributor, do not grant it.
- **Whoever can write the share controls the data**, as with a container
  ([THREAT-MODEL.md](THREAT-MODEL.md#shard-storage-on-azure-files-phase-40)).
- The settings are in [CONFIGURATION.md](CONFIGURATION.md). From an Aspire AppHost,
  `WithAzureFilesShardStorage` sets them on every node ([ASPIRE.md](ASPIRE.md#shards-in-azure-storage)).

**How a shard is stored.** The owner still writes its log to local disk first; "durable" means the
share accepted the bytes. There is no append blob and no seal in Files, so the fence is the file
lease:

- **The manifest is a leased file.** The owner holds its lease, and only the holder can write it.
- **Every segment and dead-letter file is leased by the owner that writes it.** The driver never
  writes, resizes or deletes a leased file without its lease ID.
- **A takeover takes the leases.** It reads the manifest and takes its lease (breaking the old one),
  then reads the manifest again and claims it. Next it takes the lease of every segment that is not
  sealed, and of every dead-letter file. Only then does it read them, and last it writes the new
  manifest under its own lease.
- **The former owner is refused from then on.** Its next write, made under its old lease, gets a 412
  from the service. Every write it was told had succeeded landed before the lease changed hands, so the
  new owner reads it.
- **No file is created over another.** Creating over a file empties it, so every file is created under
  a temporary name and renamed without replacing.

**Segments have a fixed size** (`Cluster:AzureFiles:SegmentBytes`, 16 MiB by default), set when they
are created. Records are written at increasing offsets, and the data ends at the first frame header
that is all zeros. A batch larger than a segment gets one of its own size. A record larger than one
write (4 MiB) is written last piece first, so a writer that dies part way leaves a header of zeros.

**Size the share for every file's whole size.** A share counts each file at the size it was created
with, written or not. What one shard holds:

| Part | Size |
| --- | --- |
| The manifest | 2 MiB (two 1 MiB slots) |
| The live segment and the one prepared next | 2 × `SegmentBytes` (the next is made when the live one is three quarters full, or after a snapshot) |
| Retained segments | the log since the last truncation, rounded up to whole segments at full size. Truncation follows a snapshot, so up to about `Snapshots:IntervalBytes` (256 MiB) |
| The snapshot | its size, twice while a new one is written and the old not yet deleted |
| Saved files and dead letters | small: cursors, sidecars, event checkpoints |

With the defaults a new shard takes about 34 MiB before it holds any data. A busy one with a 100 MiB
snapshot peaks near 2 + 32 + 256 + 200 ≈ 490 MiB. A reaped shard leaves its 2 MiB manifest as a
tombstone. Replicas take nothing from the share.

**A full share** answers creates and resizes with 403 `ShareSizeLimitReached`. Writes into a segment
need no more space, so a running shard keeps committing until it needs a new segment; an open needs
one at once. The owner then stops, and the message says *the share '…' is full; raise its provisioned
size (403 ShareSizeLimitReached)*. The node hands the shard back as for storage it cannot reach
(EventId 1777), and every node finds the same, so the hub soon leaves the shard where it is, unserved
(EventId 1779), and `melange-log` reports it unhealthy. **Raising the share's provisioned size is the
fix**; the shards are served again on their own. Every refusal a node logs carries the service's status
and error code, such as `(403 AuthorizationFailure)` or `(503 ServerBusy)`.

**A takeover that loses a race to a later one stands down.** If a takeover breaks the lease of an
owner that has since taken the shard under a later term, it finds the later term when it reads the
manifest again, and stops. That owner can then no longer change the manifest. **It stops writing and
hands the shard back** to the hub, as for storage it cannot reach (EventId 1908, then 1777). The hub
gives the shard a new term. Nothing that owner was told had committed is lost: its segments' leases
were never broken.

**What it costs.** A provisioned v2 share has no per-request charge. The cost is its IOPS budget,
shared by every shard on it. `Cluster:AzureFiles:MinAppendIntervalMs` (default 20 ms) keeps a busy
shard to at most 50 writes a second. Size the share's provisioned IOPS for:

- the busy shards' writes;
- replicas' reads, at most two a second each;
- takeovers and backups, which read whole shards.

A throttled share answers 503s, which the driver retries until `Cluster:FailureTimeoutMs`.

**Moving a cluster** works as [for blobs](#moving-a-cluster-between-a-filesystem-and-azure-blob-storage).
Name the account with `--azure-files` and the share with `--share`:

```bash
melange shards push /mnt/shared/shards --azure-files https://<account>.file.core.windows.net --share world-shards
melange shards pull --azure-files env:FILES_CONNECTION --share world-shards -o /mnt/shared/shards
```

## Sharding is user-defined

MelangeDB supplies the mechanism — one writer per shard, per-shard logs, handoff, interest — and the
developer supplies the meaning:

```csharp
public interface IShardStrategy
{
    // Which shard owns this row?
    ShardKey ShardForRow(TableId table, in RowRef row);

    // Which shard is this session currently attached to?
    ShardKey ShardForSession(SessionContext session);

    // Which foreign shards must this shard hold read-only slices of?
    IReadOnlyList<ShardKey> InterestOf(ShardKey shard);
}
```

### Strategy A — spatial partitioning (the reference workload)

A contiguous 10km world of 157×157 chunks. Shard = a rectangular block of chunks; shard key derives from
`ChunkId`. Interest = the eight neighbouring blocks, narrowed per row to the border band
(`Cluster:BorderBandChunks` deep). Handoff is **continuous and implicit** — triggered by walking.

Shipped in phase 10 as `SpatialShardStrategy`: the developer supplies the geometry (`SpatialGeometry` —
block dimensions in chunks and the chunk-id decoder, because the chunk encoding is the game's, not ours) and
the strategy supplies block math, eight-neighbour interest, band membership, and boundary assessment. Three
contracts worth knowing:

- **The shard key packs two full 32-bit block coordinates**, so the world can grow in any direction without a
  key migration. The chunk-id *column* must be at least 32 bits wide, enforced at registration: the reference
  workload's `cx * 157 + cy` in a `ushort` tops out at 65,535, so a 20 km world overflows it — a trap that
  must fail at startup, not surface as a migration under load.
- **Ownership widens at the seam.** The strict rule — a shard commits only rows resolving to itself — would
  freeze the world at every boundary line, because an entity mid-handoff stands *across* the line while its
  origin still owns it. `MayCommit` therefore admits rows up to the band's depth inside a neighbouring block;
  beyond the band the write is refused, because an entity that deep into foreign territory means handoffs
  are not keeping up and the band was sized too shallow. The span check refuses it as transient (the
  entity's handoff is already due, so the caller's retry lands on the destination) and counts it in
  `ShardRuntime.BandOverruns`, which is the loud part: a steady rate is the sizing signal.
- **Transferred rows re-home by content** (`RowRehoming.ByContent`): a spatial row's chunk id *is* its shard,
  so the import asserts the row already resolves to the destination instead of rewriting anything —
  instancing's column rewrite would corrupt a chunk id.

Splitting a single crowded location makes no sense here: everyone in the town square interacts with
everyone else, so they must share a writer. **This is the hard case** — see the hotspot ceiling below.

### Strategy B — instancing (WoW-style)

Shard = an explicit instance id, already a column on the row. No geometry, no interest overlap between
instances (they are causally disjoint by definition), and handoff is **explicit and discrete** — you
enter a portal, and the loading screen *is* the handoff window.

```csharp
[Table(Public = true, Placement = Placement.Partitioned, ShardBy = nameof(InstanceId))]
public partial struct Creature { public uint InstanceId; /* ... */ }
```

Here "200 players in one city" is solved by putting 100 in city instance 1 and 100 in instance 2 —
precisely the option unavailable to a single-world game. **This is the easy case**, and it should ship
first: it needs no border overlap, no interest computation, and no seamless transfer.

### They compose

Real MMOs are both at once: a continuous open world *plus* instanced dungeons and city shards. So a
deployment registers more than one strategy, and each table group names the one it uses. Strategy is a
property of a table group, not of the cluster.

### The one contract the developer must uphold

MelangeDB cannot verify this, so it has to be stated loudly:

> **Rows that are mutated in the same transaction must resolve to the same shard.**

Get this right and virtually every transaction is single-shard and commits locally. Get it wrong and you
get either correctness bugs or a system that silently degrades into distributed commits. A debug-mode
check should fail loudly when a transaction's write set spans shard keys, so violations surface in
development rather than under load.

### The seam: what a transaction may write across a block boundary

The contract above is stated strictly, and the spatial strategy relaxes it in exactly one place. The
question that keeps coming up — *must a transaction touching several adjacent chunks be split when
those chunks straddle a block seam?* — has the answer **no, within the band**:

> `MayCommit` admits a row whose chunk is in the executing shard's block, **or** within
> `Cluster:BorderBandChunks` of it. A write set that stays inside that envelope is one shard's
> business and commits normally. Beyond it, the span check has something to say.

Per-chunk splitting is therefore not required, and a refactor to achieve it is wasted work.

**But the widening is about ownership, not geometry**, and its docstring is doing real work that the
signature hides:

> the owner may also commit a row standing up to the band depth inside a neighbouring block — the
> entity it still owns whose handoff has not completed yet

The distinction that resolves it, and the one worth carrying away:

> **`MayCommit` answers "may this shard write this row?" — not "should this row live here?"**

For an entity mid-handoff those coincide: the row is the executing shard's to write, and it will be
transferred. For **durable world data the neighbour owns**, they come apart. A row committed on
shard S that homes to T stays authoritative in **S's log**; T only ever sees it as a *borrowed*
copy, which T may not mutate. The authoritative copy is in the wrong engine, and nothing later
moves it.

So: gameplay writes near a seam are fine within the band. Terrain and world rows homed to a
neighbour are not — for those, the executing shard must be the home shard.

### What actually guards a commit, and what is on by default

`ShardCommitGuard.Validate` runs five checks in order. **Only the last one is configurable**, which
is the opposite of the impression `Cluster:ShardSpanCheck` alone gives:

| Check | Catches | On |
| --- | --- | --- |
| Lease — `ShardFencedException` | Committing on a shard this node no longer holds a live lease for | Always |
| Freeze — `TransientRejectionException` | Writing a row frozen mid-handoff | Always |
| Borrowed — `BorderReadOnlyException` | Writing a row this node holds as a read-only border-band copy | Always |
| Placement — `InvalidOperationException` | Writing a `Global` or `Replicated` table on a shard node | Always |
| Span — `ShardSpanException` | A write set resolving to more than one shard, per `MayCommit` | `Cluster:ShardSpanCheck`, default `DebugOnly` |
| Band overrun — `TransientRejectionException` | The span check's one retryable case, spatial strategies only: an update carrying a row this shard owned past its border band, an entity that outran its own handoff. Retrying lands on the destination; `ShardRuntime.BandOverruns` counts them, and a steady rate means handoffs are not keeping up with `Cluster:BorderBandChunks` | With the span check |

Commits with `CommitOrigin.Internal` — replication, handoff imports, saga markers — skip all of it
by design: the write set was validated where it originated, and the applying node holds it precisely
because its own placement rules say it may not produce it. `Bulk` is *not* internal, and is checked
like any reducer.

**The asymmetry that matters.** The borrowed-row guard is a lookup by key in the borrowed registry,
so it only fires for a row this node is *currently holding a copy of*:

- **Updating** a row homed to a neighbour and already borrowed → `BorderReadOnlyException`, always,
  Release builds included.
- **Inserting** a new row homed to a neighbour → nothing borrowed, nothing to look up → falls
  through to the span check → `DebugOnly` → **silent in a Release build.**

A world generator writing terrain into a neighbouring chunk is an insert, which is precisely the
case the always-on guard does not catch. If a deployment writes world data anywhere near a seam,
set `Cluster:ShardSpanCheck` to `Always` and pay the dictionary probe.

### Reaping a shard that holds nothing

`EnsureShard` creates a shard the first time anyone arrives in it, and for a long time had no
counterpart: a world where players can wander anywhere accumulated a membership row and a data
directory per shard key ever visited, permanently. `MelangeClusterCoordinator.ReapShardAsync` is the
counterpart, beside `EnsureShard` on the same coordinator.

It is a **host API and not an endpoint**, deliberately. This is the only cluster operation that
destroys durable state, and a new authenticated wire surface for it would drag the whole gating
ladder behind a call an operator makes by hand; direct callers are the host's own code, the same
line `BulkInsert` draws.

The shape is *drain, then do not hand it anywhere*.

**Emptiness and the decision to stop accepting rows are one decision, taken under the engine write
lock.** They cannot be separated: a shard found empty and then closed can take a row in between,
from a reducer call or a bulk group that resolved the shard before the reap began and commits after
it. The node's shard-set lock does not close that window — it guards the map of open shards, and is
released before the commit runs — and neither does the heartbeat's authoritative-row gauge, which is
throttled to ten seconds and is documented as advisory for exactly this reason. So the owner counts
its partitioned rows *and* installs a commit guard refusing every subsequent write in one hold of
the engine write lock. A write is therefore either counted, or refused with an explanation. The seal
lifts if a later check refuses the reap, and does not survive the shard runtime: a shard that
reopens, reopens writable.

**The destruction goes last, in three steps:** the owner seals and closes the shard; the hub removes
the membership row; the owner deletes the directory. Everything before the removal is undoable, so
an interruption leaves a shard still owned and still openable — the owner's reap mark expires and
the shard reopens from its untouched directory, which is what "the reap did not happen" has to mean.
The order matters in the other direction too: deleting first would leave a window where the
membership row outlives its data, and a stale assignment would open a fresh empty engine **under the
retired originator**, re-minting ids that transfers have already carried to other shards. After the
removal a lost delete strands a directory nobody owns — garbage, logged as garbage, and never a
collision.

A reap is refused unless all of these hold, and a refusal is the ordinary answer rather than an
error:

- **No rows of its own.** Border-band copies do not count — they are a neighbour's, rebuilt by a
  band reset — and neither do `Local` timer rows, which the shard's init reducer writes again the
  next time the key is visited.
- **Nothing holding its log.** Judged by which truncation floors are *present*, never by where they
  sit: a floor whose provider has nothing outstanding returns null and is omitted from the report
  entirely. Position carries no intent here — `PinTruncation` pins at the current base, so a
  streaming backup and a cluster-event cursor that has never forwarded anything report the very same
  LSN meaning opposite things.
- **Its events are shipped.** The cluster-event cursor only advances when the pump runs, and the
  pump only wakes on an event-bearing commit, so a resting cursor means "not asked lately" rather
  than "nothing to send". The reap kicks the forwarder and waits for it to reach the durable
  watermark instead of reading a floor; a cursor that will not get there means the hub is not taking
  the events, and they would go with the directory.
- **Not mid-drain.** A drain and a reap both decide where the shard ends up, so they cannot overlap.

**With `Cluster:ShardStorage = AzureBlob`** (not shipped in 0.6.0) the third step deletes the shard from the account
rather than a directory, and the account refuses late owners, which a filesystem cannot. The shard's
manifest is not removed but replaced by a tombstone carrying a term above the one the shard was reaped
under; every owner of that term or earlier is refused, whether it has the shard open, is opening it,
or was only ever assigned it. Everything those owners wrote is then deleted. A shard that someone has
opened under a later term is left alone, and the hub abandons a reap if the shard was reassigned while
the owner was deciding. One small blob per reaped shard remains. A shard key visited again starts at
the first term, is refused once by the tombstone, and opens on the next heartbeat after the hub raises
its term, as for any term a log refused ([#314](https://github.com/tyler-loy/MelangeDB/issues/314)).
If the delete fails (the account was unreachable), the hub logs it (EventId 1752) and the shard's data
stays: a later visit to the key takes it over again, data and originator.

**The shard key is not reserved.** Arriving there again simply creates a new shard — with a new
fencing term and a **new originator**, because originators are allocated from a high-water mark and
a reaped shard's prefix retires with it. Ids minted under it may still be alive in a neighbour, and
`AutoInc`'s contract is unique-not-dense.

### Bulk ingestion in a cluster

A loader keeps posting one batch to one endpoint. The hub groups the rows by
`IShardStrategy.ShardForRow`, keeps `Global`, `Replicated`, and `Local` rows on its own engine, and
forwards each group to the node owning that shard. Topology stays hidden, the same way the gateway
hides it for reducers and subscriptions. The alternative — a per-shard bulk endpoint with the loader
sharding its own writes — works, and puts the deployment's sharding function into every tool that
loads data.

**Atomicity is per engine, and that is the honest statement rather than a weakening.** Bulk has
always been "one write set, one transaction, one log record"; fanned out, one batch becomes N
commits on N logs. A single-node deployment has one engine, so nothing there changes. Nothing is
promised across shards, and nothing ever was. The response reflects it: `results` is an array of
`{shard, lsn, rows}`, because there is no such thing as *the* LSN of a batch that spanned three
logs.

Three properties are worth knowing about, because each is load-bearing:

- **The hub encodes each row before routing it.** `RowRef` carries both the serialized bytes and a
  by-name column accessor, and the bundled spatial strategy reads only columns — so it is tempting
  to route a dictionary through a `RowRef` with empty bytes and skip the encode. A strategy that
  reached for the bytes would then read *empty rather than throw*: rows silently routed to the wrong
  shard, authoritative in the wrong engine. The encode costs one serialization the owning shard
  redoes; bulk's advantage is transaction overhead, not encoding, so paying it twice is noise.

- **Each receiving shard re-resolves every row, unconditionally.** A forwarded group is single-shard
  by the hub's reckoning, and the hub's reckoning is exactly what can be wrong — a drifted shard
  map, a strategy that differs between hub and node. It is tempting to lean on the shard-span check
  here, which does include the executing shard in what it compares; two things make that not enough.
  `Cluster:ShardSpanCheck` defaults to `DebugOnly`, so in a Release cluster — the only kind with a
  bake to run — it is off. And a spatial strategy's `MayCommit` deliberately admits the seam, so a
  row a band's depth across the line is admitted by design. The guard that would catch a misroute is
  absent exactly where it would be needed, so the receiver checks for itself, and refuses the whole
  group naming both shards.

- **`[AutoInc]` is allocated by the owning shard**, never by the hub, so ids keep their
  originator prefix and two shards allocating "the first row" cannot collide. What travels is the
  hub's routing preimage plus the list of columns the caller actually supplied; the shard
  reconstitutes the caller's row from the two and stages it through the ordinary bulk path.

**Bulk does not create shards by default.** `EnsureShard` creates on demand, so a world generator
touching thousands of shard keys would otherwise turn one POST into thousands of shards, their
originators, and their data directories. Reaping exists now, but it is a deliberate operator action
rather than something that happens on its own, and code is revertible where durable directories are
not. A batch routing to a shard that does not exist is refused **whole and before any engine
writes**, naming the shards to pre-declare with `MelangeClusterCoordinator.EnsureShard`. Set
`Bulk:CreateShards` to accept create-on-demand; the hub then creates *and opens* every missing
destination up front, because a shard's owner learns of an assignment on its next heartbeat and a
bake creates and writes in the same breath.

**Re-posting a partly-applied bake is sound**, which is what keeps all of the above from needing to
be a distributed transaction: rows are upserts and `[AutoInc]` is originator-prefixed, so the
results array only has to be good enough to tell an operator what landed.

One thing to keep an eye on: this makes the hub a **data path**. It is a control plane plus
`Global`/`Replicated` data the rest of the time, and pushing tens of MB of bake traffic through it
makes it a throughput participant, which is the assumption [ROADMAP.md](ROADMAP.md) leans on when it
defers sharding the hub. Two honest caveats on the current implementation: the hub **buffers the
whole batch**, since the endpoint parses the request body into rows before anything is routed, and
it forwards groups **one at a time**, so a batch spanning many shards pays them in sequence rather
than in parallel. Neither is inherent — the round-trip count is the number of destination shards
rather than the number of rows, and a bake is rare — but both are the first things to change if hub
load or bake wall-clock ever becomes interesting.

## Handoff

Two shapes, following from the strategy:

- **Explicit** (instancing, portals, zone transitions): the transition is a discrete player action with a
  natural pause. Freeze, transfer, resume. Simple, and no overlap machinery required.
- **Continuous** (open world): the destination node begins streaming border chunks before the player
  arrives, the player's partitioned rows transfer, then the origin drops the band. Seamless, and the
  reason interest overlap exists.

Continuous handoff shipped in phase 10 on top of phase 09's saga, and its moving parts are worth naming
because each is the answer to a specific failure mode:

- **The origin decides** (settled). Its committed rows are the only trusted position — the client's claimed
  position never is, and the gateway cannot see positions at all. A boundary monitor per owned shard assesses
  every committed write of an anchored entity (`IMigrationAnchors`): entering the band notifies an
  *approach* (the gateway pre-opens the destination session on it); crossing past the margin requests a
  transfer. A sweep re-signals standing strays, so an entity that stops just past the margin after a
  rate-limited trigger is never stranded.
- **Hysteresis is layered** (settled): the margin (`Cluster:HandoffMarginChunks` — after a transfer the
  entity must walk back through the whole margin before the reverse can fire), the hub's per-entity rate
  limit (`Cluster:HandoffMinIntervalMs`), and a local notify cooldown. Pacing across a boundary triggers a
  bounded number of transfers, never one per step.
- **The gateway swap is invisible** (settled: mid-handoff reducer calls are *queued*). From saga start the
  gateway holds the client's shard-routed calls; at the destination-authoritative moment — after the import
  is durable, before the release is requested — the saga synchronously lets the gateway mute the origin (so
  the release's row deletions never reach the client), then the gateway re-issues the client's shard
  subscriptions on the destination and flushes the held calls in order. Re-subscribing under an existing id
  re-scopes it: the destination's initial set (border band included, which is why the terrain behind the
  player is already there) atomically replaces the client's cache. No disconnect, no resync error, no gap.
  The trade: those calls wait out the transfer window, and a wedged transfer caps the queue with a retryable
  error.
- **One link per gateway and node** (phase 31; `Cluster:GatewayUpstream`, default `Shared`). The gateway
  reaches a shard node over one websocket, `{Transport:Path}/mux`, that carries every player's session to
  that node as a stream of its own, each authenticated by its own Hello exactly as before. A handoff opens a
  session on the destination's link, not a connection, so it costs no local port and leaves nothing in
  TIME_WAIT; per-player sockets churned one connection per handoff, which at 1,200 players held most of a
  gateway host's ephemeral ports and made swaps wait seconds for a connect. Each session has its own flow
  control (a 256 KiB window per direction), so a slow client backs up only its own session and the node's
  slow-consumer handling applies to it as before; no player can stall the link. A link that drops reads as
  every session on it dropping, the same as the node dying. A link batches what is queued into one
  websocket message, and the gateway keeps `Cluster:GatewayLinksPerNode` (default 4) links per node, new
  sessions taking them in turn, so no node's traffic waits on a single writer. `PerSession` keeps the old one-socket-per-player
  shape (`{Transport:Path}/shard/{shardKey}`) as a fallback; nodes serve both.
- **The saga's steps do not wait for the thread pool** (phase 36). A node answers the freeze, import,
  release and abort on a few dedicated threads (an eighth of its logical processors, from 2 to 8), and the hub resumes
  the saga on its own after each answer, so a step's round trip is the step's work, not a wait in a pool
  queue that held thousands of items under load. Everything else on the node link stays on the pool. If
  every handoff thread is stuck in one step for over 2 s, queued steps fall back to the pool (EventId 1773)
  rather than wait. The steps run application code there: `IHandoffSet.Collect` on the origin and
  `IShardTransferListener.OnTransferred` on the hub should return quickly.
- **Expected refusals are typed `transient`, never `internal`** (settled: [#22](https://github.com/tyler-loy/MelangeDB/issues/22)).
  The guards that fire for conditions the cluster itself designed — a row frozen mid-handoff, a write routed
  to a border copy just after the shard map flips, a fenced node awaiting re-registration — reach the client
  as error code `transient` carrying the precise reason, and the server logs nothing: a seam walker crossing
  shards is the product working, and an error log per unlucky crossing is noise that trains operators to
  ignore the log. The retry contract is named on the client as `MelangeCallException.IsTransient`: retry the
  call unchanged on the next tick. `rejected` stays reserved for what reducer code itself decided; `internal`
  for genuine faults, which still log.
- **A commit that outlived its lease is `outcome_unknown`** (phase 30 step 2a). The lease is checked before
  the append and again after the record is durable, before the caller hears anything. A node that paused in
  between (a long GC, a stalled disk) may have been declared dead, and the shard's next owner may have cut the
  log before the record, so the write may or may not be history. The client gets `outcome_unknown`
  (`MelangeCallException.IsOutcomeUnknown`), deliberately not `transient`: a transient refusal promises
  nothing was applied, and this one can't. Read current state before retrying a call that is not idempotent.
  Bulk ingestion keeps its retryable error, because bulk rows are upserts.
- **Stale origins cannot transfer** (defense in depth, each independently sufficient for its case): the hub
  drops a request whose sender is not the entity's recorded owner (1722); a freeze refuses to collect
  borrowed rows and aborts on an empty transfer set; the monitor never signals frozen or borrowed rows. A
  saga built on a stale copy would re-import the past over the present — the one lesson of this phase's
  hardest bug.
- **Creatures transfer on crossing** (settled: ownership-transfer, not don't-chase). A creature chases by
  reading its target's border copy — pathing toward a player in the next shard needs only the band — and
  when it crosses, it migrates immediately (no margin: its AI only ticks rows resolving to its own block, so
  a margin would leave it standing unticked at the line). Scheduled AI ticks the shard's own entities and
  must skip rows resolving elsewhere — the read-only guard makes a violation loud, and one throwing row
  would abort the whole tick.

Either way, transfer is the one unavoidable distributed transaction: the player must not be writable on
two nodes at once, and must not vanish if a node dies mid-transfer. It runs as a small saga — *freeze on
origin → append on destination → confirm → release on origin* — recoverable because both logs record
their half, so an interrupted handoff replays. A fencing token prevents a wrongly-suspected-dead node
from continuing to write a player it no longer owns.

Three consequences of "recoverable from both logs," shipped in phase 09 and worth stating because each is
the fix for a silent failure mode:

- **Live saga markers pin log truncation.** A pending freeze pins the origin's log from the marker onward;
  an import pins the destination's log until the origin is known settled. Without the pin, the shard's own
  routine snapshot could erase the marker mid-transfer — a restarted origin would silently unfreeze a
  half-transferred player, and a restarted destination would answer "never imported" while holding the rows:
  two owners either way. The pin is bounded, because every saga resolves.
- **A reconciler, not just crash recovery, resolves stranded sagas.** Each shard node periodically resolves
  every saga half it holds: a pending freeze asks (via the hub) whether the destination's import became
  durable — release if yes, abort if definitively no, wait otherwise — and an unsettled import asks whether
  the origin's freeze is still pending, settling (and unpinning) once it is not. Every step is idempotent,
  which is what makes it correct across any combination of crashes, and an in-flight saga always answers
  "wait" so the reconciler never races its own coordinator.
- **An unknowable import failure leaves the player frozen, deliberately.** If the import request times out
  or the link dies, the destination may or may not hold the import — an ack lost in transit looks identical
  to a dead node. Aborting blind could mint two owners, so the freeze stays (the player is writable
  *nowhere*) until the reconciler learns the truth from the destination's log. Unavailable beats duplicated.
  Only an error *reply* from the destination — a definitive "did not happen" — aborts immediately.

### Cross-shard interaction, in priority order

Settled in phase 10, and the order is the design:

1. **Co-locate, then transact locally.** Interaction in a game is proximity-gated — you trade with someone
   adjacent, you attack what's in range — so interacting entities already share a shard and the transaction
   is one ordinary local commit with zero per-transaction cross-node messages (asserted by counting them).
   This covers nearly everything and is why spatial sharding is tractable at all.
2. **Ownership transfer** for an entity crossing a boundary — the handoff protocol with a different entity
   class (a creature chasing, a vehicle driven across).
3. **A saga over the event bus** for the rare genuine remote case. The initiating shard commits its half
   locally and publishes the fact; a hub-side handler drives the remote steps with
   `MelangeClusterCoordinator.ExecuteOnShardAsync` — each step one ordinary local transaction on the owning
   shard, fencing-checked — and compensates on a definitive failure. **Eventually consistent, explicitly not
   ACID**: between a debit and its remote credit (or compensating refund) the value is simply in flight, and
   delivery is at-least-once, so steps must be idempotent-enough for the game's semantics. If a flow cannot
   tolerate that, the answer is placement (put the tables together), not a distributed transaction.
   (An undecided proposal against this line, for flows placement cannot fix, is
   [idea-bin/distributed-reducers.md](idea-bin/distributed-reducers.md).)

One structural rule falls out of how re-homing works: **`ShardBy` must not be the primary key** (compile
error MELANGE0018, mirrored at schema registration). Handoff rewrites the row's `ShardBy` column while the
stored row key — the encoded primary key — stays fixed; a primary-key shard column would silently diverge
from its key on the first transfer. The shard id is its own column.

## What holds regardless of strategy

- **Each shard is internally single-writer** — one serialized transaction loop, one commit log, exactly
  the semantics that make reducers pleasant. Multi-writer is a property of the *cluster*. The reducer
  programming model does not change. The lock behind that loop covers each whole reducer body, not just
  its commit ([DESIGN.md §4](DESIGN.md)), so a slow reducer stalls writes for its shard — which is also
  the good news: it stalls *only* its shard, and sharding is what turns one global write stall into a
  local one.
- **One commit log per shard.** No global total order across the cluster — only per-shard order plus
  causal ordering via handoffs and the event bus. You cannot ask "what was the whole world's state at
  instant T." Games don't need that; ledgers do. Accepting it is what makes writes scale.
- **`[Unique]` is a single-writer guarantee.** A unique index is enforceable only inside one shard's
  writer, so unique columns are restricted to non-partitioned tables (`Global`, `Replicated`, `Local`) —
  a compile-time diagnostic, not a runtime surprise. A globally-unique *claim* over partitioned data
  (player names) lives in a small `Global` claims table on the hub. `[AutoInc]` stays coordination-free
  for the same structural reason: its contract is unique-not-dense, so each shard allocates from an
  originator-prefixed range and no cross-shard sequence exists.
- **A shard's originator is recorded in its own directory** ([#335](https://github.com/tyler-loy/MelangeDB/issues/335)).
  The shard writes `melange.originator` beside its log the first time it opens, and opens only under that
  originator. It writes one only when no other shard directory under `Cluster:ShardDataPath` records the
  same number. Backups carry the record. So the membership store is never the only copy: a hub that lost it
  (restored from a cluster archive, an in-memory store restarted, a Postgres store restored from an older
  backup) learns every recorded originator from each node's registration, and from any open a record
  refused, instead of minting them again in first-visit order. The cost is a heartbeat's delay before such
  a shard first opens after the hub forgot.
  With `Cluster:ShardStorage = AzureBlob` (not shipped in 0.6.0) the records are in the storage account, not in any one
  node's directories, so both reads go there: a node reads every shard's manifest as it registers and as a
  new shard first opens. A new record is stored before the shard's engine opens, and the originator is also
  reserved with a create-if-absent blob (`originator/{n}`), so two new shards cannot pass the check at once.
  A reservation is never removed, a reaped shard's included.
- **Scheduled reducers partition with their rows.** Timers are rows (DESIGN.md §3), so a timer fires on
  whichever node owns its shard — no global timer wheel, no leader election. The reference workload's single
  global `CreatureAiTick` row becomes one row per shard, and the hand-written "only chunks near a player"
  filtering becomes implicit in the partition.

  The mechanism is `Placement.Local`, which a scheduled table always has (declaring another is compile error
  MELANGE0022). That reads like "one per cluster" and is the opposite: a shard node runs one engine per shard
  it owns, and a timer is a row in *that* engine's log, so node-local on a per-shard engine is shard-local.
  One declared timer table is one independent timer set per shard.

  **Those rows have to be seeded, and only the shard itself can do it.** A shard is created the first time a
  session resolves to it, and its engine opens empty; no application code holds a handle on it. So a
  shard-executed **`[Reducer(ReducerKind.Init)]`** fires once inside each shard's fresh engine, before its
  scheduler starts — the hook the first player to walk into a never-visited block depends on. Without it that
  block's shard serves reads and writes correctly and simply never ticks: creatures inert, nothing growing,
  nothing decaying, no error anywhere. Fresh is "the log has no head", so reassignment and restart recover
  rather than re-seed, while a crash between creating a shard and its first commit still seeds on the retry.
  A shard that opens holding no rows in any scheduled table is logged as a warning (EventId 1723) — the state
  is almost always a seeding mistake, and it is otherwise completely silent.
- **A replication gap that truncation erased is bootstrapped, never skipped.** A node whose replica cursor
  fell below the hub log's truncation base (down while the hub snapshotted) cannot be served from the log —
  the gap's records are gone. The hub sends the full current `Replicated` state at one LSN instead
  (EventId 1711), and the node applies it as upserts *plus deletion of local rows absent from the snapshot*,
  because a pure upsert bootstrap would resurrect rows the hub deleted during the gap. The same rigor the
  Postgres tier's phase 08 bootstrap established; silently resuming past a truncated gap is the bug class
  both exist to kill.
- **A shard serves only once its `Replicated` tables have caught up** ([#283](https://github.com/tyler-loy/MelangeDB/issues/283)).
  Opening a shard, its node pulls the hub's `Replicated` records from the shard's own cursor up to the hub's
  head (or a reset, as above, when the hub has truncated past it) before the shard joins the node's shard
  set. So when a shard appears in the load view, takes a routed call, or accepts a handoff import, it holds
  every `Replicated` row the hub had committed when it opened. Writes after that reach it by the stream, one
  hop behind the hub, like every other shard. EventId 1763 records each catch-up and how long the open
  waited for it.
- **Policies evaluate where the subscription fans out, and may read only tables present there** (settled,
  phase 09). Subscription fan-out for a `Partitioned` table runs on its shard node, so a row policy there may
  read `Replicated`, `Partitioned`, and `Local` tables; a read of a hub-only `Global` table fails loudly with
  the fix in the message rather than answering empty. The flagship "admins see everything" policy reads an
  `AdminIdentity` table — which is exactly the small, bounded, read-mostly shape `Replicated` exists for.
  DESIGN.md §7's "policies may freely read private tables" carries this placement qualifier now: private is
  not the constraint; placement is.
- **Reducers touching only `Global` and `Replicated` tables are hub-executed** (settled, phase 09). The
  execution site is resolved at compile time from the body's table touches into the reducer descriptor —
  `Hub` when every touch is `Global`/`Replicated`, `Shard` otherwise, including bodies the analysis cannot
  see through (which fail loudly on the shard if they were really hub-shaped, with
  `[Reducer(Site = ReducerSite.Hub)]` as the stated fix). The gateway routes calls by it.
- **Producers follow the same rules** (phase 26). A producer reading only `Global` and `Replicated`
  tables runs on the hub, against a view pinned on the hub's engine; one reading `Partitioned` rows runs
  on the caller's shard, against that shard's engine; `[Producer(Site = ...)]` overrides, and an opaque body
  goes to the shard. The gateway speaks protocol version 3 and routes `CallProducer` frames exactly as it
  routes reducer calls — shard-bound ones are held through a handoff and replayed on whichever side ends up
  authoritative, because a view pinned on a shard mid-transfer would read a world about to be released.
  An archive table is `Global`, so a producer that merges hot rows with archive history through
  `IArchiveReader` is hub-site whenever its hot rows are `Global` too, as the wallet's are.
- **A shard may itself be replicated** (Raft across nodes) for HA later, independently of this design.

## Running a cluster locally

A hub and two shard nodes are three processes of one host, each with a role, a node name, the shared
secret, the hub's node-link address, its own public address and the shared shard directory. Getting
them consistent by hand is error-prone, so [ASPIRE.md](ASPIRE.md) does it from an Aspire AppHost:

```csharp
var cluster = builder.AddMelangeCluster("world").WithPostgres(postgres);
cluster.AddHub<Projects.Game>("hub");
cluster.AddShardNodes<Projects.Game>("shard", count: 2);
```

Each method sets the ordinary `MelangeDb:Cluster:*` keys above as environment variables. It is for
local development: publishing shard nodes refuses, because the shared `ShardDataPath` needs storage
every node can reach, which a generated deployment does not provide. `WithAzureBlobShardStorage` and
`WithAzureFilesShardStorage` keep the shards in Azure instead, with a directory of its own per node;
publishing still refuses, since the rest of a deployment is not built.
`samples/MelangeDB.Sample.AppHost` runs one, and with `Sample:ShardStorage=AzureBlob` keeps its shards on Azurite.

## Two axes of scale, not one

Sharding alone does not solve the N² memory problem — it re-bills it as more machines. The world's cost
has two terms that grow differently:

| Term | Grows with | What it is | Fixed by |
| --- | --- | --- | --- |
| **Cold world** | **Area (N²)** | Terrain, flora, water, LOD blobs — ~24.6k chunk rows, nearly all far from any player | **Paging** (DESIGN.md §8) |
| **Live simulation** | **Player density** | Creatures, combat, buildings being ticked | **Sharding** (this doc) |

The reference workload's own creature-tick code already says it: *"everything else in the world is inert,
which is what makes a persistent world-wide population affordable."* Most of a 10km world is cold at any
instant.

Doubling that world to ~20km means 314×314 = 98,596 chunks, 4× the memory — the wall you hit. (It also
overflows `ushort ChunkId`, since `cx * 157 + cy` tops out at 65,535; the key encoding widens regardless.)
Paging is what lets one node own a shard far larger than its RAM. **Paging ships first** — it attacks the
bigger term and needs no coordination layer at all.

## Open questions

- **Shard assignment and rebalancing.** Static assignment shipped in phase 09: shards are created at
  runtime, assigned least-loaded-first by the hub's membership store, and reassigned only on node death
  (fencing tokens bumped; the new owner recovers the shard from the shard's own log, on shared storage or
  from the [storage account](#shards-on-azure-blob-storage-not-shipped-in-060)).
  **The assignment half is design-settled, not built:** load-following ships as *fixed shard boundaries,
  dynamic shard → node assignment* — heartbeat-carried load metrics, a hub-side rebalance loop, a graceful
  drain (the node-death path minus the death), and a provisioner seam for obtaining capacity — see
  [docs/design/elastic-rebalancing.md](design/elastic-rebalancing.md). Dynamic *splitting* (a quadtree
  subdividing under load) stays deferred: it's a substantial subsystem, its customer narrows to workloads
  whose load concentrates inside a single registered shard, and choosing fine-enough boundaries up front
  turns "split the hot region" back into reassignment. Instancing sidesteps all of it — another reason it
  shipped first.
- **The hotspot ceiling is strategy-dependent, and worth telling users plainly.** Spatial partitioning
  cannot split a single crowded location; instancing can. A developer choosing a strategy is choosing
  which failure mode they get. **Measured in phase 10, re-measured for phase 17's group commit**
  (in-process, one crowded shard on a real shard node — engine, guards, and durable log in the path;
  100 players in one chunk, movement reducers over a 2 s window; Windows 11 dev machine with NVMe,
  Release build, each row measured in isolation on the same day — absolute numbers are the machine's
  and drift with it, which is why all three are re-measured together; the methodology and the live
  measurement are `HotspotMeasurementTests`):
  - Under the default `CommitLog:FsyncPolicy = OnCommit` with a **single sequential caller**, one shard
    sustains **~500 commits/s** — each commit pays the disk's full fsync, ~25 players in one square at a
    20 Hz per-player update budget. This row is the phase-10 measurement re-run, and group commit leaves
    it unchanged by design: a lone caller fsyncs for itself at the old inline latency.
  - Under the same per-commit durability with **16 concurrent callers** — the shape a real crowd has,
    since every player's reducer arrives on its own transport thread — the same shard sustains
    **~4,000 commits/s at a mean of 8 commits per fsync** (phase 17's group commit: while one caller's
    fsync is in flight the others run their bodies and park, and the next flush covers them all).
    ~200 players at 20 Hz, ~400 at 10 Hz. Every commit is still individually durable before its call
    returns; the disk does the same work per flush and answers for eight commits instead of one.
  - Under `FsyncPolicy = Interval` (50 ms), the shard sustains **~12,000 commits/s** — the serialized
    transaction loop's own ceiling, with no durability wait at all. ~600 players at 20 Hz, ~1,200 at 10 Hz.

  Run the measurement on your hardware; the shape holds even where the numbers move. The point of publishing
  it: the per-commit-fsync ceiling is no longer the arithmetic of one fsync per commit — it is the disk's
  flush rate times however many commits contention packs behind each flush — but a crowded location is
  still one shard on one node by construction, and *no cluster size changes any of these numbers*.
  Choosing spatial partitioning is choosing this ceiling; instancing trades it for the inability to have
  one shared world.

  These are the *commit loop's* ceilings, measured in-process on purpose. The full path — real clients,
  real sockets, subscriptions fanning every commit out to every subscriber on the shard — hits a different
  and lower wall first: delta fan-out, which grows with the *square* of players per shard. That path is
  measured by the standalone load-testing tool, with numbers and methodology in
  [LOAD-TESTING.md](LOAD-TESTING.md).
- ~~**Cluster membership.**~~ **Settled in phase 09: Postgres-backed, not Raft.** The ownership registry —
  nodes, per-shard owner, fencing token, and originator id — lives in the hub's own Postgres
  (`AddPostgresClusterMembership()`; without it, `melange.membership.json` beside the hub's commit log; in-memory
  for tests), the hub is its sole writer, failure detection is
  heartbeat silence past `Cluster:FailureTimeoutMs`, and a dead node's shards reassign under bumped fencing
  tokens while the suspect self-fences on the same clock. See docs/road-to-0.1/plan-phase-09.md for the rationale.
- ~~**Client protocol during dual attachment.**~~ **Settled in phase 09: the dual attachment is
  server-internal.** The wire protocol stays one socket, one session; the gateway owns the hub-plus-shard
  mapping and the client never learns it. See docs/road-to-0.1/plan-phase-09.md.
- **Does the hub shard?** For a very large deployment the hub's `Global` tables become the ceiling. Since
  they're the Postgres tier, the answer is probably "Postgres's problem, not ours" — but it needs saying.
  Explicitly out of phase 09's scope; still open. That answer only covers hubs whose `Global` tables are
  on the relational tier; an identity-sharded shape for the rest, and the measurement that would reopen
  it, is [idea-bin/identity-sharded-hub.md](idea-bin/identity-sharded-hub.md).
