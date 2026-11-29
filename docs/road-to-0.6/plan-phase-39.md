# Phase 39: shard storage on Azure Blob

**Status:** building (2026-11-28); the [decisions](#decisions) were taken as leaned when the owner
asked for the build, and are the owner's to change. The owner asked for
it once phase 38 made a local cluster one command, so an emulated storage account is one more line
in an AppHost. This moves the Azure half of
[idea-bin/object-storage-driver.md](../idea-bin/object-storage-driver.md) into a phase. That entry's
reopening trigger (a deployment without shared storage, plus a measured latency and bill) has not
fired. The measurement it asks for is step 0 here.

## Why

A shard node's directory must be reachable by whichever node owns the shard next
([CLUSTERING.md](../CLUSTERING.md#node-roles-hub-and-shard)). Today that means a shared or
re-attachable filesystem, which brings three problems:

- **Deployment:** a platform without one can't run a cluster. Phase 38's AppHost refuses to publish
  shard nodes for this reason.
- **Durability:** the share is a single point of failure
  ([design/shard-ha.md](../design/shard-ha.md)).
- **Fencing:** a filesystem can't reliably stop a paused old owner from writing. Phase 30 fences by
  ignoring what the old owner writes past a cut.

With Azure Blob as the shard's system of record, each node needs only local scratch disk, and the
storage itself refuses a stale writer.

## What exists

- **No storage interface.** The idea entry says the driver plugs into one from phase 30. Phase 30
  [did not build it](../road-to-0.4/plan-phase-30.md): with one filesystem behind it, it would have
  been a second name for the same file calls. `LogSegments` (one log file per ownership term, plus
  a manifest of cuts) is the seam it named.
- **File access is spread out:** about two dozen files in Core and Cluster call file APIs directly.
- **What a shard's directory holds**, and so what has to live in the account:

| What | Written | By |
| --- | --- | --- |
| Commit log segments, `melange.segments`, `melange.base` | every group commit; on open; on truncation | the owner |
| Snapshot | every `Snapshots:IntervalTransactions` (100,000) or `IntervalBytes` (256 MiB) | the owner |
| `melange.epoch`, `melange.lineage`, `melange.shape`, `melange.originator` | rarely | the owner, restore |
| `melange.events.json` (event checkpoints) | after each delivered event | the owner |
| Dead letters | on a failed event | the owner |
| `border-from-{n}.cursor`, `borrowed.sidecar`, `replica.cursor` | on border and Replicated traffic | the owner |

  Others read it too: a warm replica tails the log, the hub's cluster backup reads every shard
  directory, `ShardOriginators` lists them (#335), and the offline tools (backup, restore, restore
  check, inspect) work on them.

- **The hub's own log is not shard storage.** The hub stays on a local durable disk. This phase
  does not change that.

### What the emulator does, checked before designing

Azurite 3.38.0, with `Azure.Storage.Blobs` 12.30.2, on 2026-11-28:

| Call | Result |
| --- | --- |
| Append Block at the expected position | accepted |
| Append Block at a stale position | 412 `AppendPositionConditionNotMet` |
| Append Block after the blob is sealed | 409 `BlobIsSealed`, with or without conditions |
| Seal twice | accepted (idempotent) |
| 8 writers racing for one position, 50 rounds | exactly 50 accepted, one per round |
| Create with `If-None-Match: *` over an existing blob | 409 `BlobAlreadyExists` |
| **Unconditional** create over a sealed blob | **succeeds, and the blob is empty and unsealed** |
| Replace a block blob with a stale `If-Match` | 412 `ConditionNotMet` |
| Append with no lease ID after a lease is broken | **accepted** |

**A real account does the same.** Step 0's probe repeated the table on a Standard and a Premium
block blob account in East US on 2026-11-28: every row matched, and so did one more that matters
most: while 4 writers appended, another client sealed, and in 20 of 20 rounds every accepted append
was in the blob and nothing landed after. What a takeover's parts cost there:

| | Standard | Premium |
| --- | --- | --- |
| Seal, p50 / p99 ms | 4.3 / 6.6 | 2.8 / 3.3 |
| Replace the manifest, p50 / p99 ms | 5.9 / 15.3 | 4.4 / 5.1 |
| Download a sealed 256 MiB segment | 180 MB/s | 296 MB/s |

Append latency is still being measured.

From the documentation: an append blob takes at most **50,000 appends**, of up to 4 MiB each (100
MiB in preview).

## Design

### A local working copy; the blob is the system of record

The owner keeps writing its log to **local disk, exactly as today**. What changes is what
"durable" means: instead of an `fsync`, the group flusher appends the newly written bytes to an
append blob and waits for the service to accept them.

- **Why this shape:** `FileCommitLog`'s indexing, recovery, reading and compaction work on local
  files unchanged. The change is confined to flushing, opening, publishing a snapshot, truncating,
  and the small files.
- **Group commit maps onto it directly.** One append is in flight per shard, and everything written
  meanwhile goes in the next one, as with `fsync` today. A batch over 4 MiB is split.
- `DurableLsn` means "accepted by the storage account". Reducer replies, subscription deltas and
  replica ceilings already wait on it.
- Nothing local is trusted after a restart: the shard is materialized from the account again.

### The fence: seal, append position, and one manifest

- **One manifest blob per shard**, replaced only with `If-Match`. It holds the owning term, the
  log's base LSN, the ordered segment list with their cuts, and the current snapshot's name. It is
  the only pointer that matters.
- **Opening under term *t*:**
  1. Read the manifest. Refuse if its term is above *t*.
  2. **Seal** every segment that isn't sealed. From here an old owner's append fails with
     `BlobIsSealed`, and the segment's length is final.
  3. Download the segments, cut each at its last whole record, and create the new segment.
  4. Replace the manifest with `If-Match`. If that fails, re-read: a higher term means this node
     is fenced; the same or lower term means seal what appeared and try again.

  **Every acknowledged append happened before the seal, so the new owner reads it.** No append is
  accepted after it.
- **Appending** carries the expected position. A lost response is safe to retry: a 412 followed by
  a length and content check says whether the first try landed.
- **No append is made to a segment until a manifest naming it has been committed.**
- **Every create uses `If-None-Match: *`.** An unconditional create would reset a sealed segment,
  as the table shows. A test fails if any code path creates without it.
- **No blob leases.** They need renewing, and a writer without a lease ID is accepted once the
  lease is broken, so they would not fence anything the seal doesn't.

### Segments roll by size, not only by term

At 50,000 appends a blob is full: about 40 minutes at 20 appends a second, a few minutes at 200.
So a term has many segments, `log/{term}/{sequence}`, rolled well before the limit, after a byte
size, and after each snapshot (so truncation has something whole to delete). The next segment is
created and committed to the manifest before the current one fills, so a roll doesn't stall
commits. Materializing concatenates a term's segments into the local `melange.log.{term}` that
`LogSegments` already reads.

### Snapshots, truncation and the small files

- **Snapshot:** upload to an immutable name, `snapshot/{term}/{lsn}`, then point the manifest at
  it. A stale owner's upload is orphaned, never adopted.
- **Truncation:** remove segments from the manifest first, then delete them. A stale owner can't do
  the first, so it never does the second.
- **Rarely written** (epoch, lineage, shape, originator): in the manifest, or immutable blobs it
  names.
- **Often written** (event checkpoints, border and replica cursors, borrowed rows): one blob **per
  term**. A new owner reads the newest at or below its term and writes only its own, so a stale
  write lands in a blob nobody reads. **Each is uploaded at most once every few seconds** (leaning:
  5 s), latest wins. Coalescing alone is not enough: at a few milliseconds a write, files saved on
  every delivery would be written as often as the log and multiply the bill. A cursor that lags only
  means redelivery or a re-subscribe; whether the borrowed rows may lag has to be checked in the
  build, and if not, they are written through.
- **Truncation must use the uploaded event checkpoint**, not the one in memory. Otherwise a crash
  could leave a cursor below the log's base.
- **Dead letters:** an append blob per term.

### `FsyncPolicy`

The policy means what it means today, with "durable" read as "accepted by the account".

- **`OnCommit`** (the default): commits wait for their append. Appends are at least
  `MinAppendIntervalMs` apart.
- **`Interval`**: commits don't wait; what has built up is appended every
  `CommitLog:FsyncIntervalMs`. The bill is set by the interval, not the storage's speed. A node
  failure loses up to one interval, **and so does a mere process crash**, which on local disk loses
  nothing, because a restarted node trusts only the account.
- Under `Interval` the engine's `DurableLsn` is the head. **A replica must instead be held to what
  has been uploaded**, or it could be ahead of the log it is about to own. Event cursors and
  truncation likewise.
- What a client that saw lost commits does on reconnecting to the new owner has to be checked and
  tested in the build.

### Warm replicas

A replica downloads new bytes only when the hub's ceiling (the owner's durable LSN) passes what it
has, at most a few times a second. Today's 50 ms poll would be 20 requests a second per shard for
nothing. Its local copy holds only bytes it downloaded, so promotion can keep it: seal, fetch the
tail, continue.

**Without a warm replica, failover time grows with the shard's size**, because the new owner
downloads the snapshot and the log since it. Step 3 measures this.

### What it costs to run

Every append is a billed write. List prices from Azure's retail price API, East US, LRS,
2026-11-28: $0.05 per 10,000 writes on Standard (hot), $0.0175 on Premium block blob. Assuming
an append bills as a write, one shard that appends all month costs:

| Appends per second | Standard | Premium | Premium, 16 shards |
| --- | --- | --- | --- |
| 10 | $131 | $46 | $736 |
| 20 | $263 | $92 | $1,472 |
| 200 | $2,628 | $920 | $14,717 |

**Batching by contention, as `fsync` does, makes the bill depend on latency:** with one append in
flight, a busy shard appends as fast as the storage answers. At 5 ms that is up to 200 a second.
Faster storage would cost more, so the driver needs a **minimum interval between appends**
(decision 4). Idle shards append nothing.

### When storage is slow or down

- An append is retried with backoff, which the position condition makes safe. Commits wait.
- Past a deadline (leaning: `Cluster:FailureTimeoutMs`) the commits fail and the log is poisoned,
  as on a failed `fsync`: whether the last append landed is unknown, and reopening finds out.
- A `BlobIsSealed` means the shard has a new owner: stop at once.
- `melange-log` health covers it, with append latency and retry metrics beside it.
- **A node that can't reach storage while its heartbeats still arrive** must not keep the shard.
  How it hands the shard back is to be settled in step 3.
- An outage of the account itself stalls every shard, and no failover helps.

### The interface

`IShardStorage`, designed against both implementations at once, which is what phase 30 said it
would need:

- append to the live segment and wait until durable;
- open for a term (seal, materialize), roll, truncate;
- publish and fetch a snapshot;
- read and write the small files;
- list, inventory and delete shards;
- follow (for a replica) and read (for backup).

The filesystem driver is today's behaviour and stays the default. The Azure driver ships in its own
package, `MelangeDB.Storage.AzureBlob`, so no one else pays for the Azure SDK.

### Configuration

Names to confirm; each goes into [CONFIGURATION.md](../CONFIGURATION.md) with the code.

| Key | Meaning |
| --- | --- |
| `Cluster:ShardStorage` | `FileSystem` (default) or `AzureBlob`, the same on every node |
| `Cluster:AzureBlob:ServiceUri` | the account, authenticated with `DefaultAzureCredential` (managed identity) |
| `Cluster:AzureBlob:ConnectionString` | instead of the URI; for the emulator, or where identity isn't available. A secret |
| `Cluster:AzureBlob:Container` | created if missing |
| `Cluster:AzureBlob:Prefix` | lets several clusters share a container |
| `Cluster:AzureBlob:MinAppendIntervalMs` | under `OnCommit`, the shortest time between two appends on a shard (default 50): the bill against commit latency |

With `AzureBlob`, `Cluster:ShardDataPath` becomes a node-local working directory and must **not**
be shared. `CommitLog:FsyncPolicy = OsBuffered` and `CommitLog:GroupCommit = false` are refused at
startup.

[THREAT-MODEL.md](../THREAT-MODEL.md) gains a boundary: whoever can write the container controls the
data.

### Tools and moving between drivers

The offline tools keep working on directories. Two CLI commands connect them: **pull** a cluster's
shard storage into a directory, and **push** a directory into an empty container. Push is also how
an existing cluster moves to Azure: stop it, push its `ShardDataPath`, change the configuration,
start. Push refuses a container that already holds a shard.

### Aspire

`WithShardStorage(blobs)` on the cluster resource takes any connection-string resource, so
`MelangeDB.Aspire.Hosting` gains no Azure dependency:

```csharp
var blobs = builder.AddAzureStorage("storage").RunAsEmulator().AddBlobs("shards");
var cluster = builder.AddMelangeCluster("world").WithShardStorage(blobs);
```

Each node then gets its own working directory instead of the shared one.

## Test plan

- **One storage suite, run against both drivers:** append, reopen, torn tails, roll, truncate,
  snapshot, every small file, listing and reap.
- **The fence, adversarially:** two owners writing at once; an old owner paused at each step of a
  takeover, then resumed; a roll racing a takeover; truncation racing one. Every acknowledged
  commit must be present, and no stale write visible.
- **Fault injection** between the driver and the SDK: timeouts after success, 503s, dropped
  connections, an outage longer than the deadline. No commit lost, none applied twice.
- **The existing cluster tests** for failover, replicas, catch-up and handoff, also run on the
  Azure driver.
- **Azurite in PR CI** through Testcontainers, as the Postgres suite does.
- **The Aspire end-to-end test**, nightly: kill a shard node under load and check that its shards
  move and nothing acknowledged is missing.
- **The filesystem path doesn't slow down:** interleaved A/B runs across step 1.

## The changes, in order

0. **Measure on a real account** (needs an Azure subscription; the owner's to provide or run). The
   tool is [tools/MelangeDB.AzureProbe](../../tools/MelangeDB.AzureProbe/README.md), written and
   tried against Azurite on 2026-11-28; it has not yet met a real account. It is run from a VM in
   the account's region: append latency p50, p99 and p99.9 at 1 and 16
   writers, Standard against Premium block blob, and a month's request bill at the reference
   workload's commit rate. Repeat the emulator table there. For comparison, local group commit
   measured p90 19 ms ([phase 17](../road-to-0.2/plan-phase-17.md)).
1. **The interface**, with the filesystem driver only and no change in behaviour. A/B measured.
2. **The Azure driver:** append, takeover, roll, snapshot, truncation, small files, and the storage
   suite.
3. **Cluster:** replicas, originators, reap, the hub's backup, health, metrics, and failover timed
   by shard size.
4. **CLI pull and push.**
5. **Aspire:** `WithShardStorage`, the sample's option, and the nightly test.
6. **Docs:** CONFIGURATION, CLUSTERING, BACKUP, OBSERVABILITY, THREAT-MODEL, ASPIRE, RELEASING (a
   new package id), GLOSSARY and CHANGELOG.

Steps 1 and 2 can be built against Azurite while step 0 waits for an account. **The driver is not
called production-ready until step 0's numbers are in.**

## Decisions

1. *Where this goes.* Ships in 0.6, marked beta (owner, 2026-11-28). First taken as 0.7, since 0.6
   was built and waiting to be released and step 1 refactors the commit log's flush path; so step 1
   has to be behaviour-neutral and cheap on the filesystem path, which every 0.6 user gets. Beta
   means the package and docs say so, `IShardStorage` is documented as unstable, and a node logs one
   warning at startup when `AzureBlob` is selected. No `[Experimental]` attribute.
2. *Real-account measurement.* Taken: build against Azurite, and ship marked experimental if
   step 0 hasn't run. Without it there are no latency claims at all.
3. *Package and visibility.* Taken: `MelangeDB.Storage.AzureBlob`, with `IShardStorage` public
   but documented as unstable before 1.0, rather than internals shared with one package.
4. *Cost control.* Taken: `Cluster:AzureBlob:MinAppendIntervalMs`, defaulting to 50 ms (at most
   20 appends a second per shard). It adds up to that long to a commit; step 0's latency figures may
   move the default.
5. *Publishing from Aspire.* Blob storage removes the reason shard nodes can't be published.
   Taken: not in this phase. A deployed cluster also needs the node-link port, the secret and the
   public addresses worked out on a real target.
6. *S3.* Taken: not here. S3 has no append blob or seal, so its driver would be the idea entry's
   chunk objects with conditional writes behind the same interface. It stays in the idea bin, and
   the interface's operations must not assume append blobs.

## Not built here

- An S3 driver (decision 6).
- The hub's log in object storage, or hub HA.
- Deploying to Azure from Aspire (decision 5).
- Reusing a restarted node's local copy instead of downloading again. It is worth doing once
  takeover times are measured.
