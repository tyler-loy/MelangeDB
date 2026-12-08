# Phase 39: shard storage on Azure Blob

**Status:** built through step 4, and **not shipped in 0.6.0**, not even as a beta (the owner's
decision, 2026-11-30): under the game load the commit wait starves the .NET thread pool
([measured](#measured-2026-11-30-thread-pool-starvation-and-not-shipped-in-060)). The code stays on `main`, built and tested in CI, and unpublished until the
commit path is asynchronous. Steps 1 and 2 are [built](#built-steps-1-and-2) (2026-11-28),
[step 3](#built-step-3-the-cluster) (2026-11-29) and [step 4](#built-step-4-the-clis-push-and-pull)
(2026-11-29; its CLI command was taken out of the tool again before 0.6.0, the driver's push and pull
stay). [Step 5](#built-step-5-aspire), Aspire, is built (2026-11-29) and was frozen, unmerged, with the
 The
[decisions](#decisions) were taken as leaned when the owner asked for the build, and are the owner's
to change; decision 1 was changed on 2026-11-30. The owner asked for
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

Append latency, measured the same night, is [below](#measured-2026-11-29-append-latency).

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
package, `MelangeDB.Storage.Azure`, so no one else pays for the Azure SDK.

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
start. Push refuses a container that already holds a shard. As built:
[step 4](#built-step-4-the-clis-push-and-pull).

### Aspire

`WithShardStorage(blobs)` on the cluster resource takes any connection-string resource, so
`MelangeDB.Aspire.Hosting` gains no Azure dependency:

```csharp
var blobs = builder.AddAzureStorage("storage").RunAsEmulator().AddBlobs("shards");
var cluster = builder.AddMelangeCluster("world").WithShardStorage(blobs);
```

Each node then gets its own working directory instead of the shared one. As built, the method is
`WithAzureBlobShardStorage(blobs)`, with `WithAzureFilesShardStorage` beside it:
[step 5](#built-step-5-aspire).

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
   tried against Azurite on 2026-11-28, and run on real accounts on 2026-11-29 (the measured
   sections at the end). It is run from a VM in
   the account's region: append latency p50, p99 and p99.9 at 1 and 16
   writers, Standard against Premium block blob, and a month's request bill at the reference
   workload's commit rate. Repeat the emulator table there. For comparison, local group commit
   measured p90 19 ms ([phase 17](../road-to-0.2/plan-phase-17.md)).
1. **The interface**, with the filesystem driver only and no change in behaviour. A/B measured.
2. **The Azure driver:** append, takeover, roll, snapshot, truncation, small files, and the storage
   suite.
3. **Cluster:** replicas, originators, reap, the hub's backup, health, metrics, and failover timed
   by shard size.
4. **CLI pull and push.** [Built](#built-step-4-the-clis-push-and-pull).
5. **Aspire:** `WithShardStorage`, the sample's option, and the nightly test.
   [Built](#built-step-5-aspire).
6. **Docs:** CONFIGURATION, CLUSTERING, BACKUP, OBSERVABILITY, THREAT-MODEL, ASPIRE, RELEASING (a
   new package id), GLOSSARY and CHANGELOG.

Steps 1 and 2 can be built against Azurite while step 0 waits for an account. **The driver is not
called production-ready until step 0's numbers are in.**

## Decisions

1. *Where this goes.* **Changed 2026-11-30: not shipped in 0.6.0**, not even as a beta
   ([why](#measured-2026-11-30-thread-pool-starvation-and-not-shipped-in-060)). As first taken: ships in 0.6, marked beta (owner, 2026-11-28). First taken as 0.7, since 0.6
   was built and waiting to be released and step 1 refactors the commit log's flush path; so step 1
   has to be behaviour-neutral and cheap on the filesystem path, which every 0.6 user gets. Beta
   means the package and docs say so, `IShardStorage` is documented as unstable, and a node logs one
   warning at startup when `AzureBlob` is selected. No `[Experimental]` attribute.
2. *Real-account measurement.* Taken: build against Azurite, and ship marked experimental if
   step 0 hasn't run. Without it there are no latency claims at all.
3. *Package and visibility.* Taken: `MelangeDB.Storage.Azure`, with `IShardStorage` public
   but documented as unstable before 1.0, rather than internals shared with one package. It was
   built as `MelangeDB.Storage.AzureBlob`, unpublished in 0.6.0, and renamed after it, once phase 40 added Azure Files.
4. *Cost control.* Taken: `Cluster:AzureBlob:MinAppendIntervalMs`, defaulting to 50 ms (at most
   20 appends a second per shard). It adds up to that long to a commit; step 0's latency figures may
   move the default.
5. *Publishing from Aspire.* Blob storage removes the reason shard nodes can't be published.
   Taken: not in this phase. A deployed cluster also needs the node-link port, the secret and the
   public addresses worked out on a real target.
6. *S3.* Taken: not here. S3 has no append blob or seal, so its driver would be the idea entry's
   chunk objects with conditional writes behind the same interface. It stays in the idea bin, and
   the interface's operations must not assume append blobs.

## Built: steps 1 and 2

2026-11-28, against Azurite 3.38.0. Real-account behaviour is the plan's probe table plus what the
probe measured; nothing here had run against a real account. On 2026-11-29 it did, with step 3:
[measured](#measured-2026-11-29-the-driver-on-a-real-account).

### The interface as built

In `MelangeDB.Core`, public, documented unstable before 1.0:

- **`IShardStorage`:** `Kind` (which `Cluster:ShardStorage` selects it), `Open(shard, term)`,
  `ListShards()`, `Delete(shard)`.
- **`IShardStore`:** one opened shard. `Directory` (the engine works there with ordinary file I/O),
  `LogShipper` (null when the directory is the system of record), `PublishFile` (written through),
  `SaveFile(path, requiredLsn)` (may lag), `ReadStoredFile`, `AppendToFile`, `PublishSnapshot`,
  `Flush`.
- **`IShardLogShipper`:** `Pace`, `Ship(file, from, to, lastLsn)`, `Truncate(baseLsn)`. It assumes no
  append blobs, so an S3 driver could write one object per `Ship`.
- **`ShardLogMaterializer`:** turns stored log segments back into a local log, so the file format
  stays in Core.

The filesystem driver (`FileSystemShardStorage`) does nothing beyond the owner's own file I/O. The
commit log's only new work on that path is a null check per flush. Follow (for a replica) and read
(for backup) are not in the interface: they arrive with step 3, which is when there is something to
check them against.

### Where it differs from the design

- **Often-written files: the manifest names the owner's prefix**, rather than "one blob per term,
  read the newest at or below". A takeover copies the predecessor's files into a prefix of its own
  and then points the manifest at it. A former owner's late write lands where nobody reads, including
  a write by an earlier open of the *same* term, and including the case where the next owner never
  saves that file.
- **Blob names carry the incarnation** (`log/{term}/{sequence}-{incarnation}`, and likewise
  snapshots, state and dead letters). A create whose reply was lost answers "already exists" on the
  retry. With shared names that reads as "taken", and a takeover under a regular fault never ends.
- **A conditional write that conflicts but finds its own content stored has succeeded**, for the
  same reason.
- **Each takeover attempt is a new incarnation.** Reusing one made a retried takeover conflict with
  its own earlier copies forever (found by a fence test).
- **Segments hold frames only**, without the file header, so deleting the first segment needs no
  rewrite. Materializing checks that every record follows the one before it.
- **Empty sealed segments are dropped at takeover.**
- **Blobs that only grow (dead letters) are named in the manifest and sealed at takeover.** They are
  uploaded with the often-written files, not written through; files saved after a dead letter wait
  for it, so a stored checkpoint never passes an event whose dead letter is not stored.
- **A saved file waiting for the log is held** while newer versions replace each other, so a file
  saved continuously is still stored.
- **The borrowed rows may lag**, which the design left to check: every change to the registry is in
  the log (`RecoverHandoffState` replays it), so a stale sidecar is completed by replay. What it may
  not survive is truncation past its LSN, which would force the lossy rebuild from row content. So
  truncation is held to the *stored* sidecar's LSN.
- **The often-written file that matters for truncation is `events.cursor`**, the forwarder's, which
  the table above did not list. No shard engine runs an event bus, so `melange.events.json` and dead
  letters are never written in a shard directory today. Both are carried, and the bus is wired for
  when one is.
- **Held to the stored log** (`EgressLsn`): the replica ceiling, forwarded events, border batches and
  border resets. **Handoff markers wait for the storage** even under `Interval`: a lost freeze that
  the destination had acted on would mean two owners.
- `DurableLsn` keeps its meaning: the head under `Interval`, the stored log under `OnCommit`.

### What a client that saw lost commits does

Under `Interval`, a new owner **keeps the epoch and reuses the LSNs** of commits that were never
stored, and AutoInc ids allocated by them are allocated again.

- **In a cluster, the client recovers.** Clients reach shards only through the gateway, which always
  refuses `Resume`, and sends `overflow_resync` when a shard attachment is lost; the client
  re-subscribes and the fresh initial set replaces its cache. Tested end to end: the lost rows leave
  the client's cache.
- **Other nodes never hold them:** replicas, events and border copies are held to the stored log.
- **What would not be safe:** anything that resumes against a shard log by (epoch, LSN). Once the new
  owner has committed past the cursor, the resume would be accepted and would silently miss records.
  Nothing does this today. Before anything does (a gateway that resumes upstream, say), a resume
  cursor needs the ownership term as well, refusing one from an earlier term past that term's cut.
- **Not undone:** an id or a result already returned to a caller, and a call a shard reducer made to
  the hub.

## Built: step 3, the cluster

2026-11-29, against Azurite 3.38.0, on Windows. Later the same day it ran on Linux in CI and against
real accounts: [measured](#measured-2026-11-29-the-driver-on-a-real-account).

### The interface, as step 3 left it

Added to `IShardStorage`: `ReadIdentity()`, `ReadPublishedFiles(path)`, `ReserveOriginator(shard, originator)`,
`Read(shard, scratch)` (an `IShardCopy`, a directory to back up), and `Follow(shard, shardDataPath)`
(an `IShardMirror`, or null when the directory itself is followed). `Delete(shard)` became
`Delete(shard, term)` and returns whether it removed anything. `ShardStoreRequest` gained `Mirror`.
`ShardLogMaterializer` can follow a growing log (`Following`, `Publish`, `OpenUnder`), and
`MelangeBackup.CreateClusterOnline` has an overload over a storage.

The filesystem driver implements each as what a cluster already did: it reads the directories, reserves
nothing, follows and backs up in place, and deletes the directory. The commit log was not touched.

### Originators (#335)

- The registration's inventory and the check before a shard records its **first** originator read every
  shard's manifest from the account (16 at a time). Later opens find the record and read nothing more.
- **A reservation blob per originator** (`originator/{n}`, create-if-absent) closes the race the check
  leaves between two new shards. **Choice: a reservation is never removed**, a reaped shard's included,
  which is stricter than the filesystem, where a forgetful hub could mint a reaped shard's originator
  again. A refusal reports the holder, so the hub raises its mark and gives the asker a fresh number.
- A new record is published before the engine opens, not with the engine's other metadata.

### Reap

- **Delete leaves a tombstone.** The segments are sealed, then the manifest is replaced (`If-Match`)
  by one marked deleted at `term + 1`, and only blobs written under earlier terms are removed (blob
  names carry the term). A tombstone refuses every owner of the reaped term or earlier, open, opening
  or not yet opened; without one, a late open would create the shard again under its retired
  originator.
- A shard opened under a later term is left alone. The hub abandons the reap if the shard was
  reassigned while its owner was deciding (checked under the death lock, only for storage other than a
  filesystem), and `shard-reap-delete` now carries the term.
- **Choice: a key visited again starts at term 1, is refused once, and opens after the hub raises its
  term**, the #314 path, rather than the membership store keeping terms for shards it removed.
- A delete that fails leaves the shard in the account; a later visit takes it over, data and
  originator, as a stranded filesystem directory is.

### The hub's backup

- Each shard is read without fencing: the manifest, the saved files, the snapshot, then the segments.
  Two orderings make it consistent under a writing owner: saved files are read **before** the log (none
  is stored ahead of the log it names), and segment lengths are measured **last first** (a segment that
  holds anything proves the earlier ones complete). Anything missing by the time it is fetched
  (truncation, a replaced snapshot, a takeover) restarts the read.
- One shard at a time is downloaded into the hub's `Cluster:LocalScratchPath`. The hub needs the
  storage registered, and refuses the backup without it.
- **Choice: the archive is the ordinary one and restores into directories**, so into a filesystem
  cluster until step 4's push exists. (Step 4 built it: restore, then push.)

### Replicas and promotion

- A replica keeps a copy of the shard under its node's `ShardDataPath` and the ordinary `LogFollower`
  reads it. The copy holds only whole records read from the account, so it is never ahead of the
  stored log. It is refreshed when the hub's ceiling passes it, **at most every 500 ms** (the design's
  "a few times a second"; a refresh is about four read requests).
- It starts again from the snapshot when truncation has passed it, when the log's epoch changed, or
  when it has grown 512 MB past where it started and truncation has moved. None of these is a setting.
- Promotion hands the copy to `Open`, which seals, fetches what it lacks and appends from there. No
  newer snapshot is fetched: the copy's own snapshot and log are whole. A copy that cannot be carried
  on from is fetched whole.
- **Every open and every copy has a directory of its own** under `shard-{key}/` (see the Linux
  question below).

### A shard whose storage is out

What exists before step 3: a node closed a shard with a poisoned log and reopened it on itself, for
ever.

- **Choice: the node reports it and the hub moves it.** After closing the shard (or failing to open
  it) because the storage did not answer, or refused the node's credential, the node lists it in its
  next heartbeat. The hub reassigns it under a new term to another live node that has not said the
  same within six failure timeouts (at least 30 s), the replica first. With none, it stays and is
  retried; an outage of the account itself then moves each shard at most once per such window.
- **Choice: closes run on their own tasks**, side by side, when the storage is not a filesystem, so
  neither the heartbeat nor the lease watchdog waits on the storage; a reopen waits for its shard's
  close. A store that has given up on a write uploads nothing more and does not wait for an upload in
  flight, so a close costs one deadline at most.
- **Not covered:** a shard with nothing to write is not noticed until something writes to it. A node
  whose *local* disk fails is not treated as out of reach.

### One storage for the whole cluster

The design said `Cluster:ShardStorage` is the same on every node, and nothing checked it: a hub left on
`FileSystem` beside `AzureBlob` nodes backed up no shards and reported no error.

- A node states its kind as it registers, and the hub refuses another before registering it. The node
  checks the hub's answer too, since a hub from before the setting checks nothing. Absent means
  `FileSystem` on both sides, so 0.5 nodes and hubs are unaffected on a filesystem.
- **Choice: the place is compared by an identity the storage keeps** (`IShardStorage.ReadIdentity()`, a
  random value in `{Prefix}/cluster.id`), not by the settings. It catches another account, container or
  prefix, is indifferent to how an account is spelled, and carries no secret. A node does not register
  until it has read it. The hub's own reading is the measure when the storage is registered on the hub,
  and otherwise the first node accepted since it started.
- **Choice: a node the hub refuses asks again** every five seconds, since the hub may be the wrong side;
  one that refuses a hub without the check stops, as for a hub too old in any other way, because such a
  hub registers it at every authentication.
- **Choice: the backup is refused while any node is being refused**, on either kind of storage. A stray
  misconfigured node therefore stops backups until it is fixed or stopped.
- Not caught: a container copied with its identity, a filesystem cluster whose nodes mount different
  directories (the filesystem storage has no identity), and a backup taken after a hub restart before
  any node has asked.

### Health and metrics

`melange-log` covers shard engines on a shard node with storage that is not a filesystem: unhealthy
while an assigned shard is not served, degraded for a while after handing shards back. The driver
records `melange.storage.append.duration` and `.append.size` (by shard), and
`melange.storage.retries` and `.unavailable` (by operation). **Choice: the filesystem cluster's health
is unchanged**, although a failed shard engine is invisible to `melange-log` there too.

### Tests, and the gaps from steps 1 and 2

- Nineteen cluster test classes (failover, replicas, catch-up, handoff, drain, border, acceptance) run
  a second time with shards on Azure storage. Truncation there is held to the stored cursor and
  sidecar, so the two truncation tests store them first. The Azurite collections do not run in parallel
  with the rest of the suite: they starved the load-measuring scale tests.
- Added tests: truncation is held to the stored `events.cursor` and `borrowed.sidecar`; border rows
  stop at the shipped LSN.
- **Can reopening a shard on the same node on Linux empty a working copy under a still-running fenced
  engine? It could**, and nothing in steps 1 and 2 prevented it: one directory per shard was emptied at
  each open, Linux removes open files, and the old engine writes its snapshot and cursors by path, so
  they could land in the new owner's copy, including between its writing a snapshot and uploading it.
  The node could reach that by parking a shard on lease expiry (closing on the watchdog thread) while a
  heartbeat reopened it. Fixed by the directory per open, and a reopen now waits for the node's own
  close (which also keeps the shard's hot-store scratch to one engine). **Not run on Linux.**

### Timing failover

`MelangeDB.LoadTest failover --azure-blob <env:NAME | endpoint> --replicas 0,1` times detection,
reopen (cold or promoted), takeover into an empty directory and recovery, by row count
([LOAD-TESTING.md](../LOAD-TESTING.md#the-window-with-shards-on-azure-blob-storage)). Its Azurite
figures say nothing about Azure and none is recorded; the real-account figures are in
[the measured section below](#measured-2026-11-29-the-driver-on-a-real-account).

### What is still open

- **On a real account, still not measured:** the `MinAppendIntervalMs` default under back-to-back
  `OnCommit` commits, and throttling. **A throttled account that answers 503 for longer than
  `Cluster:FailureTimeoutMs` poisons logs and moves shards**, which has only been reasoned about.
  Everything else the list here named is in the measured section below.
- Tombstones and originator reservations accumulate, one small blob each.
- Step 6's other documents, THREAT-MODEL and ASPIRE, were written afterwards (2026-11-29): the
  container is a trust boundary, and Aspire takes the storage by hand until step 5
  ([built](#built-step-5-aspire) since).

## Built: step 4, the CLI's push and pull

> **The command is not in the 0.6.0 tool.** With the driver unshipped
> ([2026-11-30](#measured-2026-11-30-thread-pool-starvation-and-not-shipped-in-060)), `melange shards push|pull` and the CLI's reference to
> `MelangeDB.Storage.AzureBlob` were removed, so the published tool carries no Azure SDK. What it
> called stays on `main`: the driver's `Push` and `Pull` and Core's `ShardDirectoryReader`, with
> their tests. `ShardTransferClusterTests` now calls the driver directly; the command-line refusals
> (a connection string, a SAS token, an unset variable) went with the command. What follows records
> the command as it was built, to return with the driver.

2026-11-29, against Azurite 3.38.0, on Windows. Not run against a real account or on Linux.

```bash
melange shards push <shard-data-path> --azure-blob <endpoint | env:NAME> [--container <name>] [--prefix <prefix>]
melange shards pull --azure-blob <endpoint | env:NAME> [--container <name>] [--prefix <prefix>] -o <shard-data-path>
```

Documented in [CLUSTERING.md](../CLUSTERING.md#moving-a-cluster-between-a-filesystem-and-azure-blob-storage)
(moving a cluster) and [BACKUP.md](../BACKUP.md#restoring-into-azure-blob-storage-restore-then-push)
(restore, then push).

### Shape

- **Choice: `melange shards push|pull`**, not top-level `push` and `pull`. They move shards only, never
  the hub, and a bare `melange push` reads like sending something to a server.
- **The account is a flag, not a settings file:** `--azure-blob` takes an endpoint (with
  `DefaultAzureCredential`) or `env:NAME` (a connection string in that variable), as
  `MelangeDB.LoadTest failover` does. Anything that looks like a connection string, and an endpoint
  with a query (a SAS token), is refused with exit code 2. `--container` defaults to `melange-shards`,
  the setting's default, and `--prefix` to none. One request is retried for 30 s before the command
  gives up: a constant of the tool, not a setting. No setting was added.

### Where the code lives

- **`ShardDirectoryReader` in Core** reads a stopped filesystem shard directory as a storage holds it,
  the inverse of `ShardLogMaterializer`: each sealed segment up to its cut, the live one to its last
  whole record, every record following the one before, the log reaching its snapshot; the published
  files (the engine now takes their list from here), the saved ones, and the dead letters. It hands
  back byte ranges of the segment files, so nothing re-encodes a frame. It holds `melange.lock`.
- **`AzureBlobShardStorage.Push` and `Pull` in the driver**, public and beta, write and read the blob
  layout, which only the driver knows. The CLI parses arguments and prints.
- **Choice: not in `IShardStorage`.** The filesystem storage's import would be the directory itself,
  and no other driver exists yet; an interface method waits for a second implementation, as the
  interface itself waited in phase 30.
- **`MelangeDB.Cli` references `MelangeDB.Storage.Azure`** again on the phase 40 stack, so the tool carries the Azure SDK.
  Library users never install the tool. It and the command were removed before 0.6.0, so that tool carries none.

### Push

- **Every shard directory is read and locked before anything is written.** A running engine (its lock,
  and on Windows its share mode), damage, a gap, or a log short of its snapshot refuses the push with
  the account untouched. A directory holding the driver's working-copy marker is refused: it is a copy,
  not a shard.
- **The layout is a live owner's**, so takeover, read, follow and delete need nothing new. Each log run
  becomes a sealed append blob, `log/{term}/{sequence}-{incarnation}`, appended in pieces of at most
  4 MiB, each at the position it expects (a retry after a lost reply checks the bytes, as an owner's
  append does), and split between records at `MaxSegmentBytes`. Append blobs rather than block blobs,
  because delete and takeover seal every segment. The snapshot, the saved files (in the incarnation's
  `state/` prefix) and dead letters (sealed append blobs) follow, then the originator's reservation,
  then the manifest, created only if absent. **The manifest's term is the live segment's**, so the
  hub's next term opens it, an earlier one is refused, and a restored shard (term 0, a log without
  segments) opens under any.
- **Choice: the epoch, lineage, shapes and originator record are copied as they are.** A moved shard is
  the same shard, so resume cursors issued against it stay valid; a restore already minted a fresh
  epoch where one was due.
- **The originator is reserved as a takeover reserves a first one** (#335). Without that, a pushed
  shard's originator would be in a record and in no reservation, and a new shard checking the records
  could race it. A reservation held by another shard refuses the push of that shard.
- **The identity is kept if the account has one and created if not**, both conditionally, and printed,
  so nodes that registered before the push, and those after it, read the same one. Another prefix in
  the same container is another storage, with its own `cluster.id`.
- **It refuses a container or prefix that holds any shard**, a tombstone included, before writing.

### A push that stops part way

- **`{Prefix}/push.json` marks the account unfinished** from before the first shard to after the last.
  It is created with `If-None-Match`, lists the shards, and is deleted with `If-Match`. While it exists
  `ReadIdentity` throws, so no node registers (EventId 1784, retried), and `Pull` refuses. **Choice: the
  marker is not read by `Open`**: that would add a request to every takeover and failover, and no node
  that has not registered is assigned anything. A node that registered before the push began is not
  stopped by it, which is why the cluster must be stopped first, and why a push fails, unfinished, when
  a shard it did not write appears in the account meanwhile.
- **Run again**, it must be from a directory with the same shards. A shard whose manifest exists is
  kept if its term, head LSN and published files match the directory, and refused otherwise (the
  directory changed, or it is another one). A shard with no manifest has whatever a stopped attempt
  left deleted (nothing names it), and is written again under a new incarnation.
- To abandon one instead, empty the container or prefix. There is no command for that.

### Pull

- **Each shard is read by the hub backup's read path**: no open, no fence, saved files before the log,
  segment lengths measured last first. Dead letters are now read too, for both, after the saved files.
- The target must be new or empty. The shards are written to a sibling `{target}.pulling-{id}` and
  moved into place when all are there; a failure removes it. A shard that is a tombstone, or becomes one
  while the pull runs, is left out. The result is a directory a filesystem cluster boots from: the log
  is materialized under the manifest's term, so the next owner seals it there and carries on.

### Tests

Against Azurite, in `MelangeDB.Storage.Azure.Tests` (`TransferTests`, through the driver with the
fault policy, which also fails any unconditional create) and `MelangeDB.Cluster.Tests`
(`ShardTransferClusterTests`, through the command; through the driver since the command was removed):

- A filesystem cluster of three shards, pushed: an Azure cluster under the same hub serves each with
  every row, the same epoch and the same originator; pulled back, a filesystem cluster under that hub
  serves them with the row written on Azure.
- A hub's cluster backup, restored and pushed: an Azure cluster on the restored hub serves it.
- Through the driver: snapshots, truncation, several terms, an empty shard, saved files and dead
  letters there and back; a fenced owner's records past its cut are not pushed; a restored shard (term
  0) is pushed; lost replies on every second write repeat and lose nothing; prefixes and identities.
- Refusals: a container holding a shard, a missing directory, a directory naming one shard, a node's
  working directory, a running engine, a connection string, a SAS token or an unset variable on the
  command line, a pull into a directory that is not empty.
- Interruptions: a refused manifest, then a refused append in the middle of a segment, then a run that
  finishes; meanwhile nodes cannot read the identity and pulls refuse; a run from another directory, or
  after a pushed shard changed, is refused; nothing a stopped attempt wrote is left. A shard that
  appears during a push leaves it unfinished.
- A pull while the owner writes, rolls and snapshots boots as a whole prefix holding everything
  acknowledged before it began; a deleted shard is left out.

**Each guard was removed once to see a test fail:** the conditional manifest create, the refusal of a
container holding a shard, the marker's refusal in `ReadIdentity` and in `Pull`, the originator
reservation, the cut, the append position condition, the check of a shard already pushed, the cleanup
of a stopped attempt, the refusal of a shard that appears, the refusal of a working copy, the lock (on Windows the share mode then
refuses too, with a less helpful message), the tombstone check in listing and reading together, and the
pull's empty-target check.

### What is still open

- **Not measured, by design of this step:** how long a push or pull takes. A push appends one 4 MiB
  piece at a time and one shard at a time; a pull downloads as a takeover does.
- Not run against a real account, or on Linux, where the lock is the only thing that refuses a running
  engine.
- The SAS refusal was not checked by removing it: without it the test would send a request to a real
  host.

## Built: step 5, Aspire

2026-11-29, against Aspire 13.6.5 and its Azurite emulator, on Windows. Built for both drivers, since
phase 40 had added Azure Files by then. Documented in [ASPIRE.md](../ASPIRE.md#shards-in-azure-storage).

```csharp
var blobs = builder.AddAzureStorage("storage").RunAsEmulator().AddBlobs("blobs");
var cluster = builder.AddMelangeCluster("world")
    .WithAzureBlobShardStorage(blobs, container: "world-shards", prefix: null);
// or: .WithAzureFilesShardStorage(builder.AddConnectionString("shard-files"), share: "world-shards");
```

### Shape

- **Choice: two methods, `WithAzureBlobShardStorage(storage, container, prefix)` and
  `WithAzureFilesShardStorage(storage, share, prefix)`, rather than one `WithShardStorage(storage, kind)`.**
  - The kind cannot be read from a connection string: an endpoint or an account key says nothing
    about blobs against files.
  - Each method pairs with the node's `UseAzureBlobShardStorage()` or `UseAzureFilesShardStorage()`,
    so the AppHost and node lines read alike.
  - Each takes its own driver's place, named as its setting is (`container`, `share`). An options type
    shared by both would need a `Container` that means a share for Files.
  - No kind is left to be wrong, and no copy of `ShardStorageKind` is needed in a package that
    references no MelangeDB assembly.
- **Every node, before and after the call,** as `WithPostgres` does: `Cluster:ShardStorage`, the
  account, `Container` or `Share`, and `Prefix` when given. Each node also gets a wait for the storage
  resource, which for an emulator means until it is healthy. Each shard node gets
  `ShardDataPath = {data}/{node}/shards` instead of the shared `{data}/shards`. The hub gets none: it
  hosts no shard.
- **Read when the node starts.** Both the storage keys and the shard node's `ShardDataPath` are
  environment callbacks added with the node, which read the cluster's state when the node starts. A
  node added before the call therefore gets the storage too, and a `WithEnvironment` after
  `AddHub`/`AddShardNode` still wins, whichever side of it the storage call is.
- **Refused:** a second call, of either kind, and a blank `container` or `share`.
- **The container and share default to the drivers' own `melange-shards`,** written out so the
  dashboard shows it. The prefix defaults to none.

### Mapping a connection string onto the settings

Checked by building models against `Aspire.Hosting.Azure.Storage` 13.6.5, not from documentation. The
emulator's resources write an account-key connection string
(`DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=…;BlobEndpoint=…`). A
provisioned account's `AddBlobs` writes its bare endpoint (`{storage.outputs.blobEndpoint}`), meant for
a managed identity. `AddBlobContainer` appends `;ContainerName={name}` to either form; the
provisioned endpoint is then written `Endpoint={uri}`. Aspire 13.6.5 has no Azure Files resource (only
blobs, queues, tables and Data Lake), so Files takes `AddConnectionString`.

- **Choice: decide when the node starts, from the resolved value.** Which of `ServiceUri` and
  `ConnectionString` a resource's string belongs in depends on whether it is an emulator, which only
  the value shows: the package has no Azure types to ask. Each of `ServiceUri`, `ConnectionString` and
  the blob `Container` is therefore a value provider over the storage resource's connection string.
  - A bare `http(s)` URI, or `Endpoint={uri}` alone, is `ServiceUri`; anything else is
    `ConnectionString`, without `ContainerName`, which becomes `Container`.
  - The other of `ServiceUri` and `ConnectionString` is set empty, so a value in the node's own
    configuration cannot make the driver's "exactly one" check fail.
  - The cost: the dashboard shows the resolved values, and a misfit is found when the node starts,
    not when the model is built. Two misfits are refused then, with the reason in the AppHost's log: a
    container in the string that differs from the `container` argument, and a container given to
    Files.
- The alternative was to teach the driver Aspire's forms (a URI in `ConnectionString`, a `ContainerName`
  key). That would change a documented secret setting's meaning for one caller, so it stays in the
  integration. `MelangeDB.Storage.Azure` is unchanged.

### Publishing

Decision 5 says deploying from Aspire is not in this phase: a deployed cluster also needs the node-link
port, the secret and the public addresses worked out on a real target. Shard storage removes only the
first reason publishing refused, so:

- `AddShardNode` still refuses in publish mode. Its message now says that shard storage in Azure
  removes the shared-directory need, and what is still missing: the node link between hosts, the
  gateway's route to each shard node, and the secret as a deployment secret.
- `WithAzureBlobShardStorage` and `WithAzureFilesShardStorage` refuse in publish mode too, with the same
  reasons. A hub alone still publishes without them, as before. With them it would need its account
  setting written into a manifest, and which key that goes in is only known from the resolved value.
  A published hub with shard storage and no shard nodes serves no purpose.

### The node project, and the sample

The integration cannot register the driver in the node's process. ASPIRE.md says so where it describes
the setup, with the registration chosen by `MelangeDb:Cluster:ShardStorage`, which the sample cluster
host now does (it references `MelangeDB.Storage.Azure`). A node asked for a driver it did not register
fails at startup, as before. The sample AppHost runs the Azurite emulator (`RunAsEmulator`, through
`Aspire.Hosting.Azure.Storage`) only when `Sample:ShardStorage=AzureBlob`; by default nothing but
Postgres runs in Docker, as before. Any other value is refused. No configuration key was added:
`Sample:ShardStorage` is the sample's, like `Sample:DataPath`.

### Tests

`tests/MelangeDB.Aspire.Hosting.Tests`: 45 tests, 24 of them new.

- **`ShardStorageModelTests` (23)**, models built without starting anything:
  - every node's keys for both kinds, with the storage before and after the nodes (4 cases);
  - each shard node's own `ShardDataPath`, and none on the hub (2);
  - no storage keys and the shared path without the call;
  - the defaults;
  - the parsing of six connection-string forms (6);
  - a container named by the connection string, agreeing with the argument or refused, and refused for Files;
  - the forms Aspire 13.6.5's resources write, pinned so an upgrade that changes one fails here;
  - an emulated blob service waited for until healthy;
  - a second call refused;
  - a later `WithEnvironment` winning;
  - publish mode refusing both kinds (2);
  - the sample AppHost with and without `Sample:ShardStorage=AzureBlob`, and refusing another value.
- **`ClusterModelTests`:** the publish refusal's message also names `WithAzureBlobShardStorage` and
  decision 5.
- **End to end (category `EndToEnd`, nightly), the test plan's kill under load.** The sample runs on
  Azurite. Four players are spread over both shard nodes and step as fast as they are answered,
  reconnecting after any failure. Then `shard-a`'s process is killed outright, with no shutdown and no
  handoff. The test waits until every player `shard-a` served is answered again in a call sent after
  the kill. Then each player's stored `Steps` must be at least its acknowledged steps (nothing
  acknowledged lost) and at most its attempted ones. First local run: the hub promoted `shard-b`'s warm
  replicas about 5.5 s after the kill, and the players were answered again about 10 s after it. That
  includes a call in flight at the kill waiting out its 10 s timeout. The test took 38 s.
- **Mutation checks** (restored after): dropping the wait for nodes added before the call fails the
  before/after tests; giving every shard node the shared path fails the own-path tests.

### What is still open

- Deploying from Aspire (decision 5), and with it a manifest for the account settings.
- No end-to-end test on Azure Files, which has no emulator; its wiring is covered by the model tests
  only.
- Not run against a provisioned account from an AppHost: the `ServiceUri` path is tested by parsing
  the form Aspire writes, not by signing in.
- Not run on Linux locally; the nightly job runs on Linux.

## Not built here

- An S3 driver (decision 6).
- The hub's log in object storage, or hub HA.
- Deploying to Azure from Aspire (decision 5).
- Reusing a restarted node's local copy instead of downloading again. Takeover times are now
  measured (below): a cold one is mostly the download, so this is where a restart would save.

## Measured (2026-11-30): thread-pool starvation, and not shipped in 0.6.0

**Decision (the owner's, 2026-11-30): Azure shard storage does not ship in 0.6.0, not even as a
beta.** The code stays on `main`, built and tested in CI, and unpublished: `MelangeDB.Storage.AzureBlob`
is out of both `PACKABLE` lists in `ci.yml`, and `melange shards push|pull` came out of the tool so the
tool carries no Azure SDK. The driver, its `Push` and `Pull`, Core's `ShardDirectoryReader`,
`Cluster:ShardStorage` and the cluster's use of it all stay, with their tests.

**What was run.** The load tool's normal game load, 16 shards at about 3,000 reducer calls/s with
`--fsync commit`, from a 4-vCPU Linux VM against a real account. Most runs used the Azure Files driver
(phase 40, unmerged), whose commit path is the same design as the blob driver's.

| Run | Result |
| --- | --- |
| Default thread pool | **Failed**: 70 storage writes/s, p99 2 s, max 50 s; requests given up at the deadline |
| Default pool, 20 ms append interval | Hung for 40 minutes |
| 64 shards | Never served a call |
| The blob driver | The load client crashed on a handshake timeout |
| `DOTNET_ThreadPool_ForceMinWorkerThreads=256` | **Passed**: 465 storage writes/s, p99 19 ms |

**Why: three things wanted the pool at once.**

- Each reducer call runs synchronously on a pool thread and holds it until its commit is durable. On
  local disk that is a group-commit fsync; on Azure it is a network round trip. At this rate that is
  about 100 pool threads held.
- The Azure SDK needs the pool to open connections, so the round trips those threads wait for queue
  behind them.
- The driver's background work (uploads, segment preparation, seals, replica refreshes) also ran on
  the pool.

**A fix tried, on an unmerged branch.** Moving the drivers' background work onto threads they own
helps: with it a 64-thread pool minimum held 1,700 calls/s. The default pool still fails, because the
commit wait itself holds pool threads.

**The real fix is in Core and the server:** a durable wait that is asynchronous, so a call gives its
thread back while its commit is in flight, or calls on a shard with a remote log running on threads of
their own, as phase 36 moved handoffs off the shared pool. That is future work, and the driver ships
after it.

**Not affected by the starvation, and measured fine on the real account:**

- Takeover and failover: median 0.6 s, 0.9 s and 3.4 s at 10k, 100k and 1M rows; about 5.5 to 6 s
  of server window with a warm replica.
- Push and pull of 151 MiB: 8 s and 4 s.

**Frozen until the commit path is fixed**, on unmerged branches (PR #359 and a stack on it): the
phase 40 Azure Files driver, a rename of the package to `MelangeDB.Storage.Azure`, the CLI and
load-tool support for them, and the Aspire methods (step 5).

## Measured (2026-11-29): the driver on a real account

The step 3 build, on the same `Standard_D4as_v7` and the same two accounts as the append latency
below, signed in with the VM's managed identity (`DefaultAzureCredential`). The tests ran against the
accounts through `MELANGE_TEST_AZURE_BLOB_URI` ([RELEASING.md](../RELEASING.md)); the VM has no
Docker, so no emulator stood in.

- **Tests:** the driver's suite 130 of 130 on Standard and 130 of 130 on Premium; the cluster suite's
  Azure classes 110 of 110 on Standard. That covers the fence, faults, replicas (ranged reads of an
  append blob being appended to), reap, backup, and the conditional deletes.
- **A snapshot uploaded as blocks:** a 269 MiB snapshot was stored as a block blob, past the SDK's
  256 MiB single-upload limit, and taken over intact.
- **A stalled socket**, made by dropping the account's packets on the VM (not refusing them): a
  commit failed after 5.26 s against a 5 s deadline, the next one at once, and the close did not wait.
  A takeover afterwards took 0.4 s and held all 20 acknowledged commits and not the one that failed. A
  stall of 1.5 s only delayed a commit, to 1.8 s. A takeover during a stall failed after 5.25 s and
  succeeded in 0.5 s once the account answered.
- **Failover by shard size**, cold and warm, on both accounts and on a shared directory for comparison:
  the table is in [LOAD-TESTING.md](../LOAD-TESTING.md#the-window-with-shards-on-azure-blob-storage).
  A promoted replica kept failover near the detection time up to 100k rows (0.3 to 0.6 s after the new
  owner was named) and at 1M rows on Premium (1.4 s).
- **Cold takeover is the download.** At 563 MiB it took 14 to 16 s with nothing else running, which
  first looked like 10 s too many. The cause was the VM, not the driver: `ShardDataPath` sat on a
  30 GiB Premium SSD (P4), limited to 25 MB/s. Into memory, a 294 MiB shard took 3.4 to 4.1 s.
- **Downloads now fetch 8 MiB ranges, eight at a time.** The SDK's synchronous download fetches its
  parts one after another; the probe's 145 to 273 MB/s came from parallel ranges. Interleaved, into
  memory, the 294 MiB takeover went from 3.6 to 3.9 s to 3.2 to 3.6 s on Standard and from 3.4 to
  4.1 s to 2.9 to 3.4 s on Premium: 12 to 15% off.
- **One log was poisoned by a 6 s garbage collection pause**, during the 1M-row runs that ran the VM
  out of memory: the append's deadline counts the pause. The same pause had the node declared dead,
  so the outcome was what a shared directory gets.
- **The load harness ran out of the VM's 16 GiB** at 1M rows with a replica, on the shared directory
  too: the harness, not the driver.
- **A message corrected:** a commit refused after the storage failed said "a partially written record
  could not be rolled back". It now says the storage did not confirm earlier records and the shard has
  to be opened again.

The whole run cost under a dollar; the VM is deallocated between runs.

## Measured (2026-11-29): append latency

`tools/MelangeDB.AzureProbe` with `--interval-ms 500`, on a `Standard_D4as_v7` in East US against
a Standard (GPv2, hot, LRS) and a Premium block blob (LRS) account, both at once. Every writer
appended once per 500 ms, as `FsyncPolicy = Interval` with that interval would. 320,419 writes,
**no errors**.

| Cell | Writers | Standard p50 / p99 / max ms | Premium p50 / p99 / max ms |
| --- | --- | --- | --- |
| 1 KiB | 1 | 5.4 / 13 / 105 | 6.0 / 7.1 / 110 |
| 1 KiB | 16 | 5.7 / 18 / 92 | 4.7 / 5.5 / 139 |
| 16 KiB | 1 | 5.9 / 31 / 88 | 6.0 / 7.8 / 130 |
| 16 KiB | 16 | 5.8 / 22 / 121 | 4.8 / 5.6 / 81 |
| 256 KiB | 1 | 14 / 74 / 150 | 24 / 31 / 136 |
| 256 KiB | 16 | 14 / 54 / 267 | 11 / 26 / 153 |
| 1 MiB | 1 | 23 / 97 / 132 | 16 / 33 / 138 |
| 1 MiB | 16 | 22 / 97 / 372 | 15 / 31 / 65 |
| Soak, one hour, 4 KiB | 16 | 5.8 / 23 / 380 | 4.8 / 5.7 / 142 |

- **Small appends are typically 5 to 6 ms on either tier.** Premium's tail is much tighter.
- **No append took as long as the interval** (380 ms at worst), so under `Interval = 500` the loss
  window is the interval plus a few milliseconds, typically.
- **Under `OnCommit` a commit would wait about this long** at a low commit rate. This run was paced,
  so it says nothing about appends back to back.
- The one-writer cells have about 600 samples each, so their tails are a handful of requests.

## Measured (2026-11-30): the thread pool starved

The blob driver made its requests on .NET thread-pool threads as the Files driver did, and starved
the pool the same way under load: on the real account the load tool's blob run lost its client to a
3.75 s upstream handshake timeout. The measurements, the cause and the fix are in
[phase 40's plan](plan-phase-40.md#measured-2026-11-30-the-thread-pool-starved), for both drivers. For
this one:

- **Saved files' uploads, segment preparations, seals, replicas' refreshes, the ranged downloads'
  helpers and `ReadPublishedFiles`** run on the storage's own threads (`StorageWorkers`, at most
  `Cluster:AzureBlob:IoThreads`), never on the pool. They used a `Timer`, `Task.Run` and
  `Parallel.For`.
- **The append of a commit stays on the committing caller's thread**, which waits for it anyway.
- **A close waits at most 30 s** for a running upload or a preparation, where it waited for a
  preparation without bound (EventId 1909).
- `StorageThreadsTests` drives the driver against Azurite from a thread of its own and checks that
  no request runs on a pool thread, and that uploads, preparations, seals and refreshes run on the
  storage's.
- **Not fixed by this:** a reducer call holds a pool thread while its commit waits for the account,
  and the SDK makes new connections on the pool. Until that changes, a node on Azure storage needs the
  pool's minimum raised to cover its commits in flight.
