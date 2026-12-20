# Phase 40: shard storage on Azure Files

**Status:** built (2026-11-29), beta. Its suites passed against a real provisioned v2 share,
before and after the three fixes that run found ([below](#run-against-a-real-share-2026-11-29)). See [Built](#built). The [decisions](#decisions) are the owner's to change.

## Why

[Phase 39](plan-phase-39.md) moved a shard's system of record into Azure Blob storage. Some
deployments already provision Azure Files (a provisioned v2 SSD share has no per-request charge, only
a size and an IOPS budget), and asked for the same thing on a share. The owner chose to reach the
share **through the Files REST API only**, not by mounting it as `Cluster:ShardDataPath`. A mounted
share is the filesystem storage, with its two problems: it is a single directory every node writes,
and a filesystem cannot stop a paused old owner from writing. The REST API has leases, which can.

So this is a second Azure driver beside the blob one: `Cluster:ShardStorage = AzureFiles`,
`UseAzureFilesShardStorage()`, `Azure.Storage.Files.Shares` 12.28.1.

## What the service does, measured before designing

A provisioned v2 SSD SMB share, measured on 2026-11-29. This is ground truth: the design rests on it,
and the in-memory share the tests run on does exactly this (`FakeShareTests` checks it, and runs
against a real share when one is configured).

| Call | Result |
| --- | --- |
| Create a file over an existing one, without a lease | **accepted, and the file is emptied** (the same trap as blobs) |
| On a leased file: write range, create, delete or resize without the lease ID | 412 `LeaseIdMissing` |
| Acquire a second lease while one is held | 409 `LeaseAlreadyPresent` |
| Break a lease | needs no lease ID |
| After a break, the old holder writes with its old ID | 412 `LeaseLostWithFileOperation` |
| After a break, a write with **no** lease ID | **accepted**, until someone acquires |
| After a new acquire, the old holder writes | 412 `LeaseIdMismatchWithFileOperation` |
| After a new acquire, the old holder releases | 409 `LeaseIdMismatchWithLeaseOperation` |
| Rename onto an existing name with `ReplaceIfExists = false` | 409 `ResourceAlreadyExists`: an exclusive create-if-absent |
| Rename onto a leased name with replace | needs `DestinationConditions` with that lease |
| Create a directory that exists | 409 `ResourceAlreadyExists` |
| Write range with an ETag condition | not offered: a write takes only a lease. The ETag changes on every write |
| Read | needs no lease |
| The same bytes written at the same offset again | harmless, so a retried write whose reply was lost is safe |
| An emulator | **none**: Azurite has no Azure Files support |

Not in the table, and chosen in the fake as the blob service behaves: a lease ID on a file with no
lease gets 412 `LeaseNotPresentWithFileOperation`, and breaking a file with no lease 409
`LeaseNotPresentWithLeaseOperation`. **The driver relies on neither.** It takes a lease by acquiring,
and breaks only after the acquire was refused. Two more are unmeasured, and are what the real-account
run should look at first:

- whether acquiring with the ID already held is accepted (the fake refuses it; the driver works
  either way);
- whether a single write range can be seen half applied, by a reader or after a failure (the design
  does not need it not to be).

## Design

### What stays as the blob driver has it

The owner writes its log to local disk exactly as today, and "durable" means the share accepted the
bytes. These are shared, not copied:

- the `IShardStorage` interface and the commit log's shipping;
- one manifest per shard naming the term, segments, snapshot, published files and the state
  directory;
- incarnation-unique names, and each takeover attempt as a new incarnation;
- often-written files in a directory of the owner's own, uploaded at most every 5 s, never ahead of
  the log;
- truncation (out of the manifest first), tombstones, originator reservations, identity in
  `{Prefix}/cluster.id`, replicas, the hub's backup, the hand-back when storage is out, push and pull;
- the retry engine and its deadline (`StorageRequests`), the metrics, and the working-copy helpers
  (`WorkingCopies`, `ShardSources`).

### The two rules every write keeps

1. **No file is created over another.** Every file is created under a temporary name of its own
   (`{name}.tmp-{guid}`, a new one on every try), filled if it has content, and renamed onto its name
   without replace. A 409 means the name is taken, unless the temporary name is gone, which means this
   call's own earlier rename arrived. That is the share's create-if-absent, and it is what
   `cluster.id`, the originator reservations, the push marker and the manifest's first version rely on.
2. **Nothing that has a lease is written, resized or deleted without its lease ID.** After a break
   the service accepts a write with no lease ID, so a driver that ever wrote without one could land a
   write between a takeover's break and its acquire, or after a takeover that stood down. Files that
   are never leased are written only before they get their name and never change after:
   temporaries, saved files' versions, the identity, and reservations.

Both are checked on every call of every test: by the in-memory share, which knows which files have
ever had a lease, and by a decorator that checks the requests alone, which holds against a real share
too.

### The fence: leases, settled

The leaning was right, with one addition (the claim). A **takeover** under term *t*, as an
incarnation with lease ID *L*:

1. **Reads the manifest**, and refuses (`StaleTermException`) before touching anything if its term,
   or a claim in it, is above *t*.
2. **Takes the manifest's lease**: acquire *L*; on 409, break and acquire. An old owner can no longer
   change the manifest, so it can no longer name a new segment, which it must do before writing to one.
3. **Reads the manifest again.** Nothing can change it now, so this read is the one that counts. A
   term above *t* refuses (the lease is released first).
4. **Claims it:** writes the manifest back with `Taking = (t, owner)` under *L*.
5. **Takes the lease of every segment not marked sealed, and of every dead-letter file.** From here
   each of the old owner's writes is refused. Every write it was told had succeeded landed before,
   and each segment's content is final.
6. **Only then reads them**, to the end of the data.
7. Copies the saved files into its own state directory, creates and leases its first segment, and
   **writes the new manifest under *L*** (term *t*, owner, segments marked sealed, no claim).

A write of the new manifest refused for its lease means another takeover took the manifest
meanwhile: start again, as a new incarnation, from step 1.

**Why it holds.** An old owner's log write lands either before the takeover's step 5, and is read in
step 6, or after, and is refused. A segment the old owner named after step 1 is in the step 3 read.
It cannot name one after step 2. The old owner's own writes always carry its lease ID, so the window
between a break and an acquire admits nothing of it.

**Why the claim.** Without it, two takeovers can livelock. Each takes the manifest, then spends
seconds reading segments, and has its lease broken by the other before it can commit. With the claim,
a takeover that reads a claim above its own term stands down at step 1, without touching a lease, and
the higher one finishes. A claim left by a takeover that died is passed by any later term, and by its
own term again.

**Two takeovers racing.** The loser either gets a 409 it cannot get past within five break-acquire
rounds (contended: start again), finds a higher term or claim and stands down, or has its commit
refused and finds the winner's term on the next read.

**A stale-term takeover that breaks a newer owner's lease.** Takeover *T2* reads the manifest (term
1) and pauses. Meanwhile the hub gives the shard to term 3, whose owner *O3* takes it and writes.
*T2* resumes: it breaks *O3*'s manifest lease, reads the manifest again, finds term 3, releases and
stands down. What that does to *O3*:

- *O3*'s segment leases are untouched, so its commits still land and stay acknowledged. Nothing it was
  told had committed is lost.
- *O3* cannot change the manifest any more. Its next try (a roll, a snapshot, a published file, a
  truncation or a new dead-letter file) is refused.
- *O3* then reads the manifest, which still names *O3* with no claim, so no other owner has the shard.
  It does not take the lease back. **It poisons and hands the shard back**: it logs EventId 1908 and
  writes no more, so its next commit fails with `ShardStorageUnavailableException`. Its node closes the
  shard and reports it as unreachable storage (EventId 1777), and the hub gives it a new term, on
  another node, replica first.
- The new term's takeover breaks and takes everything, and reads every commit *O3* acknowledged.
- If *O3*'s node is no longer the assignee (the breaker was a real takeover that has not claimed the
  manifest yet), the hub ignores the report.

Taking the lease back would also be safe. A real takeover holds the manifest's lease from its step 2
to its commit, so the owner could not change the manifest during one, and the takeover leases the
owner's segments before it reads them whatever the owner does. It is not done:
the case needs a takeover paused for a whole reassignment between two requests a few milliseconds
apart, and handing back is the path the cluster already has and tests.

### The end of a segment

A file's size is set when it is created, so a segment is a file of a fixed size
(`Cluster:AzureFiles:SegmentBytes`, 16 MiB by default, or a batch's size if larger), written at increasing offsets, one write range (at most 4 MiB) at a time.

- **The data ends at the first frame header that is all zeros**, or at the end of the file on a frame
  boundary. A frame's length is at least 10, so a real header is never zero.
- **A batch is written as whole records**, runs of them up to 4 MiB a write. A record larger than one
  write is written **last piece first**, so its header is the last thing written: until the whole
  record is there, its header reads as zeros and the data ends before it. A writer that dies part way
  leaves a zero header followed by pieces, which nothing reads.
- **Anything else is damage, and fails:** a non-zero header whose length is out of range, a CRC that
  does not match, a frame cut off by the end of the file, a record that does not follow the one before
  it. This is `ShardLogMaterializer.AddSegment(term, stream, zeroTail: true)`. The existing
  `AddSegment(term, stream)` is unchanged, and the filesystem path does not use the materializer at
  all.
- **Reading** a segment fetches from where the reader stands to the zero header. The first read is
  1 MiB (256 KiB for a replica's refresh), and each further one doubles, up to 64 MiB in 4 MiB ranges
  side by side. A nearly empty segment costs one small read, and a full one about as much as reading
  it whole.

### Updating the manifest atomically

One range write of a fixed-size manifest would be enough only if the service never showed a reader
part of a range being written, and never applied part of one when a request fails. Neither is
documented, and neither was measured. So **the manifest file holds two slots of 1 MiB**, each a whole
version: magic, version, sequence, length, and the first 8 bytes of a SHA-256 over the sequence,
length and content. The owner writes the slot not holding the newest version, in one write range,
under its lease, and retries the same bytes after a lost reply. A reader takes the valid slot with
the higher sequence:

- A torn write spoils only the slot being written; the other holds the version before.
- A torn read spoils at most that read. A reader without the lease (a replica, a backup, a takeover's
  step 1) reads again, up to five times. A reader holding the lease is never torn, and a manifest
  with no whole slot is damage to it.
- A read costs two requests of 64 KiB (more only for a manifest larger than that), and a manifest is
  limited to 1 MiB. The file is 2 MiB, which the share counts for every shard, reaped ones included.

Tested with writes torn at every boundary of the header, a torn write over an older version of the
same slot, a read that meets two writes, and a driver-level test where every manifest write is cut
off part way and the next owner opens the version before.

### Snapshots, saved files, dead letters

- **A snapshot** is created at its size under `snapshot/{term}-{lsn}-{owner}`, leased, and written
  range by range, side by side. The manifest is then pointed at it, and the previous snapshot is
  deleted under a lease taken for the purpose. Nothing breaks a snapshot's lease at takeover: it is
  never written after it is named.
- **A saved file** (cursors, sidecars, event checkpoints) is a new file per version,
  `state/{term}-{owner}/{path}~{version}`, written whole under a temporary name before it has its
  name, so a reader finds a whole version or the one before. The previous version is then deleted.
  Readers take the newest version of each path. A takeover copies those into its own directory as
  version 1.
- **A dead-letter file** is created empty, leased, and named in the manifest. Each append grows it
  under the lease (a resize) and then writes into it. A write that fails leaves zeros at the end,
  which readers drop (dead letters are text). The next append goes to a new file, at worst with those
  lines twice, as with blobs. A takeover takes the lease of every dead-letter file.

### Settings

| Key | Default | Meaning |
| --- | --- | --- |
| `Cluster:ShardStorage` | `FileSystem` | `AzureFiles` selects this driver |
| `Cluster:AzureFiles:ServiceUri` | `""` | The account's file endpoint, with `DefaultAzureCredential` and the backup intent |
| `Cluster:AzureFiles:ConnectionString` | `""` | Instead of the URI. A secret |
| `Cluster:AzureFiles:Share` | `melange-shards` | The share. **Must exist and use SMB**: never created, and an NFS share is refused |
| `Cluster:AzureFiles:Prefix` | `""` | A directory in the share, so clusters can share one |
| `Cluster:AzureFiles:MinAppendIntervalMs` | `20` | Under `OnCommit`, the shortest time between two log writes of a shard |
| `Cluster:AzureFiles:SegmentBytes` | 16 MiB | Each log segment file's size; 1 MiB to 1 GiB |

**`MinAppendIntervalMs = 20`, and why.** A provisioned v2 share bills no request, so the blob
driver's reason for 50 ms (the request bill) does not apply. Every share has an IOPS budget instead,
shared by all its shards. With one write in flight, a busy shard otherwise writes as fast as the share
answers, which at a few milliseconds would be hundreds a second. 20 ms caps a busy shard at 50 writes
a second: 16 busy shards then use about 800 IOPS of the 3,000 of the smallest SSD share. That leaves
room for replicas (two reads a second each), takeovers, snapshots and backups, which read and write
whole shards. It adds up to 20 ms to a commit under `OnCommit`, less than the blob default's 50. It
is not measured; the real-account run should look at commit latency and the share's IOPS at this
default. A throttled share answers 503s, which are retried until `Cluster:FailureTimeoutMs`, as on
blobs.

**Identity.** With `ServiceUri` the client sends `ShareTokenIntent.Backup`, which the Files REST API
requires of an OAuth request. The identity needs a role with the backup data actions, such as
**Storage File Data Privileged Contributor**, scoped to the share. The SMB share roles are for mounted
access and do not grant it. A connection string needs no intent and none is sent.

**NFS.** A share on NFS has no REST access. The driver reads the share's protocol at first use and
refuses NFS with a message saying so. When the credential cannot read the share's properties (an
identity may not), the check is skipped, and an NFS share then fails on its first file request. This
is documented. A missing share is refused, and never created: a provisioned v2 share's size and
IOPS are a deployment's choice.

## Decisions

1. **The fence is the lease, as leaned**, plus the claim (`Taking`) against two long takeovers
   livelocking. It is safe: see above. A stale takeover that breaks a newer owner's lease costs a
   hand-back and a new term, never a commit.
2. **Two-slot manifest**, not one range write, because the atomicity one write would need is neither
   documented nor measured.
3. **Saved files as a new file per version**, not one file rewritten in place, for the same reason: a
   reader must never see half a cursor. Each save costs four requests (create, write, rename, delete
   the old version) instead of one. At one save per file per 5 s that is small.
4. **Segments of 16 MiB by default, a setting** (`Cluster:AzureFiles:SegmentBytes`, 1 MiB to 1 GiB).
   First built at 64 MiB, a constant. A share counts each file's whole size against its capacity,
   written or not, and each open shard holds its live segment and the one prepared next, so 64 MiB
   took 128 MiB of the share per shard before any data (plus an 8 MiB manifest, now 2 MiB). The real
   run filled a 32 GiB share that way. Nothing argues for larger:
   - a roll is four or five requests (create, rename, lease, a manifest write), so at 16 MiB a shard
     that writes 400 KB a second (8 KiB commits at the 20 ms interval) rolls every 40 s;
   - the 4 MiB write limit does not bind, since a batch larger than a segment gets a file of its own;
   - a takeover leases only the unsealed segments and reads only to the data's end, so more segments
     cost it nothing;
   - truncation removes whole segments, so smaller ones give back space sooner;
   - the manifest names a few more segments (16 for 256 MiB of log), far inside its 1 MiB.
   Below 1 MiB, rolls would come every few hundred commits; above 1 GiB, one segment pair would take
   more than a small share holds.
5. **Package: in `MelangeDB.Storage.Azure`, as a second storage kind.** The code is cleaner shared:
   the retry engine, metrics, manifest record, working copies, source reading and summaries are one
   copy. A second package would have had to make those public or duplicate them. The package was
   built as `MelangeDB.Storage.AzureBlob` and renamed after 0.6.0, while its id was still
   unpublished. The public types both drivers' `Push` and `Pull` return were renamed with it:
   `AzureShardPushSummary`, `AzureShardPullSummary` and `AzureShardTransfer`.
6. **Push and pull for Files: built**, because they fell out of the pieces the driver already had:
   `--azure-files <endpoint | env:NAME> [--share <name>] [--prefix <prefix>]`.
7. **Registration:** `UseAzureFilesShardStorage()` uses `TryAddSingleton`, as the blob registration
   does, so a node registers one shard storage: the one its setting names. Registering both is not
   supported. `GetServices` would construct both, and the one not selected would refuse its empty
   settings.
8. **A full share is handed back, as any refusal is**, with a message that names it. The
   question was whether 403 `ShareSizeLimitReached` should stay classed as storage this node cannot
   use, which makes the hub move the shard to another node, where the same share is just as full. It
   stays. The hub already bounds that: each node is tried at most once per window (six failure
   timeouts), and once every node has said so the shard stays where it is, unserved (EventId 1779),
   with `melange-log` unhealthy, which is the alarm wanted. A class of its own would need a new
   heartbeat report and a hub path to save at most one wasted takeover attempt per node. A running
   shard is not stopped by a full share at once: its writes go into segments it already has, so it
   stops only when it needs a new one, and an open (which creates its first segment) fails first.
   The fix is the share's provisioned size, and the message says so: *the share '…' is full; raise
   its provisioned size (403 ShareSizeLimitReached)*.

## Built

2026-11-29, on Windows, against the in-memory share. Commits on `phase-40/azure-files`, on top of
phase 39 step 4 (PR #356).

### The code

- **Core:**
  - `ShardStorageKind.AzureFiles` and `AzureFilesShardStorageOptions` (`Cluster:AzureFiles:*`).
  - `ShardLogMaterializer.AddSegment(term, stream, zeroTail)`.
  - The cluster's refusals name the right registration for the kind.
- **Shared, moved out of the blob driver unchanged in behaviour:**
  - `StorageRequests`: the retry loop, the deadline, the transient and refusal tests, EventId 1901.
  - `WorkingCopies`: the working root, the marker and the cleanup.
  - `ShardSources`: reading and locking a filesystem cluster's shard directories for a push.
  - `ShardManifest` gains `Taking` and `Segment.Size`, written only when set, so blob manifests
    serialize byte for byte as before.
- **The driver** (`src/MelangeDB.Storage.Azure/Files/`):
  - `IShareFiles`, the seam: one Files REST call per method, the SDK's exceptions. `ShareFilesClient`
    implements it over `ShareClient`, with the SDK's retries off.
  - `ShardShare`: retries, the two write rules, leases, ranged reads, the zero-tail scan.
  - `ManifestSlots`.
  - `AzureFilesShardStorage`: takeover, identity, listing, reservations, read, follow, delete, push and
    pull.
  - `AzureFilesShardStore`: log shipping, rolls, snapshots, saved files, dead letters, the hand-back.
  - `AzureFilesShardMirror`.

### Found while building

- **An acquire whose reply was lost** is retried and gets 409 (the fake, like a strict service,
  refuses an acquire under the ID already held). Breaking and acquiring again works, but a fault on
  every acquire made it loop. Now a 409 after a lost try is checked with a no-op only the holder may
  make: setting the file's size to what it is. That check works whatever the real service does with
  a repeated acquire.
- **A read that meets a write** cannot be told from damage by the materializer. Unfenced readers
  (replica, backup, pull) read again up to three times before calling it damage. So that this cannot
  hide an ordering bug, the tests that check the last-first ordering assert that nothing was read
  twice.

### Tests

The in-memory share (`FakeShare`) behaves as the table. `FakeShareTests` hold it to the table row by
row, and run against a real share when one is configured. Every Files test runs under `FaultyShare`,
which injects faults (lost reply, busy, dropped, hang, refused) on any kind of call and checks the two
rules from the requests. The in-memory share checks them from what only it knows. A test's end
asserts no call broke either.

`tests/MelangeDB.Storage.Azure.Tests/Files/`:

| Suite | Tests |
| --- | --- |
| `FakeShareTests` | 8: the probe table |
| `AzureFilesStorageSuiteTests` | 12: the shared storage suite (commits across nodes, torn tails, rolls, truncation, small files, listing and delete, published files), identity, originator reservations and races |
| `FilesFenceTests` | 43: the blob fence suite's cases (two owners; an old owner resuming at each of 7 takeover steps, with and without rolls; a takeover at each of 10 of the old owner's own writes; a former owner that does not know; a lone commit at each step; the manifest refused; rolls and truncation before and after the lease; a takeover under a writing owner, under both policies; racing takeovers), and for Files a lower takeover standing down before a higher claim, two long takeovers, and the stale takeover and hand-back above |
| `FilesFaultInjectionTests` | 28: every kind of call failing every other time, for 13 kind and fault pairs; a storm of faults; a hang; a dropped range of a many-range download; an outage past the deadline; closing during an outage; metrics; a refused write; a write that arrived unanswered; records larger than one write, written last piece first under lost replies; an owner dying part way through one; a manifest write cut off; a saved file whose old versions stayed |
| `FilesMirrorTests` | 19: replicas through rolls and truncation, restarts, never ahead of the share, promotion keeping the copy and reading only the rest, the old owner at each promotion step, ordering |
| `FilesReadTests`, `FilesDeleteTests` | 8 and 15: backup reads under a writing owner, at each read step, with no gap; tombstones, late takeovers at each step, a takeover under a later term or claim, a delete finished twice |
| `FilesPolicyAndSettingsTests`, `ManifestSlotsTests` | 18 and 9: pacing, `Interval`, lost commits, saved files held to the log, upload intervals, truncation by whole segments, oversized batches, prefixes, durability settings, working copies, settings refused, NFS and missing shares, the checks themselves; the two slots under torn writes and reads |
| `ZeroTailMaterializerTests` | 11 |
| `FilesRefusalTests` | 4: a full share named in an open's refusal; an owner that commits until its next segment does not fit, then stops saying so and loses nothing; status and error code in every refusal; segments at the configured size, and a size out of range refused |
| `FilesTransferTests` | 11: push and pull, as the blob transfer suite |

In `tests/MelangeDB.Cluster.Tests`:

- **`AzureFilesVariantTests`:** all 18 classes of `AzureBlobVariantTests`, plus the acceptance suite,
  on Files storage over one in-memory share per cluster data root.
- **`AzureFilesClusterTests`:** every test of `AzureBlobClusterTests` (21 with theory rows), the HTTP
  pipeline interceptors replaced by seam decorators.
- **`AzureFilesAgreementTests`** (3).
- **`AzureFilesCommandTests`** (5), `melange shards push|pull --azure-files` run as the command, with
  its parsing, output and exit codes. On the in-memory share the command is handed a storage over it,
  built from the settings its arguments named: the command's one seam, an internal overload of
  `ShardsCommand.Run` taking the storage's factory, which the tests check got the share, the prefix
  and the variable's connection string. On a real share the command builds the storage itself.
  - A filesystem cluster pushed, served by a cluster on the share (which writes), pulled, and booted
    as a filesystem cluster again, with every row, epoch and originator: the Files equivalent of
    `ShardTransferClusterTests`' move.
  - A push and then a pull give back the same term, LSNs, originator, published, saved and appended
    files byte for byte, snapshot, and log records.
  - A push stopped part way (shard 12's manifest refused) exits 1 with the cause, a pull is then
    refused as unfinished, and the push run again exits 0 and finishes it.
  - A share that holds a shard, a missing directory, and the arguments refused before any share is
    reached.

**Each guard was removed once to see a test fail.** One removal at a time, rebuilt, and the tests that
cover it run:

| Guard | Failed |
| --- | --- |
| Files created only under a temporary name and renamed without replace | 12 of 12 (the checks, and the identity and reservation races) |
| Log writes carry the lease ID | `Two_owners…` |
| The manifest read again once its lease is held | `Rolls_before_the_takeover_holds_the_manifest…` |
| A higher term found under the lease refuses the takeover | `A_stale_takeover…` |
| A higher term in the first read refuses before any lease is touched | `A_lower_takeover…` |
| Every unsealed segment leased before it is read | `A_lone_commit…` at `sealed`, `materialized` and `segment-created` |
| The claim | `A_lower_takeover…` |
| A large record written last piece first | `An_owner_that_dies_part_way_through_a_large_record…` |
| Zero tail: a frame cut short is damage | caught by the end-of-stream check that duplicates it; with both removed, 2 `ZeroTail…` tests |
| The manifest written to the other slot | `A_manifest_write_cut_off_part_way…` |
| The slot checksum | 7 of 10 `ManifestSlotsTests` |
| The newest version of a saved file read | `A_saved_file_whose_older_version…` |
| A delete leasing segments before the tombstone | `No_write_is_accepted_once_the_shard_is_a_tombstone…` |
| A backup read taking segments last first | `An_owner_that_moves_on…_between_two_reads…` |
| A replica reading segments last first | `An_owner_that_moves_on…_while_a_replica_reads…` |
| A saved file never stored ahead of the stored log | 2 |
| A push refusing a share that holds a shard | 1 |
| No identity while a push is unfinished | 1 |
| An NFS share refused | 1 |
| The hand-back: an owner whose manifest lease was broken writes no more | `A_stale_takeover…` |

### Run against a real share (2026-11-29)

The owner ran both suites from a VM in the account's region, with a managed identity, against a
provisioned v2 SSD SMB share:

- **The driver's suite:** 190 passed and 1 skipped (the torn manifest write, which needs the
  in-memory share). That includes `FakeShareTests`, so the in-memory share matched the real one row
  for row.
- **The cluster suite's Azure Files classes:** 62 of 103 failed at first. The cause was a full share,
  not the driver's logic. Every open shard took 128 MiB of a 32 GiB share before any data, and the
  tests left their directories behind, so the share filled, and creates got 403
  `ShareSizeLimitReached`. On a fresh 128 GiB share the same tree passed 103 of 103 in 5.8 minutes, and
  left 19.5 GB behind.

That run found three problems, fixed the same day:

1. **A refusal's message hid its cause.** The node logged only "Azure Files refused this node while it
   opened shard 72", because the node logs an exception's message and not its inner ones. Now every
   `ShardStorageUnavailableException` that wraps a refusal says what the service said:
   - it carries the status and error code, such as `(403 AuthorizationFailure)`, and the deadline
     message the last one, such as `(503 ServerBusy)`;
   - a full share is named outright: *the share '…' is full; raise its provisioned size (403
     ShareSizeLimitReached)*;
   - in Files, that covers the open, the identity, every store write (log, manifest, a new segment,
     snapshot, saved file, dead letter) and a replica's refresh; refused creates of a new segment and
     refused snapshots, saved files and dead letters used to surface as the raw `RequestFailedException`;
   - the blob driver's three such messages carry the status and code too, and otherwise behave as
     before.

   Tested with the in-memory share given a capacity: an open on a full share, an owner that commits
   until its next segment does not fit and then stops with the message while losing nothing it was
   told had committed, and refusals of writes, identity reads, opens and refreshes. The blob fault
   tests now check the status in the message.
2. **Capacity per shard:** `Cluster:AzureFiles:SegmentBytes`, 16 MiB by default (decision 4), and the
   manifest's slots cut from 4 MiB to 1 MiB. A new shard now takes about 34 MiB of the share before
   any data, against 136 MiB. [CLUSTERING.md](../CLUSTERING.md#shards-on-azure-files-not-shipped) has the
   arithmetic.
3. **Tests left their directories on a real share.**
   - The driver's tests now remove their directory when they finish, on a real share only.
   - A cluster test's directory goes when the fixture that owns its data root deletes the root: a
     `Cleanup` hook on `IClusterStorage`, skipped when the fixture keeps its data for a second cluster
     over the same root.
   - The tests that name places of their own remove them when the test class is done, after both lives
     of a cluster over a place.
   - On a real share the tests use 1 MiB segments.
   - A cleanup that fails leaves litter and never fails a test.

**The rerun with the fixes** (the same VM, Ubuntu, on a fresh 32 GiB share):

- **The driver's suite:** 192 passed and 3 skipped. The skips are the torn manifest write and the two
  full-share tests, which need the in-memory share's capacity.
- **The cluster suite's Azure Files classes:** 103 of 103 passed in 6.0 minutes.
- **The share afterwards held 0 bytes:** every test removed what it wrote.

### What is still open

- **Thread-pool starvation under load**, measured on a real account on 2026-11-30: the drivers'
  background work now runs on threads of their own, but a reducer call still holds a pool thread while
  its commit waits for the share. See [below](#measured-2026-11-30-the-thread-pool-starved).
- **Handed back, where fenced would be exact.** A takeover breaks the manifest's lease before it can
  write its claim. A former owner whose manifest write is refused in that window finds itself still
  named with no claim, and takes itself for handed back (EventId 1908) instead of fenced. It stops
  writing either way, so nothing is lost or written stale; its node then reports the shard's storage
  unreachable for a shard the hub has already given to the taker. Found by CI, where a fence test's
  background roll landed in the window; the test now waits for that roll before the takeover.
- **Still to look at on a real share:**
  - the two unmeasured behaviours named under the table;
  - commit latency and the share's IOPS at `MinAppendIntervalMs = 20`;
  - a takeover's time by shard size;
  - throttling past `Cluster:FailureTimeoutMs`.

  The load tool can now take the last three: `--azure-files` in `all` and `failover`, with the
  storage's write latency, retries and give-ups in the run's summary. The command lines are in
  [LOAD-TESTING.md](../LOAD-TESTING.md#shards-on-azure-files). They have not been run yet.
- ~~No CLI test of a whole move on Files.~~ **Closed:** `AzureFilesCommandTests` runs whole moves
  through the command, over the in-memory share through an internal seam, and over a real share when
  one is configured (see [Tests](#tests)).
- **Not measured:** how long a push, a pull or a takeover takes.
- **Litter:** temporaries from creates whose reply was lost, and old versions or segments whose delete
  failed, stay until a delete of the shard. Their names carry the term, so a reap removes them.
- ~~The load tool's `failover` has no Azure Files option.~~ **Closed:** `--azure-files`,
  `--azure-share` and `--azure-files-segment-bytes` work wherever `--azure-blob` does (`failover`,
  and now `serve` and `all` for both), each run in a directory of the share of its own, removed at
  the end. Option parsing, refusals and what a node's settings become are tested
  (`ShardStorageOptionsTests`); nothing in the suite reaches a share, since Files has no emulator.
- ~~Aspire covers neither driver.~~ **Closed:** `WithAzureFilesShardStorage(storage, share, prefix)`
  beside `WithAzureBlobShardStorage` ([phase 39's step 5](plan-phase-39.md),
  [ASPIRE.md](../ASPIRE.md)). Files has no emulator, so only the model tests cover it; the nightly
  end-to-end runs on blob storage in Azurite.

## Measured (2026-11-30): the thread pool starved

The load tool's `all` with `--azure-files <uri> --azure-share <s> --fsync commit
--azure-min-append-ms 0 --duration-seconds 120`, from a 4-vCPU Linux VM (`Standard_D4as_v7`): 16
shards on 4 nodes in one process, about 3,000 reducer calls a second.

| Run | Result |
| --- | --- |
| Default thread pool | **Failed.** 70 log writes a second, each p50 8 ms, p99 2,018 ms, max 50 s. 5 requests gave up at the deadline. Replica staleness p99 50 s. Thousands of saved-file uploads timed out (*'x.cursor' could not be stored … Azure Files did not create '…' within …*). |
| Default, `--azure-min-append-ms 20` | Hung for 40 minutes; a shard closed itself (*did not append to the commit log within …*). |
| Default, 64 shards | Never served a call: every shard failed *did not append to the commit log within …ms*, each a `TaskCanceledException` from the SDK's own attempt timeout. |
| Blob, default | The load tool's client crashed on a 3.75 s upstream handshake timeout. |
| `DOTNET_ThreadPool_ForceMinWorkerThreads=256` | **Passed.** 465 writes a second, p99 19 ms, max 129 ms, no retry, nothing unavailable. Reducer calls p50 26 ms, p99 200 ms. |
| Filesystem, no Azure | Passed: calls p50 14 ms, p99 29 ms. |

**The cause is thread-pool starvation.** The drivers make blocking requests, on .NET thread-pool
threads. The pool adds a thread or two a second when its threads block, so work queues behind
itself until requests miss their deadlines.

### What ran on the pool, and what thread ships

- **The commit path, on the caller's thread.** `FileCommitLog.WaitDurable` elects one of the waiting
  commits as the flusher. That thread calls `IShardLogShipper.Pace` and `Ship` (`ShipBatch`, then
  `ShipBuffered` under `_fsyncLock`); the others park in `Monitor.Wait` until it is done. On a shard
  node the caller is a reducer call: `MelangeSocketConnection.HandleCallReducer` runs it synchronously
  in the connection's receive loop, on a pool thread, and a node link's requests are dispatched with
  `Task.Run`. So **every log write ran on a pool thread**, and every commit waiting for it held one.
  Under `FsyncPolicy = Interval` the commit log's timer ships, also on the pool. A ship that found its
  segment full and nothing prepared waited for the preparation, `StartPreparation().GetAwaiter().GetResult()`,
  which itself waited in the pool's queue.
- **Saved files' uploads:** a `System.Threading.Timer` per store; the callback (`UploadTick`, then
  `Upload`) made a create, a rename and a delete per saved file, one after another.
- **Segment preparations:** `Task.Run(Prepare)` (create the next segment, lease it, write the
  manifest). Blob seals: `Task.Run(SealPrevious)`.
- **Replicas' refreshes:** the shard node started each with `Task.Run(() => mirror.Refresh())`, every
  500 ms per replica.
- **Fan-outs:** `Parallel.For` in `ShardShare.Fetch` (ranged reads: takeovers, replicas, backups),
  `ShardBlobs.DownloadRanges`, the Files snapshot upload, and both drivers' `ReadPublishedFiles`.
  `Parallel.For` runs its iterations on the caller and on pool threads.
- **Hidden: a new connection.** The SDK's `SocketsHttpHandler` makes a connection asynchronously, on
  the pool, even for a synchronous request, and the request waits for it. On a starved pool a request
  that needs a new connection waits behind everything queued. That is how a write took 50 s, and why
  the 64-shard run's requests ended in the SDK's attempt timeout.
- **A close** waited for a preparation in flight without a bound, and up to 30 s for an upload tick
  queued on the starved pool; a node closes its shards one after another.

### The reproduction

`tools/MelangeDB.StorageThreads` runs the same shape without Azure, in one process, so the pool's
settings are the run's (`--min-threads N` calls `ThreadPool.SetMinThreads`; `DOTNET_PROCESSOR_COUNT=4`
stands in for the VM):

- 16 shards on 4 storages, the Azure Files driver over the in-memory share (`--driver blob`: Azurite);
- 384 callers committing about 3,000 a second, each one call at a time **from a pool thread**, as a
  connection's receive loop does (`--callers threads` gives each its own thread instead);
- each request 8 ms (15 ms on Windows, whose sleep is coarser), 1% of them about 250 ms;
- a new connection made on the pool, 20 ms, as the SDK makes one; idle ones dropped after a minute;
- 4 saved files per shard, one rewritten every 50 ms; a warm replica of each shard on the next node.

```bash
DOTNET_PROCESSOR_COUNT=4 dotnet run -c Release --project tools/MelangeDB.StorageThreads -- --duration-seconds 60
```

It fails as the account did (60 s, Windows, 32 logical processors shown as 4):

| Build | Pool | Calls/s | Call p99 / max ms | Write max ms | Gave up | Stale p99 | |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Before | default (4) | 7 | 60,000 / 62,639 | 62,616 | 4 | 60 s | FAIL |
| Before | min 64 | 3 | 60,217 / 60,217 | 60,192 | 0 | 60 s | FAIL |
| Before | min 128 | 2,997 | 400 / 404 | 388 | 0 | 0.8 s | PASS |
| Before | min 256 | 2,999 | 400 / 583 | 387 | 0 | 0.8 s | PASS |
| Before | default, callers on threads of their own | 2,998 | 400 / 542 | 386 | 0 | 0.8 s | PASS, pool at most 16 threads |
| Before, 64 shards | default, callers on threads of their own | 2,893 | 300 / 2,388 | 2,358 | 0 | 1.0 s | PASS, pool at most 34 threads |

The call p99 of 400 ms is the injected tail: one write in a hundred takes about 250 ms, and every
commit waiting on it waits with it.

### The fix: the storage's own threads

`StorageWorkers`, one set per storage instance, shared by every store and mirror it opens:

- **Bounded:** at most `Cluster:AzureBlob:IoThreads` / `Cluster:AzureFiles:IoThreads` threads; 0, the
  default, is twice the logical processors, from 16 to 64. A thread starts when work arrives and none
  is free, and ends after 30 s with nothing to do, so a storage with nothing to do holds none.
- **Three lanes.** *Urgent*: segment preparations, which a commit may wait for. *Background*:
  saved-file uploads, blob seals, fan-out helpers. *Refresh*: replicas' refreshes, which can be long.
  Urgent work goes first and may use every thread; the other two leave it at least one in eight, and
  refreshes take at most half.
- **Uploads** tick from one clock thread per storage, which only queues them. A tick still queued or
  running when the next is due is skipped, as `_uploadActive` already skipped it.
- **Preparations** run in the urgent lane, still one at a time per store, still before the switch; a
  ship that needs one waits for it there, never in the pool's queue. Blob seals run in the background
  lane.
- **Refreshes:** `IShardMirror.RefreshAsync()`, which the shard node now calls. Its default is
  `Task.Run(Refresh)`, as before, for a driver whose refresh does not block; both Azure mirrors run it
  in the refresh lane. One caller at a time, as `Refresh`.
- **Fan-outs** (`StorageWorkers.ForEach`) replace `Parallel.For`: the caller takes indices itself and
  helpers queued in the background lane join in. The caller never waits for a helper that has not
  started, so a fan-out never waits behind other work, and a failure throws as `Parallel.For` threw.
- **A close** stops the uploads first (a tick queued is dropped, one running is waited for), and waits
  at most 30 s for an upload or a preparation; EventId 1909 when it stops waiting for a preparation,
  which then finishes or fails on its own and is fenced by the next owner's lease either way.

Order, fence and manifest rules are unchanged: the same code runs, on other threads. The adversarial
suites pass unchanged. `FilesStorageThreadsTests` and `StorageThreadsTests` drive each driver from a
thread of their own and record the thread of every request: none may be a pool thread, and uploads,
preparations, seals and refreshes must be on the storage's threads. The caller's own thread makes
only what it asked for and waits for, which the tests name: the commit log's writes (`Ship`), a
snapshot's publication and the truncation after it, and their manifest writes. The Files test fails
on the code before this change.

**Shipping stays on the caller's thread.** Moving `Ship` to the storage's threads, with the commit
waiting for it, was measured: with the storage making no request on the pool at all (0.2%), the run
still collapsed (6 calls a second, 6 requests given up). The waiting commit holds its pool thread
either way.

### After the fix

| Build | Pool | Calls/s | Call p99 / max ms | Write max ms | Gave up | Stale p99 | |
| --- | --- | --- | --- | --- | --- | --- | --- |
| After | default (4) | 4 | 60,000 / 51,875 | 51,875 | 17 | 60 s | FAIL |
| After, 120 s | default (4) | 938 (about 1,500 after 50 s) | 400 / 7,547 | 7,547 | 3 | 60 s | FAIL |
| After | min 64 | 1,702 | 400 / 18,720 | 18,346 | 0 | 0.8 s | FAIL (rate only) |
| After | min 128 | 2,999 | 400 / 706 | 386 | 0 | 2.0 s | PASS |
| After, no new connections | default (4) | 719, from 291 to 1,232 | 400 / 722 | 385 | 0 | 0.8 s | FAIL (rate only) |
| Ship on the storage's threads | default (4) | 6 | 4,000 / 5,340 | 5,314 | 6 | 60 s | FAIL |

- **The storage's own work is off the pool.** Every request left on a pool thread was one a caller
  made for itself: the log writes, from the committing caller, and the closing shards' last uploads,
  from the thread that closed them. Uploads, preparations, refreshes and fan-out helpers made none.
- **It lowered the pool a node needs.** At a minimum of 64 threads the run went from collapsed
  (3 calls a second, 60 s writes) to 1,702 calls a second with nothing given up.
- **It did not make the default pool perform like the raised minimum.** What still starves the pool
  is the commit path: each reducer call holds a pool thread while its commit waits for the write to
  the share, about 3,000 × 35 ms ≈ 100 threads at this rate, and the SDK makes a new connection on
  that same pool. With callers on threads of their own the run passed even before the fix; with
  callers on the pool it fails after it, unless the pool's minimum covers them.

**So, until reducer calls stop holding a pool thread while they wait for the storage**, a node on
Azure storage needs the pool's minimum raised to cover its commits in flight, about the call rate
times the commit latency, with room: `DOTNET_ThreadPool_ForceMinWorkerThreads=256` passed on the real
account, and 128 passed here (`System.Threading.ThreadPool.MinThreads` in `runtimeconfig.json`, or
`ThreadPool.SetMinThreads` at startup, does the same). The ways out, not built here:

- the server runs a call whose shard's log is shipped on threads of its own, awaited by the
  connection's receive loop, so the wait holds no pool thread (`--callers threads` is that case, and
  passed before the fix);
- or the commit waits asynchronously: the engine appends under its lock as now and the connection
  awaits the durable watermark, with shipping on the storage's threads.

The owner re-measures on the real account.
