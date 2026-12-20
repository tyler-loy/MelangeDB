# File storage on S3, Azure Blob, or a custom driver

**Shape:** applications can store files (avatars, screenshots, user-made maps, attachments) through
MelangeDB. The bytes go to an object store behind a pluggable driver. Tables hold a `FileId` column
that refers to them. A reducer decides who may upload and who may delete. Downloads go straight to
the object store and never touch a transaction.

```csharp
builder.Services.AddMelangeDb(db => db
    .UseFileStorage(files => files.UseS3())            // or .UseAzureBlob(), .UseFileSystem(), .Use<MyStore>()
    ...);

[Table] public partial struct Avatar
{
    [PrimaryKey] public Identity Owner;
    public FileId File;                                // a new column kind: the engine can find references
}

[Reducer(Kind = ReducerKind.FileUpload)]
public static void AllowUpload(ReducerContext ctx, UploadRequest upload)
{
    if (ctx.Db.Player.Identity.Find(ctx.Caller) is null) throw new RejectedException("Only registered players may upload.");
    if (upload.Length > 2 * 1024 * 1024 || upload.ContentType != "image/png") throw new RejectedException("PNG up to 2 MiB.");

    var avatar = new Avatar { Owner = ctx.Caller, File = upload.File };
    if (ctx.Db.Avatar.Owner.Find(ctx.Caller) is null) ctx.Db.Avatar.Insert(avatar);
    else ctx.Db.Avatar.Update(avatar);                 // the old FileId loses its reference; the sweeper takes it
}
```

## The flow

- **Upload** is `POST /melange/files`, authenticated like `/melange/call`.
  1. The node streams the body to the store under a *pending* key, hashing it on the way.
  2. It then dispatches the `FileUpload` reducer with an `UploadRequest`: the new `FileId`, the
     length, the declared content type, the SHA-256, and the caller.
  3. If the reducer commits, the file is accepted, and any row the reducer wrote now refers to it.
     If the reducer throws, the pending object is deleted. That way the bytes are durable before
     the row that refers to them is.
  4. The response carries the `FileId` and a `FileRef`.
- **`FileRef` is a capability, not a lookup.** It is the `FileId` plus an HMAC tag from a key ring
  (`Files:SigningKeys`, rotated like any key ring), optionally with an expiry.
  - Any node, or the gateway, can verify it without reading a table.
  - `GET /melange/files/{fileRef}` verifies it, then either redirects to a short-lived pre-signed
    URL (S3 presigned GET, Azure SAS) or proxies the bytes when the driver can't pre-sign. That is
    a `Files:Download = Redirect | Proxy` setting.
  - Rows decide who learns a `FileRef`, so visibility is whatever the table's `IRowPolicy`
    already says. A public avatar puts the ref in a public row; a private attachment puts it in a
    row only the participants can see.
- **Deletion is reachability, not a call.** A file is live while some committed row holds its
  `FileId`. A `FileDelete` reducer (the `allow_file_delete` equivalent) is just a reducer that
  removes the referencing row. Once nothing refers to the file and a grace period has passed, a
  sweeper deletes the object. The grace period (`Files:DeleteAfter`) is what keeps backups and
  point-in-time restores from pointing at deleted bytes, so it should be at least the backup
  retention.
- **Counting references.** Each engine keeps a reference count per `FileId` in an engine-owned
  system table, updated in the same transaction as the row write. When a count reaches zero, the
  engine publishes a domain event through the existing outbox. Handoff moves rows between shards,
  so a count can drop to zero on one shard while it rises on another. For that reason the sweeper
  on the hub asks every engine for a point lookup before it deletes. In a single-node deployment
  that is one lookup.

## Drivers

`IFileStore` is async only: put (create-only), open-read, delete, pre-sign (optional; null means
proxy), and list pending keys for the sweeper. Each driver is its own package, the way
`MelangeDB.Storage.AzureBlob` is:

| Package | Covers | Notes |
| --- | --- | --- |
| `MelangeDB.Files` (core) | The flow, `FileId`, the sweeper, and a **file-system driver** | The file-system driver is for development, tests, and single-node hosts with a real disk. |
| `MelangeDB.Files.S3` | AWS S3 and anything that speaks its API: MinIO, Cloudflare R2, Backblaze B2, Wasabi, GCS interop | `ServiceUrl` plus path-style addressing select a non-AWS endpoint. `If-None-Match: *` gives create-only puts where the service supports it. |
| `MelangeDB.Files.AzureBlob` | Azure Blob Storage | Reuses the credential setup of `UseAzureBlobShardStorage`. SAS for pre-signing. |
| Custom | `files.Use<TStore>()` registers any `IFileStore` from DI | For example GCS natively, an on-premises store, or a CDN origin. |

This is a separate interface from `IShardStorage`, and deliberately so. Shard storage is a fenced,
ordered system of record for logs. File storage is immutable blobs with no ordering and no owner
term. A deployment might put shards on a file system and files on S3, or the other way round.

**The lesson from phase 39 applies.** The Azure shard driver was built but held out of 0.6.0
because its commit wait starved the thread pool under game load
([plan-phase-39.md](../road-to-0.6/plan-phase-39.md#measured-2026-11-30-thread-pool-starvation-and-not-shipped-in-060)).
File I/O must never be on the commit path or behind a synchronous wait. Uploads stream before
the reducer runs, downloads bypass the engine, and deletes happen in the sweeper.

## Not in v1: files created by a reducer

SpacetimeDB 2.19 lets a reducer call `ctx.files().create(bytes)`, limited to 16 MiB per file and
64 MiB per transaction. Here a reducer can't do I/O, and a reducer's effects must replay from the
log. That leaves two ways to build it:

- **Put the bytes in the commit log.** This is the wrong place: every replica, snapshot, and
  applier would carry them.
- **Stage the bytes in a durable local spool**, fsynced with the group commit, and upload after
  the commit. Recovery re-uploads what is still in the spool, and a download that arrives before
  the upload gets a retryable 404.

The spool works, but it is a second durability path. v1 leaves it out until a consumer needs
server-generated files. Until then, a reducer can produce bytes for a client or a producer to
upload.

**Status:** **undecided** (2026-12-20). This came from the SpacetimeDB v2.19.0 survey, which
shipped S3-backed file storage for Rust modules: `FileId`/`FileRef`, `allow_file_upload` and
`allow_file_delete` lifecycle reducers, and HTTP upload and download. MelangeDB has nothing
equivalent. An application would stand up its own upload service, or put files in `Bytes`
columns. `Bytes` columns put them in the log, every snapshot, and every replica, which is the case
`Snapshots:IntervalBytes` already mentions ("a blob-heavy table").

## What it costs and what it touches

- **A column kind.** `FileId` would be `ColumnKind` 17, a fixed 16 bytes. It touches:
  - the row format and the shape sidecar;
  - the wire, plus the C# and TypeScript client code generators;
  - the Postgres mapping (`uuid`) and `melange inspect`.

  The alternative, a `[File]` attribute on a `Bytes` column, avoids the new kind but makes
  reference counting depend on an attribute the shape history must also record. The new kind is
  cleaner, and it is a client-conformance change ([CLIENT-CONFORMANCE.md](../CLIENT-CONFORMANCE.md)).
- **Two reducer kinds**, `FileUpload` and `FileDelete`, along with the server endpoints and the
  socket session's auth. Uploads are HTTP-only. A WebSocket frame is the wrong carrier for
  megabytes, and `Transport:MaxMessageBytes` is 4 MiB.
- **Reference counting.** One system table per engine, maintained inside the write set. That cost
  only falls on tables with a `FileId` column. Plus the sweeper on the hub and its outbox events.
- **Backup and restore.** `GET /melange/backup` captures rows, not objects. A restore relies on the
  grace period, so the docs must say plainly that the object store's own versioning or replication
  is what backs up the bytes.
- **Request cost and latency.** A PUT per upload and a GET (or a redirect) per download are paid by
  the client's request, not the game loop. There is no commit-path latency to measure, which is
  the main difference from [object-storage-driver.md](object-storage-driver.md).
- **Tests.** Azurite and MinIO in CI (the shard drivers already need both), the file-system driver
  everywhere else, and a test that the sweeper never deletes a file a restored backup still refers
  to.
- **Size.** One phase for the core, the file-system driver, and one cloud driver. Each further
  driver is small. Reducer-created files would be a second phase.

## Reopening trigger

A named consumer stores user-generated files, such as avatars, shared maps, or screenshots, and
would otherwise build a separate upload service. Or the hot store shows a `Bytes` column holding
file-sized values, for example a measured share of log bytes from rows over 64 KiB. Either one,
plus a decision on which cloud driver ships first.
