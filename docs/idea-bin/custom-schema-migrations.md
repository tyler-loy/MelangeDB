# Custom schema migrations

**Shape:** a destructive schema change can come with a **migration**, a piece of application code
that the boot runs instead of refusing. The migration reads the old rows through generated,
typed accessors and writes the new ones. It runs in one transaction with the marker that starts
the new shape's reign. If it throws, the boot refuses exactly as it does today, and nothing is
written.

Today's rule is "additive is automatic and loud; destructive is refused and manual"
([MIGRATION.md](../MIGRATION.md)). This entry keeps the first half and the refusal. It adds a
third answer to "the shapes differ destructively": *and the code says what to do about it*.

```csharp
// Migrations/M0007_ScoreToLong.cs: the skeleton written by `melange migrate generate`
[Migration(From = "player@3f9a…")]   // the old shape's hash, not an LSN (see "Which migration runs")
public sealed class ScoreToLong(ILogger<ScoreToLong> log) : IMigration
{
    public void Migrate(MigrationContext ctx)
    {
        foreach (var old in ctx.Dropped.Player.Iter())       // PlayerV3: generated from the sidecar
        {
            ctx.Db.Player.Insert(new Player
            {
                Id = old.Id,
                Name = old.Name,
                Score = old.Score,                          // uint → ulong
                Level = 1 + (int)(old.Score / 1000),
            });
        }

        log.LogInformation("Migrated {Count} players", ctx.Dropped.Player.Count);
    }
}
```

- **`ctx.Dropped`** gives typed read access to every table whose shape changed destructively, as
  that table's *old* shape. Old rows are decoded through the shape history, which every reader
  already uses. A dropped table can only be read. When the migration commits, any row it did not
  carry forward is gone.
- **`ctx.Db`** is the ordinary transactional view of the new schema. Within that one transaction
  the migration can insert, update, delete, and read its own writes.
- **Migrations are DI services**: constructor injection, `ILogger`, and `IConfiguration`. That
  follows the project's DI-first rule. A migration runs once and its *effects* go to the log, not
  its code (see below). So, unlike a reducer, it does not have to be deterministic. It still
  shouldn't do I/O it can't repeat, because a refused boot runs it again on the next start.
- **`melange migrate generate`** reads the `melange.shape` sidecar, either from a data directory or
  from a running node's `GET /melange/schema`. It compares that with the build's schema and writes
  one file: old-shape row structs (`PlayerV3`), the `[Migration]` class, and a body that copies
  every column that still matches by name and kind. It leaves a `// TODO` at each column it can't
  map. It is the dry run `ShapeCompatibility.Compare` already supports, plus a code emitter.
- **Renames become expressible.** A column rename is a removal plus an addition, so it refuses today.
  With a migration it is a one-line body. The engine still never guesses a rename.

## How it sits on the log

The log is the source of truth, and old-shape records stay in it after a deploy. So the
question is what replay does when it meets them.

- **The migration's writes are logged as ordinary operations**, in one transaction at the marker:
  "drop the old generation of `player`" followed by inserts in the new shape. Replay never runs user
  code. It replays the effects, the same way it replays a reducer.
- **The old generation needs a home while replay is below the marker.** Pre-marker records decode
  under the old shape into a hidden *dropped generation* of the table in the hot store. The
  migration transaction's drop operation discards that generation. Additive migration never needed
  this, because it could re-encode old rows into the new shape on the fly. A destructive change
  can't be re-encoded; that is exactly why it is destructive.
- **Simpler v1 alternative:** make the sealing snapshot mandatory. Then a migration boot that can't
  snapshot refuses, and recovery always starts at or above the marker. That drops the hidden
  generation but leaves no replay path through the marker for anything else that reads below it,
  so the next bullet still applies.
- **Readers that stream below the marker get re-established, not transformed.**
  - Lagging Postgres appliers: the backplane table is recreated and refilled from the hot store at
    the marker LSN. That is the existing EventId 1609 fill, and it avoids replaying one huge
    transaction through the applier.
  - Resume replay, and replica and border streams: these already start a new epoch at a schema
    change and fully re-establish.
  - The archive tier is out of scope. A destructive change to an `Archive` table still refuses,
    and the existing move-to-a-new-table path stays the answer.

## Which migration runs

- **Matched by the old shape's content hash, per table, not by LSN.** Each shard's sidecar fences
  its entries at its own LSNs, so an LSN can't name the same step across a cluster. A hash of the
  old table shape can.
- **Migrations chain.** In a cluster, an application schema change is already a stop-the-fleet
  deploy ([phase 35](../road-to-0.6/plan-phase-35.md)), and every opened engine migrates on its
  next boot. Shards open lazily, though. A shard first opened three deploys later sits three
  migrations behind and must run them in order. So a migration stays in the build until no
  engine's sidecar still holds its from-shape.
- **That needs a check.** `melange migrate status` would list, per shape hash, which shards still
  hold it, so removing an old migration from the build is a decision made with data. A build that
  meets a from-shape with no matching migration refuses the same way it does today.
- **Hub and shards migrate independently.** Each engine runs only the migrations for tables it
  holds. A `Replicated` table migrates on the hub, and its replicas re-establish across the new
  epoch.

**Status:** **undecided** (2026-12-20). This came from the SpacetimeDB v2.19.0 survey. That
release shipped the same feature for Rust modules: `MigrationContext<Dropped>`,
`spacetime migrate generate`, and atomicity with the module update. That makes it a parity gap,
and the reference game was ported from SpacetimeDB. The manual recipe in
[MIGRATION.md § The refusal](../MIGRATION.md#the-refusal) works, but it takes three deploys and
isn't atomic. Dropping data you have truly abandoned has no mechanical path at all.

## What it costs and what it touches

- **The engine's boot path.** `ShapeCompatibility.Compare` gains a third verdict, *destructive but
  migrated*. The migration-boot path in `MelangeEngine` (marker, sidecar entry, sealing snapshot)
  gets a transaction body in front of it. The refusal machinery, `SchemaShapeException` and
  `ShapeGuard`, stays as it is and becomes the no-migration branch.
- **The hot store.** Either the hidden dropped generation (a second table id per migrated table,
  living only below the marker) or the mandatory-snapshot rule. The second is much smaller.
- **Transaction size.** Migrating a 10M-row table is one transaction. Group commit, the write set's
  memory, shard-HA replication, and any size limit on a single log record all see it.
  - Measure before building: the write-set peak and the commit time for the reference game's
    largest table rewritten in one transaction.
  - If one transaction proves too large, the answer is a migration that commits in batches under
    the marker, so the reign starts only after the last batch. That costs atomicity, so it should
    be opt-in rather than the default.
- **Code generation.** The CLI's emitter for old-shape structs, and the source generator's
  `ctx.Dropped` accessors. Those come from attributes in the migration file, not from the live
  schema, so the generator doesn't need the sidecar at build time.
- **The Postgres backplane.** A destructive change means destructive DDL. Rather than altering the
  table in place, drop it, recreate it, and refill it under `Postgres:AutoMigrate`. With
  `AutoMigrate` off, the stall prints the DDL, as it does today.
- **Clients.** Nothing new. A destructive change still refuses outdated bindings at subscription
  time ([CLIENT-BINDINGS.md](../CLIENT-BINDINGS.md)).
- **Tests.**
  - The phase 16 fixture shapes: migration commits, throws, and is chained across two deploys.
  - A shard opened late.
  - A lagging applier crossing the marker.
  - Crash recovery between the migration's commit and its snapshot, which exercises the
    dropped-generation path if that variant is built.
- **Size.** About one phase. The boot path and the generator are the bulk. The cluster chain and
  `migrate status` are the part most easily under-scoped.

## Reopening trigger

A named consumer has to make a destructive change on live data that the manual recipe can't do
safely, either because it needs more than one maintenance window or because the intermediate
deploys would be visible to players. A recorded deploy where the manual recipe went wrong also
counts. The parity gap with SpacetimeDB is context, not a trigger. A port blocked by the gap would
be a trigger.
