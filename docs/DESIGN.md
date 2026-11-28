# MelangeDB — Design

MelangeDB is a C# alternative to SpacetimeDB: a relational store where your application logic runs
*inside* the transaction boundary, and connected clients subscribe to live query results instead of
polling an API.

It exists to fix three specific things about SpacetimeDB.

| Problem | Fix |
| --- | --- |
| No innate clustering | Tables declare a `Placement`; one commit log per shard, one writer per shard. The *sharding function itself is yours to define* — spatial partitioning and instancing are both first-class. See [CLUSTERING.md](CLUSTERING.md). |
| Whole dataset pinned in RAM | Stores are *projections* of the log with their own paging and spill-to-disk. Working set, not total set, bounds memory. |
| Statics everywhere, no DI | MelangeDB is a NuGet library inside **your** host process. Reducers are DI-resolved classes. `IConfiguration`, `ILogger<T>`, and `IOptionsMonitor<T>` are constructor-injected like any other service, so Azure App Configuration and feature flags just work. |

## 1. Shape of the thing

MelangeDB is **not a server you deploy.** It is a package you add to a .NET Worker Service or ASP.NET
Core app. Your reducers compile into your executable, which you fully control.

```csharp
var builder = Host.CreateApplicationBuilder(args);

// Azure App Configuration, feature flags, whatever — this is just the normal host.
builder.Configuration.AddAzureAppConfiguration(/* ... */);

builder.Services.AddMelangeDb(melange =>
{
    melange.UseHotStore(o => o.Path = "./data/hot");            // world state machine
    melange.AddPostgres(builder.Configuration                    // optional "servicey" tier
        .GetConnectionString("Melange"));
    melange.AddTablesFrom(typeof(Player).Assembly);
    melange.AddReducersFrom(typeof(Program).Assembly);
});

var app = builder.Build();
app.MapMelangeSocket("/melange");
app.Run();
```

Consequences of this choice, stated plainly:

- **No module ABI, no WASM, no `AssemblyLoadContext`.** The entire class of problems that produced
  SpacetimeDB's statics disappears, because there is no host/guest boundary to marshal across.
- **No sandbox.** Reducer code runs with the host process's full authority. That is a deliberate
  trade: this is *your* code in *your* exe, not untrusted third-party modules.
- **Deployment is `dotnet publish`.** No `melange-cli publish`, no separate database process to
  operate.

## 2. Data model

Tables are `partial struct` mutated with `with` expressions — value types keep allocation off the
reducer hot path. Attributes describe schema; a source generator turns them into registrations and
serializers.

```csharp
[Table(Public = true)]                        // hot tier, syncable to clients
public partial struct Player
{
    [PrimaryKey] public Identity Id;
    [Index]      public int RoomId;
    public float X;
    public float Y;
}

[Table(Tier = StorageTier.HotWithRelationalBackplane)]   // hot, plus a Postgres copy; private by default
public partial struct Registration
{
    [PrimaryKey, AutoInc] public long Id;
    [Unique] public string Email;
    public DateTimeOffset CreatedAt;
}
```

Four orthogonal knobs, and conflating any two of them is a design error:

- **`Tier`** — *where the row is stored.* Hot (default); HotWithRelationalBackplane — hot, with a
  Postgres copy the applier projects from the log (called `Relational` until 0.3); or Archive —
  Postgres only, for unbounded history: reducers append and delete by key and cannot read, and the
  rows are in no hot store, snapshot, or backup archive. `KeepKeys = true` keeps an archive table's
  keys alone in the hot store, so a reducer can still ask `Contains(key)`. Postgres is opt-in, so a table only lands
  there if it asks to, and a deployment only needs Postgres if some table asks to.
- **`Public`** — *may this table sync to clients at all?* **Private by default.** A private table is
  server-internal and no subscription may name it.
- **`Residency`** — *must this table stay wholly in memory?* See §8.
- **`Placement`** — *which node holds it in a cluster?* Partitioned, Replicated, Global, or Local.
  Single-node deployments ignore it. See [CLUSTERING.md](CLUSTERING.md).

`[AutoInc]` sequence values are assigned into the write set **before** the log append, from a durable
per-table sequence recovered on startup — otherwise replay would reassign different ids. The contract is
**unique, not dense**: gaps are normal, which is what lets a clustered deployment allocate from
originator-prefixed ranges without coordination (see [CLUSTERING.md](CLUSTERING.md)).

## 3. Scheduled and lifecycle reducers

Not all reducers are called by clients, and in a simulation most of the interesting ones aren't.

**Scheduled reducers** drive world simulation: AI ticks, resource respawn, growth, decay, expiry,
compaction. Timers are stored **as rows** in a private table, which makes scheduling transactional and
recoverable — a schedule survives a crash because it lives in the log like any other data.

```csharp
[Table(Scheduled = nameof(TickCreatures))]
public partial struct CreatureAiTick
{
    [PrimaryKey, AutoInc] public ulong Id;
    public ScheduleAt ScheduledAt;            // a one-shot instant, or a repeating interval
}
```

**Lifecycle reducers** fire on session transitions, and an **init reducer** fires once on a database
that has never committed anything:

```csharp
[Reducer(ReducerKind.ClientConnected)]    public void OnConnected(ReducerContext ctx) { }
[Reducer(ReducerKind.ClientDisconnected)] public void OnDisconnected(ReducerContext ctx) { }
[Reducer(ReducerKind.Init)]               public void Seed(ReducerContext ctx) { }
```

"A client session began" must stay distinct from "someone ran an admin query." Conflating the two
forces every module to special-case tooling identities to avoid spawning ghost player rows.

`Init` exists because a timer row has to come from somewhere. Its cluster form is the load-bearing
one — a shard is created the first time someone arrives in it, and a shard-executed init reducer is
the only thing that can put rows in that new engine before it starts ticking (see
[CLUSTERING.md](CLUSTERING.md)) — but it fires on any fresh engine, so the same seed runs in a
single-node deployment. "Fresh" is a log with no head, which is why recovery and shard reassignment
never re-seed and a crash before the first commit does.

Timers must be **data, not code**. An inline `[Cron("*/5 * * * *")]` attribute would be simpler to read,
but static code cannot be partitioned, transactionally scheduled, or rescheduled at runtime. Because a
timer is a row, it inherits everything rows get: it commits atomically with the work that scheduled it,
it survives a crash, and — per [CLUSTERING.md](CLUSTERING.md) — it inherits its table's `Placement` and
so fires on whichever node owns its shard. No global timer wheel, no leader election for scheduling.

## 4. Reducers

A reducer is a method on a DI-resolved class. It is invoked with a scoped `IServiceProvider`, so it
can take dependencies like anything else in the host.

```csharp
public sealed class CombatReducers(
    IOptionsMonitor<CombatSettings> settings,       // hot-reloads from App Configuration
    ILogger<CombatReducers> logger)
{
    [Reducer]
    public void Attack(ReducerContext ctx, Identity target, int weaponId)
    {
        if (!settings.CurrentValue.PvpEnabled) throw new RejectedException("PvP is off");

        var attacker = ctx.Db.Player.Id.Find(ctx.Caller)
            ?? throw new RejectedException("not joined");

        // ... mutate through ctx.Db; nothing touches disk here
        logger.LogDebug("{Attacker} hit {Target}", ctx.Caller, target);
    }
}
```

`ReducerContext` supplies everything ambient so that reducers stay deterministic and replayable:
`ctx.Caller` (identity), `ctx.ConnectionId`, `ctx.Timestamp`, `ctx.Random` (seeded per transaction attempt),
and `ctx.Db` (the transactional view). Using `DateTime.Now` or `new Random()` directly is a bug, and the
analyzer should say so.

`ctx.Random` comes from an `IReducerRandomProvider` resolved from DI. The default seeds a 64-bit generator
from a stable hash of the caller, the full timestamp, and the engine's attempt sequence, which buys two
promises: the same calls in the same order draw the same numbers in every process, and no two attempts
draw the same stream. It once seeded from `(int)micros ^ caller.GetHashCode()`, which broke both — .NET
randomizes `GetHashCode` per process, and one caller in one microsecond repeated (issue #156). Recovery
depends on neither promise, because the log records row operations and a restart never re-runs a body;
they exist for tests and debugging. A test that needs a particular roll registers its own provider
rather than searching for a seed.

**No I/O in a reducer body.** Reads are served from an overlay — write set on top of the store — and
writes accumulate in the write set. A reducer either returns (commit) or throws (abort, nothing
appended).

### The write lock covers the whole body, not just the commit

An engine has one global write lock, and `MelangeEngine.Invoke` takes it around the *entire*
transaction: the reducer body, the commit guards, the buffered log append, the commit observers,
and any automatic snapshot the commit happens to trigger. Nothing about a reducer runs
concurrently with another reducer on the same engine. The one thing that runs *outside* the lock —
since phase 17 — is the durability wait: the append buffers, the lock releases, and the caller
then waits until a shared fsync covers its record (group commit), so concurrent commits batch
their flushes while each still returns only once durable. What never changed: the caller's return,
and anything leaving the process, gate on durability; the lock does not. (This is the default and it is what the rest
of this section describes; a reducer may opt out per-reducer — see [snapshot
isolation](#snapshot-isolation-for-the-sweep-that-windowing-cannot-save) below — and opting out is
a decision with a correctness precondition, not a tuning knob.)

So a reducer that spends 75 ms walking rows in memory before it writes anything holds every other
transaction in the database still for 75 ms, whether or not it ends up committing much. The
question a module author is answering is therefore not *"is this reducer slow for its caller"* but
**"how long may this hold the entire world still."** The lock is per engine, and a shard node runs
one engine per shard, so in a cluster "the world" means that shard — see
[CLUSTERING.md](CLUSTERING.md).

**Reads are not affected.** Committed reads and subscription fan-out go through a lock-free view
over the hot store, so queries, deltas, and policy evaluation continue while a writer is in its
body. Single-writer means one *writer*, not one thread.

The consequence worth acting on: **a long sweep should be windowed across many short transactions
rather than run as one.** Take a few hundred rows per tick and carry a cursor, rather than walking a
million in one reducer — the sweep takes the same total time, but the world is only frozen in
slices. `MELANGE0017` already pushes toward windowing for scans over non-resident tables; the lock
scope is why windowing matters even when every row is `Resident` and the scan touches no disk.

`Telemetry:SlowReducerMs` is the alarm for this, and it is best read as *"how long is it acceptable
to freeze the world"* rather than "how slow is too slow" — see
[OBSERVABILITY.md](OBSERVABILITY.md).

### Snapshot isolation, for the sweep that windowing cannot save

Windowing works when the work divides. Some sweeps don't divide cleanly — they read widely to decide
whether to write at all, and the reading is the expensive part. `[Reducer(Isolation =
Isolation.Snapshot)]` runs such a body **outside** the write lock, against a read view pinned at one
LSN, and serializes only the commit: reconcile, the guards, the append, and the post-commit fan-out.

**The rule that decides whether a reducer qualifies:**

> Snapshot isolation is safe for **recompute-from-scratch** and unsafe for **read-modify-write**.

A body that reads state, computes a value from it, and writes that value is safe — if the state
moved underneath, two concurrent runs each write a defensible answer and the last one wins. A body
that reads a value, adds a delta, and writes the sum is not: two runs read the same number and one
increment is lost, silently and permanently. There is no read-set validation and no retry. The
declaration is the contract.

Both shapes routinely live in the *same* reducer, which is why this is opt-in per reducer and never
inferred: the compiler cannot tell a recompute from an increment, and the module author can. What
the compiler *can* see is the common shape of getting it wrong — a row read with `Find` and written
back with `Update` inside a body declared `Snapshot` — and `MELANGE0023` warns on exactly that. A
warning, not an error, because a body that recomputes a row it also read is legitimate; its silence
is not proof of eligibility.

What the engine does do is reconcile the write set against committed state before the guards see it,
so a body that decided against a view that has since moved still applies cleanly — an update of a
row someone deleted becomes an insert, a delete of a row already gone drops. That fixes op *shape*,
never op *value*. It cannot rescue a lost increment, and it is not trying to.

Two smaller consequences of the body no longer being alone:

- **AutoInc ids are reserved as they are allocated**, not staged until commit, because two
  concurrent bodies staging against one sequence would hand out the same id. An aborted snapshot
  transaction therefore leaves a gap. Ids are unique, not dense — see §1.
- **`Telemetry:SlowReducerMs` thresholds on the locked portion under snapshot isolation**, because
  the body stalled nobody and a long body is what the level exists to allow. The serialized path is
  unchanged and still thresholds on the whole transaction — which is *not* the same number as its
  locked portion, since phase 17 moved the durability wait outside the lock. The `1003` line prints
  both and names which one fired; see [OBSERVABILITY.md](OBSERVABILITY.md).

The full design record, including what was deliberately left out (`Isolation.ReadOnly`, optimistic
concurrency with read-set validation, cross-tier isolation) and what remains open, is in
[design/snapshot-isolation.md](design/snapshot-isolation.md).

### Producers: the read a client asks for

A **producer** is the other half of the call surface: where a reducer writes and returns nothing, a
producer writes nothing and returns a typed value — and because nothing it does is replayed or holds the
write lock, it may be async and await I/O.

```csharp
public sealed class WalletProducers(IArchiveReader archive)
{
    [Producer(Policy = typeof(PlayersOnly))]
    public async Task<WalletHistory> History(ProducerContext ctx, string? after = null) { /* hot + archive */ }
}
```

`ctx.Db` is the hot store **pinned at one LSN for the whole call** (`ctx.Lsn`), not the live store a
policy used to read: an async body runs off the write lock, where a raw read could see a commit half
applied. Passing `ctx.Lsn` as an archive query's `AsOfLsn` makes the Postgres read answer for the same
commit, so a row the sweep moves between the two reads is counted once. The result is encoded while the
pin is held, and the answer waits for durability through that LSN, as a reducer's acknowledgement does.
Producers are how archive history reaches clients, which never read archive tables directly. The design
record, including the transaction scope, is [design/producers.md](design/producers.md).

## 5. The commit log is the database

This is the load-bearing decision.

```
   reducer call
        │
        ▼
  ┌───────────┐   build in-memory write set (no I/O)
  │ dispatcher│
  └─────┬─────┘
        │  one atomic append == the commit point
        ▼
  ┌──────────────────────────────────────────┐
  │  COMMIT LOG   (ordered, LSN-addressed)   │
  └──┬───────────────┬──────────────────┬────┘
     │               │                  │
     ▼               ▼                  ▼
 hot store      Postgres          subscription
 (world state)  (servicey)         fan-out
 @lsn 1042      @lsn 1039          @lsn 1042
```

Each log record holds one committed transaction: the LSN, a timestamp, the caller identity, the
reducer name and arguments **as metadata**, and the authoritative payload — the **write set**, as
row-level `Insert`/`Update`/`Delete` operations keyed by table and primary key.

Logging the *write set* rather than the *reducer invocation* is intentional. It means replicas and
projections can be rebuilt without re-executing user code, so recovery does not depend on reducer
determinism or on running the same version of your assembly. The reducer name and args ride along for
audit and debugging only.

Each applier checkpoints its own applied-LSN, which is why Postgres is allowed to lag the hot store
without breaking anything: on restart, each applier resumes from its own checkpoint.

**What this buys:**

- Atomicity across two unrelated storage engines with no 2PC and no XA — one append succeeds or it doesn't.
- The RAM ceiling goes away: the log is on disk, and each projection manages its own residency.
- Clustering is "one log per shard" — see [CLUSTERING.md](CLUSTERING.md). The log is the primitive
  that made it possible to settle the storage design before the clustering model.
- Reducers become replayable, which makes deterministic tests cheap.

**What it costs:**

- Read-your-writes within a reducer requires the write-set overlay described above.
- Postgres reads are eventually consistent with the log. A reducer that must read a relational table
  it just wrote needs the overlay, and external SQL readers may see a slightly stale tier.
- Commit latency is bounded by the log's fsync policy, which is therefore configurable.
- **Archive tables are the one exception to "the log is the database".** Their rows ride the log
  like any write, but once the log truncates past them Postgres holds the only copy, because they
  were never in the hot store. Postgres is therefore not disposable for those tables: it needs its
  own backups, point-in-time recovery included. See
  [plan-phase-25.md](road-to-0.3/plan-phase-25.md).

### Domain events: the bus falls out of the log

A reducer can emit domain events alongside its row writes:

```csharp
[Reducer]
public void Attack(ReducerContext ctx, Identity target, int weaponId)
{
    // ... row mutations ...
    if (health <= 0)
        ctx.Publish(new PlayerDied(target, ctx.Caller, ctx.Timestamp));
}
```

`Publish` performs **no I/O**. The event lands in the write set and is published only *after* the log
append commits — a transactional outbox, with the log as the outbox. Two properties follow, and both
matter:

- **An event is never observed for a transaction that rolled back.** The failure mode where a
  notification escapes but the state change didn't is structurally impossible here.
- **Delivery is at-least-once and replayable**, because a subscriber is just another log consumer with
  its own checkpoint — the same mechanism as the storage appliers. A subscriber that was down catches
  up rather than losing events.

Handlers are resolved from DI and run *outside* the emitting transaction:

```csharp
public sealed class DeathHandler(ILogger<DeathHandler> log) : IEventHandler<PlayerDied>
{
    public Task HandleAsync(PlayerDied e, CancellationToken ct) { /* ... */ }
}
```

The bus is deliberately **not** a second source of truth. It is a projection of the log, exactly like
the hot store and Postgres. `IEventTransport` is in-process by default; a distributed transport is what
carries cross-shard sagas and world events once clustering exists (see
[CLUSTERING.md](CLUSTERING.md)). Because the log already provides ordering and replay, the bus does not
need to.

### Shutdown: the announced LSN is the last one

Graceful shutdown is four steps, in this order: stop the scheduler, stop the event bus, drain the
engine, checkpoint. The host then logs `1102 MelangeStopped` naming the LSN it flushed at, and that
number is a promise — nothing appends after it, and the next boot recovers to exactly it.

Keeping that promise takes more than waiting. Waiting is a *barrier*: it establishes that nothing is
being written at that instant, and says nothing about a caller who is already past every check and
merely queued on the write lock. A scheduled fire, for instance, clears its own stopping check, then
creates a DI scope and resolves its reducer before it ever reaches the lock — a window wide enough to
lose, and one that widens with GC pauses on a large heap. So the drain is a **one-way close**: after
it, a write is refused with `TransientRejectionException`, reported to the caller as `transient`,
whose contract is to retry unchanged against the next process.

The two stops ahead of it are the graceful half. Each waits out its own in-flight work — the
scheduler for a fire already running on the timer's thread, the bus for its dispatch loops — so that
work *finishes and is counted* in the announced LSN rather than being refused by the gate. Each waits
ten seconds and then says so (`1313 SchedulerStopAbandonedFire`, `1405 EventDispatchLoopsStillRunning`)
rather than waiting forever: a shutdown that hangs is worse than one that abandons a reducer the gate
will refuse anyway. Neither is configurable, deliberately — the numbers only matter on a path that is
already going down, and a knob here would be one more thing to get wrong.

The engine is a DI singleton, so it is disposed *after* every hosted service has stopped — which is
why the gate matters beyond bookkeeping. Without it, a writer can still be inside the hot store when
the store's own teardown begins, and for a native store that is a crash rather than an exception.

Reads are unaffected: checkpointing runs after the drain and has to read, so the close gates writes
only.

## 6. Subscriptions

Clients send a query; the server returns an initial result set and then streams incremental deltas
derived from the log as transactions commit.

**v1 is single-table filtered subscriptions** with **column projection**. Five query shapes cover
the real workload (see [REFERENCE-WORKLOAD.md](REFERENCE-WORKLOAD.md)):

```sql
SELECT * FROM recipe                                        -- whole table
SELECT * FROM inventory_item WHERE owner_id = :id           -- equality on an index
SELECT * FROM terrain_chunk_data WHERE chunk_id BETWEEN :lo AND :hi   -- range; spatial streaming
SELECT * FROM terrain_chunk_data WHERE edit_count <> 0      -- not the default; the sparse subset
SELECT skill_id, total_xp, level FROM player_skill WHERE player_identity = :id  -- projection
```

The not-default shape arrived late (issue #122) and only because the range could not express it. A
counter has no bounded span, so `BETWEEN 1 AND :hi` needs a clamp the client invents to satisfy the
parser — and callers who hit this denormalised an indexed boolean beside the counter and filtered on
that instead. **That workaround is the counterexample to its own necessity:** equality on an indexed
boolean already has unbounded cardinality, so the two queries select the same rows at the same cost
under the same row ceiling, and the only difference was a column the schema did not need. `<>` is
restricted to the column's *own default* rather than generalised to arbitrary inequality, because
"skip the default's bucket" is an index walk while "everything except 7" is a table scan wearing a
predicate. It is not span-checked, deliberately: there is no span to check, which was the point.

Delta computation is then a cheap predicate test against each row op in the write set. Projection
means the wire format must carry **partial rows**, not just whole ones.

Incrementally maintaining **joins** is a genuinely hard problem (IVM / differential dataflow
territory) and is explicitly out of scope for v1. This is not a painful compromise: an audit of a
real 82-table SpacetimeDB game found **zero** subscriptions using a join.

Subscriptions can only name `Public = true` tables (§2).

**Ad-hoc SQL** is a separate, non-subscription facility: one-shot queries including aggregates
(`COUNT(*)`, time bucketing) that admin tooling needs and live subscriptions can't express.

## 7. Identity and auth

Because MelangeDB lives in your ASP.NET Core host, it uses that host's authentication. A JWT bearer
token on the websocket handshake resolves to a stable `Identity` — a hash of the token's issuer *and*
subject, so two token sources can never collide into one identity. Every connection presents a valid
token: **the IdP is the gate.** Guest play is a token the IdP issues with a guest role, not a parallel
identity system — MelangeDB mints nothing.

**Claims the application reads travel with the identity, by allow-list.** The IdP being the gate is
exactly why an external one is the thing most likely to carry application-specific claims —
`account_id` naming the account behind a character, a tenant, an entitlement — and validation used to
drop every one of them. `Auth:CaptureClaims` names the types to keep; they reach a reducer on
`ReducerContext.Claims`, from `ClientConnected` onward. An allow-list rather than the whole principal
because these are connection-scoped state: read once at authentication, held for the session, stored
against a connect ticket, and — clustered — carried inside every internal identity assertion the
gateway mints on the client's behalf, so a reducer on a shard node reads what the hub read off the real
token. An unbounded principal riding every gateway hop is a cost nobody declared. The claims are
validated, not client-supplied, which is the whole value: an application can record who a caller *is*
according to the IdP without trusting the client to say so.

Row-level access rules are **policy objects resolved from DI**, not a bespoke rules language. Two
properties are load-bearing:

- **Multiple policies on one table compose as a UNION, not an intersection.** A player must be able to
  see their own inventory *plus* the contents of any open chest or cart — that is three rules unioned,
  and intersection semantics would make it unexpressible.
- **A policy may freely read private tables — private is not the constraint; placement is.** This is a real
  advantage over SQL-string filters: in SpacetimeDB, an RLS rule that joins a private table fails to evaluate
  for ordinary clients and kills their *entire* subscription. An in-process policy object has no restricted
  namespace, so "admins bypass this filter" is a trivial lookup rather than an impossibility. The one
  qualifier, settled in phase 09: policies evaluate on the node that fans the subscription out, and may read
  only tables **present on that node** — for a `Partitioned` table's subscription that means `Replicated`,
  `Partitioned`, and `Local` tables, and a policy reading a hub-only `Global` table there fails loudly with
  the fix in the message (make the table `Replicated`, which is what `AdminIdentity`-shaped reference data
  wants anyway). See [CLUSTERING.md](CLUSTERING.md).

## 8. Storage engines

`IHotStore` is the seam. The engine behind it is swappable, which matters because of an external
constraint worth stating up front:

> **Tsavorite is not published as a NuGet package.** It lives inside the `microsoft/garnet` repo at
> `libs/storage/Tsavorite/cs` and is documented there as an internal, significantly-diverged fork of
> FASTER tuned for Garnet's needs. `Microsoft.Garnet` is the *Redis-protocol server* as a library —
> the wrong abstraction. Using Tsavorite means vendoring unversioned source.

So the hot tier is staged:

1. `InMemoryHotStore` — dictionary + log recovery. Trivially correct, fast to write, ideal for tests.
   Since the log is the source of truth, this is a *legitimate* projection, not a stub.
2. `FasterHotStore` — `Microsoft.FASTER.Core` 2.6.5, published and versioned. Brings the hybrid log
   and spill-to-disk, which is the property that actually answers the RAM complaint. **Outcome:**
   it shipped through 0.4 and stayed selectable in 0.5; 0.6 removed it, FASTER being unmaintained
   upstream since August 2026, and renamed the store `PagedHotStore` in `MelangeDB.Storage.Paged`.
3. Vendored Tsavorite, *if and only if* benchmarks justify the source dependency. **Outcome:** it was
   vendored and benchmarked ([design/hot-store-bakeoff.md](design/hot-store-bakeoff.md)), and lost to
   an engine of our own, `MelangeLog`, the paged store's default since 0.5.0; Tsavorite was removed
   before it shipped in a release.

Doing (1) first de-risks the whole project: the transaction, log, and subscription layers can be
built and tested end-to-end before any storage-engine work begins.

### Residency: the paging store vs. full table scans

Escaping RAM has a cost that has to be faced head-on. Code written against an all-in-RAM database
scans tables freely, because `foreach (var c in ctx.Db.Creature.Iter())` is nearly free when the table
is already resident. The audited game does this in **52 places**. Put a paging store underneath and
every one of those becomes potential I/O — and "just cache it" reintroduces the RAM ceiling by the
back door.

The answer is to make the memory budget **declarative instead of accidental**:

```csharp
[Table(Public = true, Residency = Residency.Resident)]   // small, hot, scan-heavy
public partial struct ItemDefinition { /* ... */ }
```

Small bounded reference tables (item definitions, species, recipes — config-shaped data) are pinned
resident, so scans over them stay fast and honest. Large tables (terrain blobs, inventories) page.
Memory is then bounded by the tables you *declared* resident rather than by the whole dataset, which is
the actual fix for the RAM complaint. Unindexed scans over a non-resident table are a smell the
analyzer should flag.

### Large values

Blob columns (`byte[]`) are the dominant memory consumer in a real workload — the audited game stores
one RLE-compressed terrain blob per chunk across ~24.6k chunks. Large values are stored **out of line**,
so scanning a table by key doesn't fault in every blob. A separate S3-style object API remains out of
scope; large in-row values do not.

### Bulk ingestion

World generation writes tens of thousands of rows in one pass. There must be a bulk path that appends
one large write set, rather than one transaction per row.

## 9. Project layout

```
src/MelangeDB.Abstractions      attributes, ReducerContext, Identity, core interfaces (no deps)
src/MelangeDB.Core              schema model, write set, transactions, commit log, dispatcher, appliers
src/MelangeDB.Protocol          wire format: frames, MessagePack codecs, reducer argument encoding
src/MelangeDB.Storage.Paged     the paged IHotStore: MelangeLog under a native key directory
src/MelangeDB.Storage.Postgres  relational applier + reader
src/MelangeDB.Server            websocket transport, subscription engine, auth
src/MelangeDB.Client            C# client
src/MelangeDB.Cluster           hub/shard node roles, placement routing, handoff
src/MelangeDB.CodeGen           Roslyn source generator: registrations, serializers, typed clients
src/MelangeDB.OpenTelemetry     optional: registers MelangeDB's ActivitySource/Meter names with OTel
src/MelangeDB.Cli               the `melange` dotnet tool: schema manifest export
src/MelangeDB.Mcp               optional: an MCP endpoint for agents over schema, SQL, health and signals
src/MelangeDB.Testing           the reducer test kit: a real engine on a hand-cranked clock
tests/                          unit + integration
tools/MelangeDB.LoadTest        the load rig behind the recorded performance numbers
tools/MelangeDB.Conformance     the client conformance tool; conformance/ holds the corpus it records
tools/MelangeDB.Conformance.Adapter.CSharp   the C# client under the conformance adapter protocol
samples/                        worker-service host + console client
```

## 10. Open questions

- ~~**Residency defaults**~~ — **Settled in phase 07: opt-in `Resident`, default `Paged`.** A size
  threshold makes memory a function of data size — the SpacetimeDB failure mode with a delay — while
  opt-in makes the resident footprint a declared, computable artifact. Ships with the compile-time scan
  analyzer (MELANGE0017), the startup residency report, `.Any()`/`.Count`/`.First()`, `Residency.Auto`
  for anyone explicitly wanting threshold behaviour, and the per-table configuration override. See
  [plan-phase-07.md](road-to-0.1/plan-phase-07.md).
- ~~**Wire serialization**~~ — **Half settled in protocol v2.** MessagePack still frames, because it
  has implementations in every client language and `IMelangeSerializer` keeps that replaceable. But
  *rows* no longer travel as MessagePack maps: they travel as the schema-ordered v1 bytes the store
  already holds, described once per subscription by a wire descriptor. That is the source-generated
  binary format, arrived at from the other direction — measured at 4.6–12.4× on encode and 2.4–2.9× on
  decode, with the bytes a comparatively minor 1.18–1.40×. See
  [design/performance-sweep.md](design/performance-sweep.md).
  **The remaining half is narrower than it first reads.** Reducer *arguments* already left
  MessagePack: `ReducerArgs` encodes a count plus self-describing tagged values, which is why an
  argument payload decodes with no schema at all. What still rides as MessagePack values is the
  **subscription and resume parameter map** (`SubscribeFrame.Parameters`, `ResumeSubscription`) —
  one map per subscribe, not per row, which is why it has never been worth a break on its own.
  Sequencing note: [road-to-0.3 phase 23](road-to-0.3/plan-phase-23.md) is when a second client
  runtime implements this encoding, and pinning a contract is cheaper before a second
  implementation exists than after.
- ~~**Schema migration**~~ — **Settled in phases 08 and 16; both tiers follow one rule: additive is
  automatic and loud, destructive is refused and manual.** The relational half (phase 08): additive
  DDL under `Postgres:AutoMigrate`, destructive refused with the pending DDL printed. The hot-tier
  half (road-to-0.2 phase 16): the `melange.shape` sidecar persists each table's shape as an
  LSN-fenced history; a boot with an additive difference rebuilds the world by re-encoding every
  old-shape row to the new shape *by column name* (position is irrelevant — declaration order is
  the byte order, so a mid-class add is byte-wise a reorder), marks the new reign with an empty
  log record, and seals with a snapshot; a destructive difference (removed table/column, changed
  kind, moved key, hence renames) refuses boot with every reason named. Every reader that decodes
  records below the current reign — recovery, lagging appliers, resume replay, replica and border
  streams — routes through the same transform. See [MIGRATION.md](MIGRATION.md) and
  [plan-phase-16.md](road-to-0.2/plan-phase-16.md).
- ~~**Log compaction / snapshots**~~ — **Settled in phase 07: full snapshot + truncate.** Snapshot at an
  LSN beside the log, truncate behind it, never past the slowest applier, the slowest live event
  subscriber, or the Resume retention window; restart is snapshot plus tail replay. Each of those
  holders is a **named truncation floor** since road-to-0.2 phase 18, and every truncation decision
  logs which one governed — including the decision that removes nothing. The decision runs under
  the write lock; the compaction itself — a byte copy of the survivors — runs off it, and the log
  keeps a sparse LSN→offset index so every reader that resumes from a cursor seeks to it rather than
  scanning the file to reach it. See [plan-phase-07.md](road-to-0.1/plan-phase-07.md),
  [plan-phase-18.md](road-to-0.2/plan-phase-18.md), and the third round in
  [performance-sweep.md](design/performance-sweep.md).
- ~~**Codegen targets**~~ — **Settled in phase 12.** A real project has several client trees (game
  client, admin web, CLI tools) generating from one schema, and the answer was to invert the
  question: generation is **per consuming project**, driven by the `melange-schema.json` manifest as
  an AdditionalFile, never by one emitter fanning out to several output trees and never by
  referencing server code. Each tree generates its own bindings from the same manifest, so "multiple
  targets" is the default rather than a feature. The reference workload's three trees are the
  worked example. See [CLIENT-BINDINGS.md](CLIENT-BINDINGS.md) and
  [plan-phase-12.md](road-to-0.1/plan-phase-12.md); the *language* half of this question is
  [road-to-0.3 phase 23](road-to-0.3/plan-phase-23.md).
