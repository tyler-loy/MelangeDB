# Coverage check: the reference workload against the MelangeDB design

The reference workload is a live game — 82 tables, three client trees — and the only real workload
MelangeDB has to satisfy. This audits [DESIGN.md](DESIGN.md) against what that module actually uses.
It was written against the game on SpacetimeDB, before the port; the game now runs on MelangeDB and
is developed on it ([phase 11](road-to-0.1/plan-phase-11.md)), so read the numbers below as the
shape the design had to satisfy rather than as a description of a system it still runs on.

**The game has kept growing since the port, and the gap matters for one thing.** The audited
SpacetimeDB module sits at 82 table files and 39 reducer files; the live MelangeDB module is past 97
and 48, and moves most weeks. Nothing in this audit's *conclusions* is affected — it records which
design features a real workload needed, and growth does not un-need them. What it does affect is any
head-to-head measurement against the frozen baseline, which now compares two different games; see
[road-to-0.3 phase 20](road-to-0.3/plan-phase-20.md).

Every number below was measured against its source rather than estimated. The game itself is a
private codebase, so it is referred to throughout the docs as "the reference workload"; what matters
here is the shape of what it does, all of which is reproduced in the tables that follow.

## The workload, measured

| | |
| --- | --- |
| Tables | **82** (71 `Public = true`, 11 private) |
| Reducers | **119** across 38 files, ~13.5k LOC |
| Scheduled reducers | **14** |
| Lifecycle reducers | 2 (`ClientConnected`, `ClientDisconnected`) |
| BTree indexes | 34 |
| `[AutoInc]` columns | 44 |
| `[Unique]` columns | 2 |
| RLS filters (`ClientVisibilityFilter`) | 9 |
| Point lookups (`.Find`) | 302 |
| Index scans (`.Filter`) | 89 |
| **Full table scans (`.Iter`)** | **52** |
| Tables with `byte[]` blob columns | 7 |
| Distinct client binding trees | 3 (Godot game, admin web, terrain-gen CLI) |

## What the design already covers

**Single-table subscriptions — fully validated.** Every one of the ~30 subscription queries in the
client is single-table. The shapes in use are exactly three: whole-table (`SELECT * FROM recipe`),
equality (`WHERE owner_id = {id}`), and **range** (`WHERE chunk_id >= {lo} AND chunk_id <= {hi}`,
which is how terrain streams as the player moves). **No subscription anywhere uses a join.** §5's
decision to ship single-table filters and defer incremental join maintenance is not a compromise
here — it covers the real workload as-is. This was the design's riskiest bet and it paid off.

**The range shape's real dimensions, which are larger than they look.** Phase 33 gave the workload
one chunk row per chunk of coordinate space, land or not, so the terrain table is **1.44M rows**
under the paged store (`FasterHotStore` before 0.6) with a packed `uint` primary key (`cx<<16 | cz`). Every client subscribes a
**ring of nineteen windows** over it — a radius-9 column ring — and **re-scopes all nineteen on
every chunk crossing**, at roughly two crossings per second across a fleet. That is the shape any
work on primary-key ranges has to be measured against: not one window on a small table, but a
moving band of them, far from key zero, on a table where most rows are never read. It is also what
found the directory walk that made a range's cost O(keys before the window), and then confirmed the
fix: 12 clients went from 7 position-reducer calls/s back to 120, and from 14,044 shed sends to
none. See the CHANGELOG's entry on `ScanKeyRange`.

This is the sixth defect the port has found that the suite did not (see [ROADMAP.md](ROADMAP.md)'s
phase 11 row for the other five), and the first of them that is a *performance* defect rather than a
correctness one. Worth noting why the suite could not have: every
range test in the repo runs over a table small enough that the distance to the window is not
distinguishable from the window itself, so the walk returned the right rows quickly and looked
correct. What exposed it was a table three orders of magnitude larger with clients reading the far
end of it — a property of the deployment, not of the query.

**The hybrid Tsavorite+Postgres split — already built by hand.** `tools/admin-web/Services/PostgresStore.cs`
plus a `ScrapeWorker` samples `WorldStat`/`CreatureCensus` rows out of SpacetimeDB and into Postgres
so the admin console can run time-series aggregates (`date_trunc('hour', at)`, `COUNT(*)`) that
SpacetimeDB can't. You independently arrived at "hot world state + relational servicey tier" and
paid for it with a bespoke scrape worker. In MelangeDB that worker is deleted and `WorldStat` becomes
`[Table(Tier = StorageTier.HotWithRelationalBackplane)]`.

**The library model retires an entire toolchain.** The module currently compiles to WASM via
NativeAOT-LLVM (latest commit: "Move server module to net10.0 via NativeAOT-LLVM"), and every schema
change requires `spacetime publish` then `spacetime generate` across *three* binding trees, then a
restart of the admin console because it binds to the old schema. The in-process library model deletes
the WASM toolchain and the publish step outright.

**Determinism is a non-issue.** Zero uses of `new Random()` or `Random.Shared` in the module;
`ctx.Timestamp` is used 78 times and is already an injected value. Reducers here are *already*
written in the deterministic style §3 asks for.

## Gaps the design must close

### 1. Scheduled reducers — the largest gap

DESIGN.md does not mention scheduling at all. The reference workload has **14** scheduled reducers, and they are
not peripheral — they *are* the simulation: `TickCreatures`, `SimulateCreaturePopulation`, `GrowFlora`,
`RespawnResource`, `TickBreath`, `TickStationHeat`, `WorkTick`, `ExpireTrade`, `ExpireProjects`,
`DecayBuildings`, `DecayCorpse`, `DecayFelledTree`, `CompactChunk`, `CompactFlora`.

The SpacetimeDB pattern is a private table whose rows are timer entries:

```csharp
[SpacetimeDB.Table(Accessor = "CreatureAiTick", Scheduled = "TickCreatures", ScheduledAt = nameof(ScheduledAt))]
public partial struct CreatureAiTick { [PrimaryKey, AutoInc] public ulong Id; public ScheduleAt ScheduledAt; }
```

Storing timers *as rows* is the right idea and MelangeDB should keep it — it makes schedules
transactional and recoverable, since they survive in the log like any other data.

**This has a direct clustering consequence.** A scheduled reducer must fire on exactly one node. That
makes timers the first thing that genuinely forces the deferred clustering question, and it argues
for single-writer designs (Raft leader owns the timer wheel) over sharded multi-writer. Worth noting
in §9 as evidence, not just as an open question.

Also note `CompactChunk` / `CompactFlora`: the game already uses scheduled compaction to fold player
edits back into terrain blobs. That is log compaction by hand, at the application layer.

### 2. Lifecycle reducers

`ClientConnected` sets `IsOnline`, spawns first-time players at the world spawn, and creates combat
state; `ClientDisconnected` is the counterpart. MelangeDB needs these as first-class hooks.

Worth avoiding a wart documented in `Lib.cs`: in SpacetimeDB, **owner SQL queries over HTTP also fire
`ClientConnected` with a fresh ConnectionId**, so the module has to detect tooling identities to avoid
creating ghost player rows and inflating login counts. MelangeDB should separate "a client session
began" from "someone ran a query."

### 3. Table visibility is missing from the design

71 of 82 tables are explicitly `Public = true`; the default is private. DESIGN.md's `[Table]` has a
`Tier` but **no visibility** — and RLS is meaningless without it. Visibility (is this table syncable
to clients at all?) is orthogonal to tier (where is it stored?) and both are needed.

### 4. RLS: union composition — and an opportunity

Nine filters, and the composition semantics are load-bearing: `inventory_item` has *three* filters
(owner, world containers, vehicles) that **union**, so a player sees their own items plus the contents
of any open chest or cart. Any MelangeDB policy model must union rather than intersect.

There's a real win available here. `Rls.cs` documents this footgun:

> an earlier revision added admin-bypass rules joining the private `admin_identity` table; evaluating
> them for a normal client failed with "no such table: admin_identity" and killed the client's
> **entire** subscription (gray screen, no spawn).

That failure exists because RLS rules are SQL strings evaluated in the client's restricted namespace.
DI-resolved policy objects running in-process have no such restriction — they can freely read private
tables like `AdminIdentity`, which makes admin-bypass trivial instead of impossible. This is a
concrete, demonstrable advantage to lead with.

### 5. Column projection in subscriptions

Not every subscription is `SELECT *`:
`SELECT skill_id, total_xp, level FROM player_skill WHERE player_identity = {id}`. The subscription
engine needs column projection, which also means partial row deltas on the wire.

### 6. Large blob columns — revisit the "no blobs" scope call

Seven tables carry `byte[]` payloads: `TerrainChunkData`, `TerrainColumn`, `TerrainLOD3`,
`TerrainLOD4`, `TerrainLODWater`, `WaterChunk`, `FloraBlob`. `TerrainChunkData` is one RLE-compressed
blob per chunk over a 157×157 chunk grid (~24.6k rows, per the `cx * 157 + cy` key convention).

We scoped blob storage *out*, but these aren't a side feature — they're the materialized world and
almost certainly the dominant memory consumer, i.e. the direct cause of the RAM complaint that
motivated the project. The design needs large-value handling (out-of-line storage, so a row's blob
isn't faulted in for a scan that only reads its key) even though a separate S3-style blob API stays
out of scope.

### 7. The sharp tension: 52 full table scans vs. a paging store

This is the finding most likely to bite.

`.Iter()` appears **52 times** — `foreach (var c in ctx.Db.Creature.Iter())`, over `PlacedBuilding`,
`InventoryItem`, `ItemDefinition`, `HomesteadClaim`, and more. In SpacetimeDB these are nearly free
*because* the table is already in RAM. That's the property we set out to remove.

Swap in a store that pages to disk and every one of those 52 sites becomes potential I/O. **The design
goal and the existing code are in direct conflict**, and "just add a cache" isn't an answer — it
reintroduces the RAM ceiling by the back door.

Two honest options, and this is a decision for you:

- **Per-table residency.** `[Table(Residency = Residency.Resident)]` pins small, hot, scan-heavy
  tables (`ItemDefinition`, `CreatureSpecies`, `Recipe` — config-ish and bounded) fully in memory,
  while large tables (`TerrainChunkData`, `InventoryItem`) page. Memory is then bounded by *declared*
  resident tables rather than by everything. Keeps `.Iter()` fast where it's used and honest where it
  isn't.
- **Make scans explicit and index the rest.** Treat unindexed full scans as a smell, add covering
  indexes, and force scan sites to opt in via a distinct API. More correct long-term, but it means
  rewriting a good number of those 52 sites when porting.

Per-table residency is the pragmatic call: many of the scanned tables are genuinely small reference
data, and it makes the memory budget declarative instead of accidental. Several of the 52 are also
just `foreach (...) { exists = true; break; }` existence checks that want a `.Any()` and no scan at all.

### 8. Smaller gaps

- **AutoInc (44 columns).** With the log as the commit point, sequence values must be assigned into
  the write set *before* the append, from a durable, recoverable per-table sequence. Straightforward,
  but it needs specifying — this is exactly the kind of thing that breaks on replay.
- **Ad-hoc SQL endpoint.** Admin tooling runs one-shot queries with aggregates (`COUNT(*)`) that
  subscriptions can't express. Needed for parity with the existing admin console.
- **Struct tables.** The reference workload's tables are `public partial struct` mutated with `with` expressions;
  DESIGN.md §2 shows classes. Value types matter for allocation on the reducer hot path — match it.
- **Bulk ingestion.** terrain-gen writes ~24.6k chunk blobs through reducers. That needs a bulk path,
  not 24.6k transactions.
- **Multi-target codegen.** Three consumers (Godot C#, admin web, CLI) generate from one schema.
  `MelangeDB.CodeGen` should target multiple output trees from the start.

## Measured in production (road-to-0.3 phase 20)

Everything above is an audit of what the workload *uses*. This section is what it *costs*, read from
the production deployment's own traces rather than from a bench. The read was queries only, over
the deployment's existing OpenTelemetry data, with no load added and nothing changed.

### Scheduled reducers hold the write lock 0.18% of the time

The question [phase 24](design/scheduler-lanes.md) waits on is whether the fourteen scheduled
reducers contend with players for the one write lock. Two six-hour windows a week apart
(2026-11-13 12:00–18:00 and 2026-11-20 00:00–06:00 UTC), on the production world with its
scheduled simulation running:

| Reducer | Runs / 6 h | Lock hold p50 | p99 | max | Share of wall time |
| --- | --- | --- | --- | --- | --- |
| `SimulateCreaturePopulation` | 10,718 | 3.2 ms | 5.3 ms | 8.9 ms | 0.163% |
| `TickCreatures` | 43,200 | 33 µs | 50 µs | 1.1 ms | 0.007% |
| `GrowFlora` | 4,310 | 228 µs | 2.4 ms | 3.7 ms | 0.006% |
| `SampleWorldStats` | 720 | 418 µs | 614 µs | 1.9 ms | 0.001% |
| `TickBreath` | 21,600 | 8 µs | 19 µs | 1.5 ms | 0.001% |
| everything else | < 11,000 each | ≤ 309 µs | | | < 0.001% |
| **All scheduled work** | | | | | **0.180%** (0.178% in the earlier window) |

How the hold was computed: a transaction's `melange.reducer` span start to its `melange.commit`
span's start, plus the commit span. That is the body and the locked append, and it excludes the
durability wait, which since phase 17 runs after the lock is released. A read-only tick has no commit,
so its whole span is the hold. The span starts before the lock is taken, so any wait for the lock is
counted too. That makes these upper bounds, and with no other writers in the windows the wait is
close to nothing.

**What a player would feel.** A player's call that arrives at a random instant finds the lock held
by scheduled work 0.18% of the time, and the longest hold in twelve hours was 8.9 ms, under one
60 Hz frame. On this world, scheduled work is not a source of player latency, and phase 24's
question is answered for it.

**What this does not measure, said plainly.** The production deployment had **no player traffic in
the 30-day retention window**: the only client-initiated reducers in it are boot seeding and tool
connections. So this is the cost side alone. The p99 of a player's `Move` on a busy shard, which is
what the phase plan named, is a bound derived from the hold distribution, not an observed latency.
Two things would change the conclusion. One is a world whose simulation grows with population:
`SimulateCreaturePopulation` scans 64 chunks per tick and its cost follows creature count, not player
count, so a re-read after a populated period is the check. The other is a scheduled reducer added
later with a wide body. The query that produced the table is in the phase 20 plan's As built
section, so the re-read costs a few seconds.

### The long tail is the disk, after the lock

The same windows' `melange.reducer` spans for `SimulateCreaturePopulation` reach 194 ms, which reads
like a lock problem and is not one. The longest trace in the week breaks down as 2.6 ms of body,
0.05 ms of commit, and **191 ms of fsync**, all of the fsync after the lock was released. Across the
windows, fsync is p50 7.4 ms, p99 13.3 ms, max 125 ms on the production disk. Under group commit a
player's call waits on that flush only for its own durability. It does not wait for another
transaction's flush to finish before its body runs. A player's write in the same batch as a slow flush
waits for that flush, which is disk latency and is the fsync policy's choice, not contention.

**Open discrepancy, recorded and not explained here.** Spans like that one exceed
`Telemetry:SlowReducerMs` (50 ms) on total time and should each have logged a `1003` warning. The
week holds 124 scheduled-reducer spans over 50 ms, but the 30 days hold only five `1003` entries.
The threshold code fires on total for a serialized transaction, and the deployment's logging
configuration filters nothing. The cause is not established. It is filed as an issue rather than
guessed at here, because the slow-reducer stream is the signal an operator would watch for exactly
this.

### The 20 km world on one node: 294 MiB working set

Phase 11's capability claim was the 20 km world (314 × 314 = 98,596 chunks) on one node within a
fixed budget. Measured 2026-11-20 on the same Windows machine as [LOAD-TESTING.md](LOAD-TESTING.md):

- **Setup:** the reference workload at its current mainline, a Release build of its host, MelangeDB
  `0.2.3-ci.231` (the version that mainline pins), the FASTER hot store at the default 128 MiB
  buffer-pool budget, and no configuration changes.
- **World:** baked with the workload's own generator, `--seed 42 --size 20096`, the same seed its
  docs use, then published into an empty store.

| | |
| --- | --- |
| Chunks | 98,596 marker rows, of which **23,020 carry terrain**; 75,576 are open ocean and store no blob |
| Bake and publish | 18 s; commit log 119 MB on disk |
| Restart to healthy | about 2 s, recovering that log |
| Residency report at boot | 86 resident tables holding **97.6 KB**, plus 9.8 MB of paged-table bookkeeping, under the 128 MiB buffer-pool cap: **137.5 MiB declared footprint** |
| Process after 90 s idle, scheduled simulation running | **working set 293.5 MiB**, private bytes 264.6 MiB, peak working set 302.1 MiB |
| Settled managed heap | **not taken.** Attaching `dotnet-gcdump` to the host was not permitted in this session; the methodology's preferred number is still owed |

**The claim holds, in a weaker form than it was made in.** The full 20 km world runs on one node in
under 300 MiB. That memory is bounded by the configured buffer pool and doesn't track world size,
which is the property complaint 2 asked for. But since the workload's archipelago work (its phase
33), a 20 km bake from the CLI is **sparse**: one island, three-quarters open ocean storing
nothing. So this demonstrates the row count and the chunk index, and not 4× the 10 km world's
terrain bytes. A land-dense 20 km world needs a generator preset the workload doesn't have. Measuring
that is a change to the workload, not to MelangeDB, and was deliberately not made here.

The figure is MelangeDB's capability, not a statement about SpacetimeDB. Since 2.16.1 SpacetimeDB
tables can opt into tiered storage, so whether it hosts this world is an open question this
measurement doesn't answer.

## Verdict

The core bets hold. Single-table subscriptions cover the real workload with no joins needed; the
hybrid storage split is something you'd already built by hand; the library model deletes a WASM
toolchain and a three-way codegen dance.

The design's real omission is **scheduled reducers** — 14 of them run the entire simulation, and they
also force the clustering question sooner than §9 assumes. The real *risk* is **item 7**: 52 full
table scans are load-bearing in a codebase written against an all-in-RAM database, and escaping RAM
is the whole point of MelangeDB. That needs a decision before the storage layer gets built, not after.
