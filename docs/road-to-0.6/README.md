# The road to 0.6

Post-0.5 phase plans, in the same form as [road-to-0.1/](../road-to-0.1/) through
[road-to-0.4/](../road-to-0.4/), and numbered continuously with them. They are written before the
work. Each decision is recorded in place as it resolves, and the plans are kept afterwards as the
decision record. Every decision below was settled on 2026-11-28, when the owner took each leaning
as written. 0.5 had no plan directory: it was the hot-store engine release
([design/hot-store-bakeoff.md](../design/hot-store-bakeoff.md)), and it shipped from that design
record and its PRs.

These are **not** user documentation. [ROADMAP.md](../ROADMAP.md) is the summary, and the reference
docs one level up describe the current system. Where a plan and the code disagree, the code is right.

## The theme

**0.6 pays down what 0.x left behind, then makes motion feel right.** Four releases in, the project
carries a second paged-store engine that is unmaintained upstream, a deprecation it promised to finish
and didn't, names that describe a dependency rather than the thing, and a mixed-version guarantee
that the 0.5.0 notes made but no test checks. 0.6 settles each of those, and then
takes the two throughput leads that phase 31 recorded and the game's shape actually hits.

The planning input was the owner's call to remove FASTER in 0.6, plus a review of the idea bin and
phase 31's leads on 2026-11-28. The owner took every item below, and every leaning in the
phases' decisions.

| What 0.6 settles | Today | Phase |
| --- | --- | --- |
| MelangeLog refuses primary keys over about 1 KiB, and FASTER is the documented way around it | A guard refuses long keys before the log ([#307](https://github.com/tyler-loy/MelangeDB/issues/307)); the 0.5.0 upgrade notes send long-key deployments to `PagedEngine = Faster` | 32 |
| Two paged-store engines, one unmaintained upstream since August 2026 | `HotStore:PagedEngine` selects `MelangeLog` (default) or `Faster` | 33 |
| The paged store is named after FASTER | `MelangeDB.Storage.Faster`, `UseFasterHotStore()`, `HotStore:Engine = Faster`, `FasterHotStore`, all naming the paged store whatever engine is under it | 33 |
| Out-of-contract subscription parameters | The 0.4 changelog said "0.5 refuses them". 0.5 still coerces them and logs EventId 1207 | 34 |
| `StorageTier.Relational` | An `[Obsolete(error: true)]` alias since 0.3 | 34 |
| Client protocol version 2 | Still accepted; both shipped clients have spoken version 3 since 0.3.0 | 34 |
| JSON-only node links | Still spoken to nodes from before binary frames (0.5.0) | 34 |
| "Mixed-version clusters keep working" | Stated in the 0.5.0 upgrade notes; no test runs two versions together | 35 |
| Handoff round trips wait in the shared thread pool | Phase 31's first lead: saga time follows the pool's queue at 1,200 players | 36 |
| Position-like tables deliver every intermediate update; smoothing is every client's own job | Phase 31 step 3 (conflation) planned, not built; the interpolation answer to "no UDP" is a paragraph ([idea-bin](../idea-bin/client-interpolation-helpers.md)) | 37 |

## The phases

Each phase gets its own `plan-phase-NN.md` when it starts; until then this section is its plan.

**0.6.0 shipped on 2026-11-30** with phases 32 to 38 as their status reads. Phase 39 was held back
and stays on `main`, unpublished.

| | Phase | Status |
| --- | --- | --- |
| [32](plan-phase-32.md) | MelangeLog holds any key the codec can encode | **Built** 2026-11-28: any key up to the commit log's 65,535 bytes, on every engine; no short-key regression |
| [33](plan-phase-33.md) | One paged engine: remove FASTER, and name the paged store for what it is | **Built** 2026-11-28: FASTER removed; `MelangeDB.Storage.Paged`, `UsePagedHotStore()`, `HotStore:Engine = Paged` |
| [34](plan-phase-34.md) | Keep the promises: finish the 0.4 deprecation, and retire the compatibility paths 0.6 no longer needs | **Built** 2026-11-28: out-of-contract subscription parameters refused, `StorageTier.Relational` deleted, protocol 2 and JSON-only node links refused with messages naming releases |
| [35](plan-phase-35.md) | Rolling upgrades, tested | **Built** 2026-11-28: the suite runs 0.5.3 and the current build in one cluster, both orders; found one bug, fixed, with a 0.5.x Upgrading note |
| [36](plan-phase-36.md) | Handoffs off the shared thread pool | **Built** 2026-11-28: saga mean 60–96 ms against 0.5.3's 197–282 ms in the game's shape at 1,200–1,600 players |
| [37](plan-phase-37.md) | Smooth motion: conflation for position-like tables, and a client interpolation buffer | **Built** 2026-11-28: a quarter fewer rows per viewer for a conflated position table; at 1,600 players p50 1.1–1.7 s to 0.37–0.44 s |
| [38](plan-phase-38.md) | An Aspire integration: a hub, shard nodes and Postgres from one AppHost, MelangeDB's telemetry in the dashboard | **Built** 2026-11-28: `MelangeDB.Aspire.Hosting` on Aspire 13.6.5, run mode only; a sample AppHost whose end-to-end test runs nightly and before publish |
| [39](plan-phase-39.md) | Shard storage on Azure Blob: a cluster with no shared filesystem | **Built, not shipped in 0.6.0** (owner, 2026-11-30): steps 1 to 4 built; under the game load the commit wait starves the thread pool ([measured](plan-phase-39.md#measured-2026-11-30-thread-pool-starvation-and-not-shipped-in-060)), so the driver (and step 5, Aspire, built 2026-11-29) stays unpublished until the commit path is asynchronous (road-to-0.7 phase 41) |
| [40](plan-phase-40.md) | Shard storage on Azure Files, through the REST API, fenced by file leases | **Built, not shipped in 0.6.0** 2026-11-29, against an in-memory share that does what a real one was measured to; its suites passed once against a real share. Frozen with phase 39 until phase 41 |

### 32. MelangeLog holds any key the codec can encode

**Why first.** Removing FASTER (phase 33) removes the only way to run a paged table whose encoded
primary key is over about 1 KiB. Today MelangeLog's record format caps a key at `MaxKeyLength`
(1,024 bytes including the table id), and the engine refuses a longer key before it reaches the log.
That refusal is safe, but it means a schema with long string keys cannot use the paged store at all
once FASTER is gone.

**Shape.** Issue #307's option 1: store a long key out of line. The record carries a reference and
the index keeps the key's hash, as the native key directory already does for long keys. Short keys keep
today's inline layout, so nothing on disk changes for existing data.

**Done when.**
- A paged table on MelangeLog accepts a key at the codec's own limit.
- A log holding such keys rebuilds into MelangeLog after a restart and after a restore.
- The capped bake-off shows no regression for short keys, measured as interleaved A/B pairs.
- The pre-commit guard either goes away or moves to the codec's real limit.

**Decisions (settled 2026-11-28; the owner took every leaning).**
1. *The new limit.* Settled: whatever the row codec can encode, with no MelangeLog-specific number
   left anywhere in the docs.
2. *Where the threshold between inline and out-of-line sits.* Settled: the existing 1 KiB, so every
   key that works today keeps its exact layout.

### 33. One paged engine: remove FASTER, and name the paged store for what it is

**Shape.**
- Delete `FasterPagedKv` and the `Microsoft.FASTER.Core` dependency.
- `HotStore:PagedEngine` goes away. It has one possible value.
- A configuration that still says `PagedEngine = Faster` refuses to start, naming the fix. It does
  not quietly run MelangeLog.
- **No data migration.** The hot store is a projection rebuilt from the commit log on every start
  ([PERFORMANCE.md](../PERFORMANCE.md)), so switching engines touches no stored truth.
- CI's per-engine store runs (`MELANGE_TEST_PAGED_ENGINE`) collapse to one.
- PERFORMANCE.md's switch-back section, the CONFIGURATION.md rows, and the bake-off record's status
  are updated.

**The rename.** With FASTER gone, these names describe something the package no longer contains:

- the package `MelangeDB.Storage.Faster`
- `UseFasterHotStore()`
- `HotStoreEngine.Faster` (the value `HotStore:Engine = Faster`, which today means "the paged store")
- `FasterHotStore` and `FasterHotStoreProvider`

**Decisions (settled 2026-11-28; the owner took every leaning).**
1. *Rename or keep.* Settled: rename, to `MelangeDB.Storage.Paged`, `UsePagedHotStore()` and
   `HotStore:Engine = Paged`. 0.6 is already breaking every FASTER user's configuration, so it is the
   cheapest release in which to fix names that will otherwise outlive the dependency they name.
2. *The old package id.* Settled: publish `MelangeDB.Storage.Faster` once more at 0.6.0 as an empty
   package that depends on `MelangeDB.Storage.Paged`, then deprecate it on nuget.org. A consumer's
   restore keeps working for one release and the deprecation notice names the new id.
3. *The old configuration value.* Settled: `HotStore:Engine = Faster` keeps working as an alias for
   `Paged` through 0.6, with a startup warning that has an EventId. `PagedEngine = Faster` refuses,
   because it asks for an engine that no longer exists.
4. *Source compatibility.* Settled: `UseFasterHotStore()` stays as an `[Obsolete]` forwarder for one
   release, and goes in 0.7. A compile warning costs a consumer nothing.

### 34. Keep the promises

**Unconditional.**
- **Refuse out-of-contract subscription parameters** (C15.2 in
  [CLIENT-CONFORMANCE.md](../CLIENT-CONFORMANCE.md)). The 0.4 changelog deprecated them and said 0.5
  would refuse them. 0.5 did not: `MelangeSocketConnection` still coerces a float into an integer
  column, a decimal string into an integer or timestamp, a base64 string into bytes and a hex string
  into an identity, and logs EventId 1207. 0.6 refuses them with an error that names the table,
  column and expected shape. The C# and TypeScript clients already send the contract's shapes.
- **Delete `StorageTier.Relational`.** It has been an error-level obsolete alias since 0.3.
  [MIGRATION.md](../MIGRATION.md)'s note about it becomes history.

**Conditional on phase 35's window.**
- **Client protocol version 2.** The server accepts versions 2 to 3; version 3 (producers) shipped in
  0.3.0, and every shipped client since speaks it. Dropping 2 refuses clients from 0.2.x.
- **JSON-only node links.** Binary frames shipped in 0.5.0 and are negotiated at authentication, so
  the hub and nodes still keep a JSON-only path for older peers. Dropping it means a 0.6 hub refuses
  a 0.4 node.

**Decisions (settled 2026-11-28; the owner took every leaning).**
1. *Protocol 2.* Settled: drop it. A 0.2-era client is three minors old, and phase 35's client window
   (below) would not cover it anyway.
2. *The JSON node link.* Settled: drop it if phase 35 settles on adjacent-minor upgrades for
   clusters. Every 0.5 node speaks binary frames, so 0.5 to 0.6 is unaffected.
3. *Anything else found while sweeping.* Settled: removed here only if it is already documented as
   deprecated or obsolete. Anything else gets a deprecation in 0.6 and a removal in 0.7.

### 35. Rolling upgrades, tested

The 0.5.0 notes told operators that mixed-version clusters keep working and that "a rolling
upgrade needs no ordering". For 0.5.3, the same claim could not be repeated, because nothing
runs two versions together. This phase makes the claim a tested contract, or narrows it to what
can be tested.

**Shape.**
- A compatibility suite that starts a cluster from the previous release's published packages,
  restored from nuget.org into a separate host process, alongside the current build.
- It upgrades the cluster one node at a time, hub first and hub last, and checks the things a
  rolling upgrade can break: assignments and fencing, handoffs, replication, border batches, backups
  taken mid-upgrade, and clients connected throughout.
- The window it proves goes into [RELEASING.md](../RELEASING.md) and the release checklist.

**Decisions (settled 2026-11-28; the owner took every leaning).**
1. *The window.* Settled: a cluster may run two adjacent minor versions at once (0.5.x with 0.6.x),
   in either order. A client may be up to two minors behind the server. Anything older is refused
   with a message naming the versions.
2. *Where it runs.* Settled: on the release workflow and nightly, not on every PR, because it
   restores published packages and starts several processes.
3. *What a failure blocks.* Settled: a release. A change that cannot keep the window gets a changelog
   entry under Upgrading that says so, and the window shrinks for that release only.

### 36. Handoffs off the shared thread pool

Phase 31's first recorded lead, and the measured limit of the game's shape (16 shards, 5x5 views)
past 1,200 players. A handoff saga's freeze, import and release round trips are node-link requests
dispatched on the shared thread pool, so their time follows its queue.
[LOAD-TESTING.md](../LOAD-TESTING.md#where-the-games-shape-breaks-phase-31-2026-11-22) has the runs:
- the mean saga was 95 ms in one 1,200-player run and 476 ms in another;
- thousands of work items were queued;
- the process used a third of its cores.

Phase 30 moved the liveness ping onto a dedicated thread for the same reason.

**Shape.** The node answers `handoff-freeze`, `handoff-import` and `handoff-release` on a small
dedicated scheduler, and the hub runs the saga's continuations there too. The cost is contained to
`NodeLink` dispatch and `HubRuntime`.

**Done when.**
- Interleaved runs of the game's shape at 1,200 and 1,600 players show saga time (`melange.handoff.duration`) no longer growing with
  thread-pool depth.
- Gateway holds and rate-limit rejections fall, with the numbers recorded beside phase 31's.

**Decisions (settled 2026-11-28; the owner took every leaning).**
1. *Scheduler size.* Settled: a small fixed pool sized from the core count, not a setting, until a
   measurement asks for one.

### 37. Smooth motion

The project permanently refuses unreliable/UDP transport. A reducer is a transaction, and a client
must know whether it committed. The supported answer to the smoothness problem UDP is usually
reached for is rate limiting plus client-side interpolation. Today that answer is a paragraph. This
phase ships both halves of it, the server's and the client's.

**Conflation (server).** Phase 31's step 3. Players move about 15 times a second, and a viewer needs
only the latest position per frame. For a table that opts in, a subscriber's pending updates to the
same row merge into one before they are sent, so a slow or distant client receives the newest state
rather than every intermediate one.

**The interpolation buffer (clients).** The narrower version the
[idea-bin entry](../idea-bin/client-interpolation-helpers.md) recommends: a delay line over row
deltas with a known depth, in the C# and TypeScript clients. It gives the game the two most recent
states of a row and their times, and leaves the interpolation curve, the gap policy and the snap
threshold to the caller. That keeps the helper genre-neutral and on the database side of the line.
Conflation is why the buffer becomes necessary rather than nice: fewer, coalesced updates are
exactly what a client must smooth over.

**Done when.**
- The load tool's game shape delivers measurably fewer rows per viewer for a conflated table at the
  same visual result.
- The conformance contract states what a conflated subscription guarantees.
- Both clients pass the suite with the buffer.

**Decisions (settled 2026-11-28; the owner took every leaning).** Conflation changes what a client
sees, so these were the owner's to make, not tuning choices.
1. *Opt-in unit.* Settled: per table, as an attribute in the schema, so the manifest and the
   generated bindings say which tables conflate.
2. *What a conflated frame guarantees.* Settled: every row in it shows its state as of the frame's
   LSN, and the ops compose the way a client cache already composes them: an insert then an update
   is an insert, and an insert then a delete is nothing. Transactions are no longer delivered one
   frame each for that table. Tables that do not opt in keep per-transaction frames, unchanged.
3. *The caller's own writes.* Settled: a reducer's own result is never conflated away, so a client
   still learns its call committed.
4. *Protocol.* Settled: no new frame type if decision 2 holds, because a conflated frame is an
   ordinary update frame with fewer ops; the contract changes, the bytes do not. If it needs a flag,
   that is protocol version 4.

## Ordering

**32 before 33.** Removing FASTER before MelangeLog holds long keys strands every deployment that
followed the 0.5.0 upgrade notes. 33's rename lands in the same release as the removal, so
consumers change their package reference and configuration once.

**35 before the conditional half of 34.** Dropping protocol version 2 and the JSON node link is only
safe inside a window that is written down and tested. 34's unconditional half can land any time.

**36 before 37.** Phase 31 recorded conflation's trigger as "delivery, not handoffs, being the limit
once the leads above are done". Fixing handoffs first is what makes that measurable. If 36's
re-measure shows delivery is still not the limit, 37 still ships for the experience, but its
numbers are recorded honestly as an experience change, not a throughput win.

**36 is independent of 32–35** and can run in parallel with them.

## What 0.6 deliberately excludes

- **Read-side fan-out.** Phase 31's shared fan-out answered its trigger
  ([idea-bin entry](../idea-bin/read-side-fanout.md)), and conflation (37) comes first in phase 31's
  order.
- **Engine packages for Godot or Unity, and more client languages.** Both stay in the idea bin
  ([engine-integration-packages.md](../idea-bin/engine-integration-packages.md),
  [additional-client-languages.md](../idea-bin/additional-client-languages.md)) until their triggers
  fire. Phase 37's buffer is client-library code in the two existing clients, not an engine package.
- **More than one gateway** ([gateway-scale-out.md](../idea-bin/gateway-scale-out.md)). That is the
  ceiling past a few thousand players, beyond what 36 and 37 are measured against.
- **Unreliable/UDP transport**, permanently, as [ROADMAP.md](../ROADMAP.md) records. Phase 37 is the
  supported alternative, not a step toward it.

The standing conventions hold here exactly as before:
- every configuration item goes in [CONFIGURATION.md](../CONFIGURATION.md) in the change that
  introduces it;
- every noun goes in [GLOSSARY.md](../GLOSSARY.md);
- every signal goes in [OBSERVABILITY.md](../OBSERVABILITY.md).
