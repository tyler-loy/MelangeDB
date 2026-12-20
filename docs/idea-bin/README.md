# The idea bin

Things that might be worth building, kept where they can be argued with.

This is **not** a roadmap and **not** a deferral record. Those two exist already and mean specific
things:

- [ROADMAP.md](../ROADMAP.md) is what shipped and what is planned. Its **Known deferrals** section
  is a list of *decided refusals* — each one has reasoning behind it, and several are permanent.
- [road-to-0.1/](../road-to-0.1/) and [road-to-0.2/](../road-to-0.2/) are phase plans: written
  before the work, kept afterwards as the decision record.
- [design/](../design/) holds worked-through designs for things being built or explicitly re-deferred.

What lives here is the third category: **undecided**. Not refused, not scheduled, not designed. An
idea in this directory has been thought about enough to have a shape, and not enough to have a
verdict.

## The rule

Every entry carries three things, and an entry missing any of them should be deleted rather than
kept:

1. **A shape.** What the API or mechanism would actually be. "Area-of-interest subscriptions" is a
   wish; `SubscribeAroundAsync(x, z, radius)` desugaring to the existing range predicate is a shape.
2. **What it costs and what it touches.** Enough to tell a small idea from a subsystem.
3. **A reopening trigger.** The measurement, the named consumer, or the event that turns this from
   an idea into a phase. Without one, an idea sits here forever and the directory becomes a
   graveyard that nobody reads and nobody prunes.

The trigger is the load-bearing part. This project's habit is to record *why* something is not being
built — an idea with no stated trigger has not met that bar yet.

## What this directory must not do

It must not soften a recorded refusal. If `ROADMAP.md` says something is deferred with reasoning,
that reasoning stands until the trigger fires; a bin entry proposing a shape for it is a proposal
against a live decision, not a quiet reversal. Where the two overlap — currently
[shard-ha-warm-replica.md](shard-ha-warm-replica.md) and
[identity-sharded-hub.md](identity-sharded-hub.md) — the entry links the deferral and the deferral
links the entry, and neither restates the other's argument.

## The bin

| Idea | Shape in one line | Trigger |
| --- | --- | --- |
| [area-of-interest-subscriptions.md](area-of-interest-subscriptions.md) | `SubscribeAroundAsync(x, z, radius)` over the existing range predicate | A second consumer reinventing the linearized-key pattern |
| [shard-ha-warm-replica.md](shard-ha-warm-replica.md) | A warm replica per hot shard, pre-warmed projection, takes the lock on fence | The reassignment window measures user-visible |
| [additional-client-languages.md](additional-client-languages.md) | A thin Python client — connect, SQL, call — not a peer of the C# one | A named consumer, once client conformance exists |
| [engine-integration-packages.md](engine-integration-packages.md) | Official Godot / Unity packages wrapping `DispatchMode.Manual` | Someone shipping a game hits a wrapper bug we could have owned |
| [client-interpolation-helpers.md](client-interpolation-helpers.md) | Buffer-and-interpolate helpers — the stated answer to "no UDP" | Scheduled: [road-to-0.6](../road-to-0.6/README.md) phase 37, the buffer half |
| [read-side-fanout.md](read-side-fanout.md) | Move subscription fan-out off the write lock | Fired in phase 20, answered by phase 31's shared fan-out; reopens if a shard's lock is mostly fan-out at phase 31's figures, after conflation |
| [dev-host-hot-migration.md](dev-host-hot-migration.md) | `dotnet watch` migrates in place instead of dropping clients | The reconnect loop costs more than the fix |
| [engine-sagas.md](engine-sagas.md) | Declared cross-node sagas: engine-owned outbox, retry, receipts, parking | Every listed consumer flow fits with less code than today |
| [identity-sharded-hub.md](identity-sharded-hub.md) | Hub `Global` tables partitioned by identity into fixed buckets | Load test or telemetry projects hub saturation before the target population |
| [object-storage-driver.md](object-storage-driver.md) | Shard logs as write-once chunk objects on S3 or Azure Blob, with conditional writes as the fence | Azure half planned as [phase 39](../road-to-0.6/plan-phase-39.md). S3: a deployment without shared filesystem storage, plus a measured PUT latency and request bill |
| [distributed-reducers.md](distributed-reducers.md) | A reducer spanning declared participants, optimistic body, short prepare, presumed abort | A named flow a saga cannot make correct, after engine sagas ship |
| [gateway-scale-out.md](gateway-scale-out.md) | The gateway in processes of its own, several behind a load balancer, reaching the hub over the network | A two-machine measurement where the gateway process, not the shard nodes, is saturated |
| [custom-schema-migrations.md](custom-schema-migrations.md) | A destructive change carries an `IMigration` that reads the old shape through typed accessors and runs in the marker's transaction | A named consumer's destructive change on live data the manual recipe can't do safely |
| [file-storage.md](file-storage.md) | A `FileId` column, upload/delete reducers, and an async `IFileStore` driver: S3 (and compatibles), Azure Blob, file system, or custom | A named consumer storing user-generated files, or file-sized values measured in `Bytes` columns |

Six of these came from an outside review of the project, each claim checked against the code before
it was written down here; the seventh (additional client languages) came out of scoping the
TypeScript client; three more came from a consuming game's review of its own hand-written sagas
and hub load. The newest two came from surveying SpacetimeDB v2.19.0, which shipped both for
Rust modules. Two items from the outside review are **not** here because they are already recorded
refusals with reasoning in [ROADMAP.md](../ROADMAP.md): sharding the hub, and
interpolation-instead-of-UDP as a transport question. Sharding the hub has since gained a bin entry
proposing a shape against that refusal, under the overlap rule above. A third — a stock admin console — was added to
that deferrals list rather than to this bin, because it is decided.
