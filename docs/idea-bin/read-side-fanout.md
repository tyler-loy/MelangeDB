# Read-side fan-out off the writer

**Shape:** move subscription fan-out out of the engine's write lock, so the number of subscribers on
a shard stops being a cost the write path pays.

**Status:** **trigger fired, 2026-11-20** ([phase 20](../road-to-0.3/plan-phase-20.md)), then
**answered the other way, 2026-11-22** ([phase 31](../road-to-0.4/plan-phase-31.md) step 2): shared
fan-out, still under the lock, cut a subscriber's cost to the lock by about a factor of ten, so this
stays undecided and unneeded at measured densities. See [after phase 31](#after-phase-31) below. It is
still the one idea in this bin that trades away a stated guarantee. Read the consistency section
before treating it as a throughput knob.

## What exists today

Fan-out runs **under the write lock**, as a commit observer, before the hot store applies the write
set. `SubscriptionEngine` is explicit that this is deliberate:

> every fan-out runs under the engine's write lock, which is the whole consistency story

The cost is already well attacked from other directions. Subscriptions are indexed by table, so a
commit touching table T tests only T's subscriptions. Protocol v2 made the shared unit a span of
bytes rather than a decoded dictionary, and row wire bytes are memoized across the subscriptions a
single fan-out visits them for.

## The argument for

On a crowded shard the write lock is the serialization point for everything, and fan-out is work
done inside it that is proportional to **subscriber count**, not to write-set size. Two hundred
players watching one town square means every commit in that square pays two hundred subscriptions'
worth of matching before the lock releases — and phase 17's group commit, which raised concurrent
throughput substantially, did nothing about this because it batches fsyncs rather than shortening
the critical section.

If subscriber count turns out to be the binding constraint on a hot shard, this is the lever that
addresses it and no other shipped lever does.

## The argument against

**It buys throughput with the consistency property the design was built around.** Under the lock,
the world a subscriber is told about and the world the store holds advance together; a subscriber
cannot observe a delta ordering that no transaction produced. Fan-out on the read side has to
reconstruct that ordering explicitly, and the failure mode is not a slow client — it is a client
that saw an impossible world.

**It may be solving a problem that doesn't exist.** The per-subscription cost has already been cut
twice (table indexing, protocol v2 byte sharing). Whether fan-out is a meaningful share of
lock-held time at realistic subscriber counts is unmeasured. This is a rewrite of the consistency
core justified, at present, by arithmetic rather than by a profile.

## Reopening trigger

**[Phase 20](../road-to-0.3/plan-phase-20.md) shows subscriber count, not commit rate, is the
crowded-shard limit** — specifically, fan-out measured as a significant share of lock-held time at
realistic player density on one shard.

Until that profile exists this stays here. The hotspot numbers that get quoted in this project have
a habit of being re-measured and changing the argument: phase 10's ceiling was superseded by phase
17's, and any case built on the older figures is a case built on a machine that no longer describes
the system.

## The profile (phase 20)

The trigger asked for a profile instead of arithmetic. The profile:

- **Setup:** one shard, a fixed ~750 commits/s from 50 movers, and subscribers swept 50 → 400
  (interleaved arms; [LOAD-TESTING.md](../LOAD-TESTING.md)).
- **Share:** post-commit, where fan-out runs, is **66% of locked time at 50 subscribers, 75% at
  100, 87% at 200, and 90% at 400**. The bar was 25% at 200.
- **Cost:** it grows linearly, at about 5.5 µs per subscriber per commit, all under the write lock.
- **Wall:** at about 200 subscribers the lock is busy for the whole of each second (750 × 1.3 ms),
  and call-to-delta jumps from tens of milliseconds to ten seconds. That's the capacity ladder's
  ~110–120k delivered rows/s wall, now attributed to the subscription evaluation inside the commit.

What the profile does **not** say:

- **That moving fan-out off the lock is the right lever.** A cheaper per-subscriber evaluation, for
  example sharing the verdict across subscribers whose predicates are identical, which the sweep's
  subscriptions all were, attacks the same 5.5 µs without touching the consistency story. Measure
  that first.
- **That 200 subscribers on one shard is the reference workload's shape.** The reference workload's
  production deployment has had no player traffic in 30 days, so its real density is unmeasured.

The argument against stands unchanged. What changed is the second paragraph of it: the problem
exists, and it is the dominant cost of a crowded shard's write lock.

## After phase 31

The profile's first caveat was the right one. [Phase 31](../road-to-0.4/plan-phase-31.md) step 2
took the cheaper lever it named and left the lock where it is:

- **Shared fan-out (0.4).** Subscriptions with the same table, predicate and projection, and no row
  policy, form a group. The fan-out evaluates a group once per op, encodes its rows once, and gives
  every member the shared bytes under its own subscription id. The wire bytes are unchanged. Woken
  send loops are released once per commit, not once per frame. Column-policy masks and a row
  policy's own-row reads are shared too (0.5.1, [#315](https://github.com/tyler-loy/MelangeDB/issues/315)).
- **Most of the "fan-out" cost was the gateway's garbage.** The cluster gateway allocated a 64 KiB
  buffer per node message and decoded every row it relayed, and GC pauses stop the thread holding the
  write lock too. With that fixed, a subscriber costs the lock about **0.5 µs per commit**, against
  phase 20's 5.5 µs. One shard at 750 commits/s carries **1,600 subscribers with the lock 69% busy**,
  where phase 20's run saturated at about 200.
- **In the reference game's shape, no shard's write lock is more than 18% busy** (16 shards, a 5x5
  view, 1,200 players). The game's limits are now handoffs and the gateway, not the lock
  ([LOAD-TESTING.md](../LOAD-TESTING.md#where-the-games-shape-breaks-phase-31-2026-11-22)).

What this leaves:

- **Fan-out is still the largest part of a crowded shard's lock time;** it is just roughly ten times
  cheaper per subscriber. A shard far denser than 1,600 subscribers at 750 commits/s, or with many
  per-subscriber row policies (which cannot be grouped), would find the wall again.
- **Conflation comes first** ([phase 31](../road-to-0.4/plan-phase-31.md#steps-3-to-5) step 3). It
  coalesces position-like updates, so it cuts fan-out work and delivered rows without touching the
  consistency story. Phase 31 orders it before this idea.

**Revised reopening trigger:** a shard's write lock measured busy most of each second in a real or
load-tested shape, with post-commit fan-out the majority of it, after conflation if that has shipped.
The figures to beat are phase 31's, not phase 20's.
