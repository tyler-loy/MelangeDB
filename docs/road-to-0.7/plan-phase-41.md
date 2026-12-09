# Phase 41: an asynchronous commit path

**Status:** planned 2026-12-08, not started. Every decision below is open, with a leaning. Nothing
here is built. **The phase has a cost gate** ([below](#the-cost-gate)): the async path is built
behind a switch, its cost is measured against today's path, and the owner decides from the numbers
whether to keep it or drop it before any caller depends on it.

This phase makes a reducer call give its thread back while its commit is in flight to the storage,
so that shard storage on Azure Blob (phase 39) and Azure Files (phase 40) can run on the default
.NET thread pool. It is what the frozen phase 40 stack (draft PRs #359 to #363) waits for.

## Why

Phase 39's driver did not ship in 0.6.0 because, under the game load, the commit wait starves the
thread pool ([measured](../road-to-0.6/plan-phase-39.md#measured-2026-11-30-thread-pool-starvation-and-not-shipped-in-060)):

| Run (16 shards, about 3,000 calls/s, `--fsync commit`, 4-vCPU VM, real account) | Result |
| --- | --- |
| Default thread pool | **Failed**: 70 storage writes/s, p99 2 s, max 50 s, requests given up |
| Default pool, 64 shards | Never served a call |
| `DOTNET_ThreadPool_ForceMinWorkerThreads=256` | **Passed**: 465 writes/s, p99 19 ms |

Phase 40's PR #363 moved the drivers' background work (uploads, segment preparation, seals, replica
refreshes, fan-outs) onto threads each storage owns. That lowered the pool a node needs, but the
default pool still fails in the reproduction (`tools/MelangeDB.StorageThreads`, on that branch):

| Build | Pool | Calls/s | Gave up |
| --- | --- | --- | --- |
| Before #363 | default (4) | 7 | 4 |
| After #363 | default (4) | 4 to 938 | 3 to 17 |
| After #363 | min 64 | 1,702 | 0 |
| Before #363, callers on threads of their own | default (4) | 2,998 | 0 |

The last row is the point: **when the callers do not wait on pool threads, the default pool is
enough, even before #363.** What is left is the commit path itself. About 3,000 calls/s × 35 ms
per commit ≈ 100 pool threads held at once, and the SDK makes its new connections on that same
pool, so the requests the held threads wait for queue behind them.

Raising the pool's minimum works and is the documented stopgap, but it is a number every operator
has to size from the call rate and the storage's latency, and getting it wrong looks like a hang.

## Where a commit holds a thread today (read from the code, 2026-12-08)

### The call

1. A client's `CallReducerFrame` arrives in `MelangeSocketConnection`'s receive loop (on the shard
   node, one per player session, through the mux link or a per-session socket). The loop is
   `async`, so it runs on a pool thread.
2. `HandleFrameAsync` calls `HandleCallReducer` **synchronously**, which calls
   `MelangeReducerHost.Call`, which calls `MelangeEngine.Invoke`.
3. `InvokeCore` (or `InvokeSnapshot`) runs the body under the engine's write lock, appends the
   record (`FileCommitLog.Append`, buffered), runs observers and appliers, and releases the lock.
   This part is short and CPU-bound. It cannot await: it is inside a `lock`, and the reducer body
   is a synchronous `Action<ReducerContext>`.
4. **Outside the lock, `_log.WaitDurable(lsn)` blocks.** This is the wait that matters.
5. Then `ConfirmAcknowledgement` (the lease check that can turn a durable commit into
   `CommitOutcomeUnknownException`), telemetry, and `CompleteDeferredSnapshot`, which on a shipped
   log publishes a snapshot to the storage, also on this thread.
6. The reply is enqueued and the receive loop reads the next frame. Calls on one session run one at
   a time, in order.

The same call reaches the engine from three other places, each on a pool thread:
`MelangeHttpEndpoints` (an HTTP handler that calls `Reducers.Call` synchronously), the node link's
`shard-execute` (dispatched with `Task.Run` by `NodeLink.ReadLoop`), and the MCP tool.

### The durable wait

`FileCommitLog.WaitForWatermark` is a group commit with an elected flusher:

- the first waiter to find no flush in flight becomes the flusher and runs `FlushBatch` on its own
  thread; everyone else parks in `Monitor.Wait(_flushGate)`;
- on a shipped log, `FlushBatch` is `ShipBatch`: `IShardLogShipper.Pace()` (sleeps to keep appends
  `MinAppendIntervalMs` apart), then `Ship(...)`, a blocking network request;
- under `FsyncPolicy.Interval`, `FlushTimerTick` ships from a `System.Threading.Timer`, on the pool.

So **every log write runs on a pool thread, and every commit waiting for it holds another.** Phase
40 tried moving `Ship` onto the storage's threads with the waiters still blocking: it still collapsed
(6 calls/s), because the waiters were the problem.

### Other synchronous waits on the durable watermark

| Where | Thread it blocks | Matters on Azure? |
| --- | --- | --- |
| `MelangeSocketConnection.TryDequeueNext`: the delta lane's durability gate | the connection's send loop (pool) | Yes: every subscriber with a delta past the watermark |
| `MelangeSocketConnection` subscribe and resume (`WaitDurable` on the anchor and resume head) | receive loop (pool) | Yes, at each subscribe |
| `MelangeEngine.ApplyInternal`: handoff steps, imports, border copies, bulk groups | handoff threads (phase 36) or `Task.Run` | Yes: phase 36's 2 to 8 handoff threads each wait one ship per step |
| `MelangeEngine.ShipThrough`: handoff markers, border resets, drain | the step's thread | Yes |
| `MelangeProducerHost`: `await Task.Run(() => log.WaitDurable(lsn))` | a pool thread, hidden behind an `await` | Yes, for producers reading their own write |
| `MelangeScheduler.Fire` → `CallScheduled` | the scheduler's drain | One thread per shard, so bounded |
| `HubRuntime` (event resets, the hub's log) | hub | No: the hub's log is local |
| Shape migration marker, init reducers | startup | No |

## Design

The shape is the one phase 40 named second: **the engine appends under its lock as now, and the
caller awaits the durable watermark; shipping runs on a thread the log owns.** Nothing that waits
for the storage holds a pool thread, and nothing the storage does needs a pool thread except the
short continuations of async I/O and of the waiters it completes.

### 1. The log: an awaitable watermark

- **`ValueTask WaitDurableAsync(ulong lsn, CancellationToken)`** on `ICommitLog`, with a default
  that returns a completed task (a log with no deferred durability), as `WaitDurable` has today.
- **Waiters, not parked threads.** `FileCommitLog` keeps a queue of `(lsn, TaskCompletionSource)`,
  ordered by LSN. Whoever advances `_durableLsn` completes every waiter at or below it, and a
  poisoning completes every waiter with the failure, the same exception `ThrowIfUnwritable` throws
  today. Completion uses `RunContinuationsAsynchronously`, so a reply's send never runs on the thread
  that flushed.
- **A fast path with no allocation.** If `_durableLsn >= lsn` already (common under `Interval`, and
  for every waiter that a batch already covered), the call returns a completed `ValueTask`.
- **The sync `WaitDurable` stays**, implemented as today, for the callers this phase leaves
  synchronous (startup, the hub, tests). It and the async waiters share the one watermark and the one
  election, so the two can be mixed on one log.

### 2. Who flushes

- **A local log keeps the elected flusher.** An async waiter that finds no flush in flight fsyncs
  inline, as a sync waiter does today, then returns. A lone caller pays exactly today's latency, with
  no thread hop. A waiter that finds a flush in flight registers and returns an incomplete task
  instead of `Monitor.Wait`. So the local path also stops parking threads, which helps the game's
  default deployment too, but the fsync itself still runs on a caller.
- **A shipped log gets a ship loop**, one dedicated thread per open shipped log ("MelangeDB log
  shipper"). It sleeps until there is something above the watermark that someone wants
  (`OnCommit`: any waiter; `Interval`: the interval elapsed; `ShipThrough`: asked now), then runs
  today's `Pace`, `ShipBuffered` and watermark update unchanged, and completes the waiters. No caller
  ever runs `Ship`. The `Interval` timer goes away for shipped logs; the loop is the timer.
- **`IShardLogShipper` does not change** (leaning; decision 2). The loop calls the same synchronous
  `Pace` and `Ship`, so the batch rules, the fence, the position checks and the poison-on-throw rule
  all stay as phase 39 built them, and the drivers need no change for this phase.
- **Group commit is unchanged in effect.** One ship in flight per shard, and everything appended
  meanwhile goes in the next. The difference is only which thread runs it.

### 3. The engine: `InvokeAsync`

- **`ValueTask<ulong> InvokeAsync(...)`**, beside each public `Invoke` overload, and
  `ApplyInternalAsync` for the internal path. Each runs the locked portion synchronously, exactly as
  `InvokeCore` and `InvokeSnapshot` do now, then `await _log.WaitDurableAsync(lsn)`, then
  `ConfirmReducerAcknowledgement` and the telemetry.
- **Extract, don't fork.** `InvokeCore` and `InvokeSnapshot` split into a locked `Commit...` that
  returns the LSN and the timings, and a completion that runs after the wait. The sync `Invoke` is the
  commit, then `WaitDurable`, then the completion; the async one awaits instead. One copy of the
  locked code, two short tails.
- **`_inReducer` is a `ThreadLocal<bool>`** and must be cleared before the first `await`, not in a
  `finally` that may run on another thread. It only guards against nested calls from inside a body,
  and the body is over before the wait, so clearing it at the end of the locked portion is correct.
  A test resumes the completion on a different thread and checks the flag on both.
- **The deferred snapshot.** `CompleteDeferredSnapshot` writes a snapshot and, on a shipped log,
  uploads it. On the async path it is handed to the shard store's background work for a shipped
  log (the storage's threads, from #363, or a `LongRunning` task on `main` until that lands), and run
  inline as today for a local log. The caller's reply never waits for an upload (decision 4).

### 4. The callers

- **`MelangeReducerHost.CallAsync`**, the async twin of `Call`, with the same validation, rate limit,
  policy and DI scope. The scope is disposed after the await, so scoped services live as long as the
  call, as today.
- **The socket connection** awaits it: `HandleFrameAsync` does
  `await HandleCallReducerAsync(call)`. The receive loop still reads the next frame only after this
  call has its reply, so **per-session order is unchanged**: call B's body never starts before call
  A's commit is durable and acknowledged. Pipelining a session's calls is not in this phase
  (decision 3).
- **The HTTP endpoint and the MCP tool** await `CallAsync`.
- **The node link's `shard-execute`** returns the task from `CallAsync` instead of
  `Task.FromResult`. `DispatchAsync` already awaits handler tasks.
- **Handoff steps** (`FreezeAndCollect`, `Import`, `Release`, `Abort`) use `ApplyInternalAsync` and
  `ShipThroughAsync`, awaited on phase 36's handoff scheduler. Phase 36's rule holds: the scheduler
  hides itself, so the continuation runs where the waiter completes it (the pool), and the reply's
  send is short. Decision 5 covers whether to resume on the handoff threads instead.
- **The delta lane's gate.** `SendLoopAsync` checks the head frame's LSN against `DurableLsn` before
  `TryDequeueNext`, and awaits `WaitDurableAsync` when it is above. `TryDequeueNext` keeps its sync
  check as an assertion (it then never waits).
- **Subscribe and resume** await the anchor and the resume head.
- **`MelangeProducerHost`** awaits `WaitDurableAsync` instead of `Task.Run(WaitDurable)`.
- **The scheduler** keeps its synchronous fire on a shard with a local log. On a shipped log it awaits
  `CallScheduledAsync` from its drain (decision 6).
- **Left synchronous:** init reducers, the shape migration marker, the hub's waits, backup's fence,
  the CLI and tests. Each is at startup, on the hub's local log, or off the serving path.

## What could starve or deadlock

- **Sync-over-async.** No path this phase touches blocks on a task. A sync `WaitDurable` on a shipped
  log waits on a `Monitor` that the ship loop (a running thread) pulses. An async waiter never blocks.
  A `GetAwaiter().GetResult()` on `WaitDurableAsync` anywhere is the bug this phase exists to remove;
  an analyzer rule (or a grep in CI) refuses it in `src/`.
- **The ship loop needs nothing from the pool to make progress,** except: the SDK's new connections
  (made asynchronously on the pool) and its retries' delays. With nothing else blocking the pool,
  those run at once. The test plan saturates the pool on purpose to prove the commit path still moves.
- **Locks across awaits.** None. Every await is after the write lock is released, outside
  `_flushGate`, `_lock` and `_fsyncLock`. The C# compiler forbids `await` in a `lock`, and the
  extraction in step 3 keeps the locked code in a method with no awaits.
- **Completions on the flusher's thread.** `RunContinuationsAsynchronously` keeps a waiter's
  continuation (a reply's send, the next frame's read) off the ship loop and off a local flusher's
  caller. Without it, one shard's ship loop would run hundreds of replies before its next ship.
- **The local flusher's lone-caller path.** An async call that fsyncs inline holds its thread for the
  fsync, as today. That is the existing local-disk behaviour, not a new risk, and it is what keeps a
  single caller's latency flat.
- **Order of what a client sees.** A reply still follows durability and the acknowledgement check. A
  delta still follows durability. A session's calls still run one after another. The only change a
  client could see is timing.
- **Shutdown.** Closing a log stops its ship loop after the current ship, then fails every waiter
  still queued with the same "closed" error a parked sync waiter gets today. A test closes a shard with
  waiters queued and checks each gets an error, none hangs.
- **Poisoning.** A failed ship fails every waiter in the batch and every later one, exactly as today's
  `PoisonBatch` and `ThrowIfUnwritable`. The engine's `CommitOutcomeUnknownException` and the
  socket's error codes are unchanged.

## Alternatives considered

- **Calls on a shard with a remote log run on threads of their own** (phase 40's first way out,
  phase 36's pattern). The reproduction's `--callers threads` passed before #363 with this. It is a
  smaller change (the server only), but it moves the problem rather than removing it: those threads
  still each hold a commit, so their count has to cover call rate × commit latency, which is the
  number operators already can't size. It also leaves the delta gate and handoff steps blocking.
  **Kept as the fallback** if step 3 turns out larger than planned (decision 1).
- **A fully asynchronous `IShardLogShipper`** (`PaceAsync`, `ShipAsync` with the SDK's async calls,
  no ship thread). Fewer threads at high shard counts, and the natural end state. But it rewrites the
  part of both drivers that the fence depends on, while the frozen stack is waiting. Leaning: later,
  once there is a measured reason (decision 2).
- **Raising the pool's minimum automatically** when a shipped log opens. Cheap, and still the
  stopgap, but it is the same sizing problem, made by the library instead of the operator.

## Costs

What this design costs, even when it works. The [cost gate](#the-cost-gate) measures the ones that
can be measured.

- **A wide change.** The engine gains an async twin of each entry point, and the socket, HTTP, MCP,
  `shard-execute`, handoff and scheduler callers move to it. That is more surface for subtle bugs,
  such as the `ThreadLocal` `_inReducer` flag across an await. The mitigation is one locked core
  shared by both paths and one case table run through both, not two copies.
- **Local disk may get slightly slower.** A waiter that used to park in `Monitor.Wait` now
  allocates a `TaskCompletionSource` and resumes on a pool thread
  (`RunContinuationsAsynchronously`). That is microseconds and an allocation per waiting call, on the
  default deployment's hot path, where nothing was starving.
- **A thread per shipped log.** 64 Azure shards on a node is 64 mostly idle threads, each blocking in
  the synchronous SDK while it ships. A lone caller on a shipped log also pays one thread wake-up
  that today's elected flusher does not.
- **The pool still matters, a little.** The SDK makes new connections on the pool, and completed
  waits continue there. If application code blocks pool threads elsewhere, commits can still stall,
  only much later than today.
- **A session is still one call at a time.** On Azure each call waits for the storage, about 5 to
  35 ms, so one session tops out around 30 to 200 calls a second. This phase frees threads; it does
  not make a single caller faster. Only pipelining (decision 3) would.
- **Rebase friction with #363.** Its storage threads and this phase's ship loop overlap, so the
  stack's rebase needs care: which threads ship, and which run preparations and snapshots.
- **More API to keep.** `InvokeAsync`, `CallAsync` and `WaitDurableAsync` are additions that stay.
  Anyone who keeps calling the sync methods on a hot path still blocks a thread.

## The cost gate

Steps 1 to 3 are built behind an internal switch, `CommitLog:AsyncCommit` (default `false` while the
phase is open, undocumented), which selects, per process, whether callers take the async path or
today's sync one. Both run from one build, so A and B differ by nothing else. (The gate has
 run, and the switch is gone: see [Gate results](#gate-results).) Nothing in steps 5 and 6
starts until the owner has read the numbers.

**What is measured,** each as interleaved pairs (A B B A), the switch off and on:

| Measure | How | Keep if |
| --- | --- | --- |
| Single-caller commit latency, local disk | `CommitPathBenchmarks` "full commit", `OnCommit` and `Interval` | Within 3% of A, or within run-to-run noise if that is larger |
| Contended commits, local disk | `GroupCommitBenchmarks` at 1, 4, 16 callers, plus a new 256-caller case started from pool threads | Throughput no worse than A; allocations per commit up by at most one small object |
| The game's shape, local disk | Load tool `all`, 1,200 and 1,600 players, as phase 36 ran it | Reducer p50/p99, saga time and call-to-delta no worse than A beyond noise; pool threads and queue no higher |
| Azure, reproduction | `tools/MelangeDB.StorageThreads`, default pool, `DOTNET_PROCESSOR_COUNT=4`, 16 and 64 shards | B passes (about 3,000 calls/s, nothing given up) where A fails |
| Azure, real account | Phase 39's run, 16 and 64 shards, default pool: Blob from `main`; Files on the stack rebased onto this branch | B passes without `ForceMinWorkerThreads` |
| Ship threads | Server CPU by thread, `MelangeDB log shipper` | A small fraction of a core in total |
| The change itself | Lines touched outside tests; bugs found by the case table | Recorded, for the owner's judgement |

**The three outcomes:**

1. **Keep.** Everything above holds: remove the switch (the async path is the only path for the
   callers in step 3), then steps 5 and 6.
2. **Keep, Azure only.** Local disk regresses beyond the bounds but Azure passes: callers take the
   async path only when the shard's log is shipped, and local logs keep today's path. This is the
   switch made per log instead of per process, and the doubled path becomes permanent, which is
   itself a cost to weigh.
3. **Drop.** Azure does not pass, or the change costs more than it buys: revert steps 1 to 3 (they
   are separate commits), and record the numbers here. The Azure stack then either stays frozen or
   ships with the fallback, dedicated call threads for shipped shards plus the documented pool
   minimum (decision 1). That choice is the owner's at that point.

## Test plan

In `tests/MelangeDB.Core.Tests`:

- **`AsyncDurableWaitTests`** (the log alone, local and shipped through an in-memory shipper with a
  latency): a waiter below the watermark completes synchronously; waiters complete in LSN order, each
  only when covered; one ship covers many waiters; a failed ship fails every covered and later waiter
  with today's exception; closing fails every queued waiter; sync and async waiters on one log both
  complete; under `Interval` the loop ships on the interval and `ShipThrough` ships at once; no
  continuation runs on the ship loop's thread.
- **`InvokeAsyncTests`**: the same results, outcomes, telemetry and slow-reducer warnings as `Invoke`
  for commit, abort, rejection, guard failure, durability failure and outcome-unknown, for both
  isolations (a shared case table runs both entry points); `_inReducer` is clear after the locked
  portion, whatever thread the completion runs on; a nested call from a body still throws.
- **`CommitThreadsTests`** (a collection that runs alone, because it saturates the pool): a shipped
  log with 35 ms per ship, 300 concurrent callers started from pool threads, `ThreadPool.SetMinThreads`
  at the processor count. All calls complete, at a rate near the shipper's batching limit, and the
  pool's thread count stays near its minimum. **The mutation check:** replace the await in
  `CallAsync` with `.GetAwaiter().GetResult()`, and the test must fail; then restore.

In `tests/MelangeDB.Transport.Tests` and `tests/MelangeDB.Cluster.Tests`:

- per-session order under concurrency (two calls on one session, the second reading the first's write);
- the delta gate: a subscriber never receives an LSN above `DurableLsn` with a slow shipper, and its
  send loop holds no thread while waiting;
- `shard-execute`, HTTP and handoff steps through the async path; phase 36's
  `HandoffSchedulingTests` stay green;
- the existing suites, then the full solution, both gateway modes.

## Measurement (the owner runs it)

The measurements are [the cost gate's](#the-cost-gate). Bring `tools/MelangeDB.StorageThreads` to
`main` from #363 first, so the reproduction runs against this branch. Record every table here and
the game-shape numbers in LOAD-TESTING.md beside phase 36's, whatever the outcome: a dropped phase
keeps its numbers as the record of why.

**How to run it.** `pwsh tools/phase-41-gate.ps1` builds Release once and runs the local rows A B B A,
writing every run's output and a `results.md` of tables to `artifacts/phase-41-gate-<time>/`:

- the benchmarks, one BenchmarkDotNet run per arm (`MELANGE_BENCH_ARM`), since a run orders its cases by parameter; `-InProcessBenchmarks` where a worktree under the repository holds another copy of the benchmark project, which the default toolchain refuses;
- `MelangeDB.StorageThreads` at 16 and 64 shards with `DOTNET_PROCESSOR_COUNT=4`;
- the load tool's `all` at 1,200 and 1,600 players in phase 36's shape.

`-SkipLoad` leaves out the load runs, which take about ten minutes each. `-StorageDriver blob` puts the
reproduction on the blob driver over Azurite rather than the in-memory store. `-Quick` checks the
script in a few minutes and measures nothing. StorageThreads came over from phase 40's branch with
its Files driver left behind: `main` has none. Its default driver is an in-memory store with the
same injected latency (`--driver memory`); `--driver blob` is the blob driver on Azurite, or on an
account with `--blob-connection-string`. `--async-commit true|false` is the switch.

## Gate results

Measured 2026-12-08 on the owner's workstation (32 logical processors, Windows 11), branch
`phase-41/cost-gate` at 0e5e674, by `tools/phase-41-gate.ps1` (out-of-process BenchmarkDotNet, 60 s
StorageThreads runs on the memory driver, 120 s load runs), A = switch off, B = on, A B B A. Each cell
is the two runs of that arm. One B load run at 1,200 players died at connect with the driver out of
socket buffers (`WSAENOBUFS`, as phase 36 saw) before measuring anything; it was rerun after the rest.

| Measure | A (switch off) | B (switch on) | Keep if | Holds |
| --- | --- | --- | --- | --- |
| Single-caller commit, `OnCommit`, 1 row | 795 / 780 µs | 822 / 796 µs (+2.7%) | Within 3% of A, or within noise | Yes |
| Single-caller commit, `Interval`, 1 row | 5.94 / 5.57 µs | 6.54 / 6.12 µs (+10%, ~0.6 µs) | Within 3% of A, or within noise | **No** |
| Single-caller commit, 10 and 100 rows | `OnCommit` 818 / 801, 993 / 924 µs; `Interval` 17.4 / 17.4, 137 / 140 µs | `OnCommit` 875 / 801, median 995 / 966 µs (outliers in both runs); `Interval` 22.2 / 19.5, 174 / 141 µs | Within 3% of A, or within noise | `OnCommit` within noise; `Interval` **no** at 10 rows (+19%), mixed at 100 |
| Contended commits, 1 / 4 / 16 threads | 807 / 782, 355 / 339, 121 / 109 µs per commit | 836 / 781, 377 / 350, 111 / 106 µs | Throughput no worse than A | Within noise (4 threads +5%, A's own runs differ 5%) |
| Contended commits, 256 pool callers | 46.1 / 50.0 µs per commit | 15.6 / 14.8 µs (3.2× the throughput) | Throughput no worse than A | Yes |
| Allocations per commit | 1 caller 3.1 KB; 4 / 16 / 256 callers 3.2 / 3.3–3.5 / 3.5 KB | 1 caller 3.0–3.2 KB; 4 / 16 / 256 callers 3.5–3.6 / 3.7–3.8 / 4.1 KB | At most one small object more | Single caller yes; contended **no** (+0.35–0.65 KB: the waiter's TCS, its Task and the continuation's state machine) |
| Game's shape, 1,200 players | call-to-delta p50 51 / 48 ms, p99 1,688 / 1,257 ms; saga mean 149 / 165 ms, none over 1 s; 448k / 448k rows/s; pool queue mean 1,537 / 1,370, ≤ 53 threads | p50 52 / 64 ms, p99 2,018 / 1,472 ms; saga mean 133 / 140 ms, none over 1 s; 440k / 442k rows/s; queue mean 1,584 / 1,483, ≤ 53 threads | p50/p99, saga, call-to-delta no worse; pool no higher | Within the run-to-run spread; all pass, no disconnects |
| Game's shape, 1,600 players | p50 232 / 166 ms, p99 6,141 / 5,034 ms; saga mean 182 / 203 ms, none over 1 s, no gateway hold over 5 s; 736k / 745k rows/s; queue mean 2,227 / 1,855 | p50 212 / 184 ms, p99 5,881 / 5,495 ms; saga mean 232 / 177 ms, **514 / 145 over 1 s**, 29 / 0 gateway holds over 5 s; 732k / 742k rows/s; queue mean 1,982 / 2,073 | As above | Latency and pool yes; the saga tail **no** (both B runs, one badly) |
| Azure reproduction, 16 shards | 522 / 597 calls/s, pool up to 31 / 51 threads, 99.9% of storage on the pool: FAIL | 2,999 / 2,999 calls/s, pool up to 6 / 5 threads, 0% on the pool: PASS | B passes where A fails | Yes |
| Azure reproduction, 64 shards | 1,199 / 1,044 calls/s, pool up to 70 / 55 threads: FAIL | 2,999 / 3,000 calls/s, pool up to 11 / 6 threads: PASS | B passes where A fails | Yes |
| Azure, real account, 16 shards | 29 / 0 calls/s; 388 / 103 calls failed, 35 / 33 requests given up, pool up to 65 / 92 threads: FAIL | 2,938 / 2,996 calls/s, p99 500 / 50 ms, none failed or given up, log writes 0% on the pool, pool up to 40 / 32: PASS | B passes without `ForceMinWorkerThreads` | Yes |
| Azure, real account, 64 shards | 1 / 0 calls/s; 24 / 124 requests given up, pool up to 133 threads, 4,100 queued: FAIL | 1,862 / 1,699 calls/s: FAIL. In the first 10 s, as 64 shards opened, 55 / 68 requests passed the 5 s deadline and 18 shards' logs stopped accepting appends, so every later call to them failed (43,956 / 47,466). From 20 s on, steady: about 2,050–2,170 calls/s, p99 20–35 ms, nothing given up, pool 37–67 threads, log writes 0% on the pool | B passes without `ForceMinWorkerThreads` | **No**: the opening burst |
| Ship threads' CPU | | | A small fraction of a core in total | Not measured yet |
| Lines touched outside tests; bugs the case table found | | 11 files, +988 / −203 in `src`; the case table found no bug (three of its own expectations were wrong) | For the owner's judgement | — |

**The real-account run,** 2026-12-08: `probe-vm` (Standard_D4as_v7, 4 vCPUs, East US) against the Standard account, managed identity, `MelangeDB.StorageThreads --driver blob --latency-ms 0 --tail-percent 0` (the account's own latency), default pool, replicas on, 60 s a run, A B B A. Each run deleted its container; the VM was deallocated after. With the switch on, the steady state holds at both sizes. At 64 shards, though, the opening does not: the shards' first appends, uploads and replica copies start together, and the driver's own work still runs on the pool (27–30% of storage requests on pool threads, as the SDK opens its connections there). A request that misses the deadline stops that shard's log for good, which is the designed response. Phase 40's storage-threads branch (#363, the driver's work on threads of its own) is aimed at exactly this, so the 64-shard row is likely B plus #363, step 6's unfreeze. That is unmeasured.

**The real-account rerun with #363 (step 6),** 2026-12-08: the same VM, account and settings, on
`phase-40/storage-threads` at 39838c3 (#359–#363 with this phase merged in), so the drivers' own work
runs on their I/O threads. A is `--async-commit false`; B is the default, which a shipped log decides
is async. Each run deleted its container; the account's containers after the run matched those
before. The VM was deallocated after.

| Blob, real account | A (sync, forced) | B (default: async) | Holds |
| --- | --- | --- | --- |
| 16 shards | 15 / 15 calls/s; 153 / 83 calls failed, 39 / 36 requests given up; 54% of storage requests on the pool; pool up to 72 / 94 threads: FAIL | 2,999 / 3,000 calls/s, p50 8 ms, p99 25 / 25 ms, none failed or given up, 0% on the pool, pool up to 20 / 19 threads, replica staleness p99 600 ms: PASS | Yes |
| 64 shards | 19 / 14 calls/s; 166 / 97 calls failed, 35 / 110 given up; 38–39% on the pool; pool up to 80 / 88: FAIL | 3,000 / 2,368 calls/s. The first: p50 6 ms, p99 30 ms, none failed or given up, 0.1% on the pool, pool up to 5 threads, staleness p99 600 ms: PASS. The second: none failed or given up, 0.2% on the pool, but from 10 to 30 s the account's writes slowed (write p99 600 then 1,500 ms) and calls fell to 1,860 then 381/s, call p99 1,500 ms, staleness p99 15 s; from 40 s on 2,990/s, p99 30–50 ms: FAIL on its averages | The opening burst: **yes** (no request given up in either run, where step 5's B gave up 55 / 68 and lost 18 shards). One of two runs still dipped for 20 s mid-run, with the pool idle (12 threads, 0% on it): the account's latency, not the thread pool |

Files did not run: the share (`probe`, 32 GiB) was full, `403 ShareSizeLimitReached` at the first
shard's open in every run, because an earlier real-share run of the cluster tests left 238
directories in it (the tests leave theirs by design). The load tool's run did not start either: from
its built dll its `all` cannot start its `serve` child, which it runs through `dotnet`; it needs
`dotnet run --project`, as LOAD-TESTING.md says. Both are for a second run.

**The second run (Files),** 2026-12-08/09, the same VM at 8f29094, after deleting (the owner's
decision) the 87 directories one earlier real-share test run had left in the share; 151 other
leftover directories stay. The share then held 26.1 GiB of its 32. Settings as above,
`--driver files --files-uri ... --share probe`, the tool's 1 MiB segments. Each run deleted its
directory; the share's directories after matched those before. The VM was deallocated after.

| Files, real share | A (sync, forced) | B (default: async) | Holds |
| --- | --- | --- | --- |
| 16 shards | 6 / 9 calls/s; 379 / 265 calls failed, 76 / 60 requests given up; pool up to 101 / 67 threads: FAIL | 3,000 / 3,000 calls/s, p50 12 ms, p99 125 ms, none failed or given up, pool up to 12 / 9 threads, replica staleness p99 1 s: PASS | Yes |
| 64 shards | 34 / 18 calls/s; 63 / 141 calls failed, 38 / 35 given up; pool up to 107 / 99: FAIL | 2,936 / 2,938 calls/s, p50 25 / 30 ms, p99 400 ms, none failed or given up, pool up to 18 / 12 threads, staleness p99 2 s: PASS | Yes |

(The tool counts storage requests and their threads only on its in-memory share, so the Files runs
show none.) A third Blob run at 64 shards, B: 2,991 calls/s, p99 150 ms, none failed or given up,
0.1% on the pool, pool up to 8 threads: PASS. So Blob's B at 64 shards passed two of three runs, and
the one that did not lost nothing and failed on a 20 s slowdown at the account.

**The load tool on Files**, `all --azure-files ... --azure-share probe --fsync commit
--duration-seconds 120` through `dotnet run --project`, its default shape (200 players; its lock
line counts 4 shards): **PASS**. 3,013 calls/s acked of 3,031, 0 transport errors, 0 disconnects,
1,642 handoffs and none aborted; call-to-delta p50 32 ms, p99 1,155 ms; the share's log writes 286/s,
p50 8 ms, p99 30 ms, none retried or given up. Phase 39's run of the same command on the default pool
failed (70 writes/s, p99 2 s, requests given up).

**One more round (the owner, 2026-12-09), before deciding to publish.**

- **The suites that need Docker,** on the owner's workstation at 798c3f1, Release: Storage.Azure 335 /
  335 with none skipped (Azurite included); the whole Cluster suite 467 / 467 with none skipped, in
  both gateway modes (the default and `GatewayUpstream = PerSession`), which includes every AzureBlob
  variant and the 15 AzureBlob acceptance tests; Aspire.Hosting 45 / 45, both end-to-end tests
  included (the sample on Azurite with a shard node killed under load).
- **The load tool on Files at 16 shards,** `all --azure-files ... --fsync commit --world-blocks 4x4
  --duration-seconds 120` (16 shards on 4 nodes, 200 players, default pool), probe-vm, the same share:
  the tool's verdict is **PASS**, but the game's shape is much worse than at 4 shards. 2,787 calls/s
  acked of 3,034 (26,208 rejected: 21,547 transient, 4,661 rate-limited), 0 transport errors, 0
  disconnects, no node declared dead; call-to-delta p50 522 ms, p99 6,869 ms; 1,169 handoffs and
  **247 aborted**. The share's log writes held up (555/s, p50 9 ms, p99 116 ms, none retried or
  given up), and the pool did not starve; the time is in the handoffs' steps, each a run of share
  round trips: freeze mean 1,250 ms (635 of 1,461 over 1 s), import mean 2,687 ms (111 over 5 s),
  notify mean 201 ms. A shard mid-handoff turns calls away as transient, which is most of the
  rejections. The share's directories after the run matched those before; the VM was deallocated.
  A baseline on the VM's own disk was not usable: its OS disk (25 MB/s) failed the same command
  outright (216 calls/s acked, p99 29 s).

So the drivers' correctness suites pass in full, and the commit path holds on both drivers. What is
left before publishing is the cost of a handoff on Azure Files: seconds a step at 16 shards, where the
game's shape hands players across shard borders all the time.

**Read so far.** The Azure reproduction is decisive both ways, and the 256-caller row shows what the
switch is for on local disk too. Against that, B costs about 0.6 µs a commit under `Interval` on a
single caller, about half a kilobyte a commit under contention, and in the game's shape at 1,600
players a longer handoff tail. Handoffs are not on the async path yet (step 5), so that tail is the
callers around them, and it is the row most worth a second look before deciding.

**Outcome: keep, Azure only (the owner, 2026-12-08).** Only a shipped log's callers take the async
path; a local log keeps today's synchronous path, unchanged. Why:

- On local disk the async path misses three of the gate's bounds: about 0.6 µs more per
  single-caller commit under `Interval` (+10% at 1 row, +19% at 10), about half a kilobyte more per
  contended commit, and a longer handoff tail in the game's shape at 1,600 players. Its one local
  win, 256 pool callers, is not a shape a local server runs into.
- On Azure it is what the phase was for: the reproduction fails without it and passes with it at 16
  and 64 shards, and the real account passes at 16 shards where it failed before.
- The real account at 64 shards failed on its opening burst. With #363 (the drivers' work on
  threads of their own) it no longer does: step 6's rerun gave up no request in either B run at 64
  shards, and one of them passed outright (above).

So the per-process switch is gone. `FileCommitLog.AsyncCommit` decides per log, true when the log
ships to a shard store, and every caller asks the engine whose log it commits to. The one way to put
a log on the other path is `CommitLogOptions.CommitPath`, internal, unbound and not carried into a
shard's options, for tests and the gate tools. The trade this accepts is the one the outcome
described: two commit paths for good, chosen by the log's kind.

## The changes, in order

1. **The log:** `WaitDurableAsync`, the waiter queue, async waiters on the local flusher, the ship
   loop for shipped logs, all behind the switch: off, the log flushes and ships exactly as today.
   Tests 1, with the switch on.
2. **The engine:** extract the locked portion; `InvokeAsync`, `ApplyInternalAsync`,
   `ShipThroughAsync`; deferred snapshot off the caller for shipped logs. Tests 2.
3. **The callers:** `CallAsync`; the socket, HTTP, MCP, `shard-execute`, producers; the delta gate,
   subscribe and resume. `CommitThreadsTests` and its mutation check.
4. **The cost gate.** Run the measurements in [the cost gate](#the-cost-gate) with the switch off
   and on, record them here, and stop for the owner's keep, keep-Azure-only or drop. Steps 1 to 3
   land behind the switch; steps 5 and 6 wait for the answer.
5. **Handoffs and the scheduler** on the async path (decisions 5 and 6), only if the gate
   says keep. **Done for shipped logs only**, as the outcome says (branch `phase-41/handoffs-async`):
   - Each handoff step (freeze, import, release, abort, settle) has an async twin. A node takes
     the twin when the shard's log ships, both on the link and in its reconciler. A local log's
     shard runs the synchronous step, unchanged.
   - Import and release decide and append under the ownership lock, exactly as before, and await
     durability outside it (`MelangeEngine.AppendInternal` / `CompleteInternalAsync`).
   - An async import saves its borrowed sidecar only once the import is durable. While it is in
     flight, truncation's sidecar refresh keeps the last saved sidecar and holds the floor at its
     LSN, so a sidecar never gets ahead of its log.
   - The scheduler's drain is a `ValueTask` loop. On a shipped log a fire awaits
     `CallScheduledAsync`; on a local log every step completes synchronously, so the drain runs
     inline as before.
   - The shipped-log tests run here without Azure: `ShippedClusterStorage` gives the filesystem
     driver's stores a shipper. The acceptance, handoff-recovery, handoff-scheduling,
     seamless-migration, cross-shard and border suites run on it.
6. **Unfreeze the stack:** rebase #359 to #363 onto this, drop "frozen" from their bodies (and the
   stack #364 they cite, which does not exist), run the real-account Files measurement if the gate ran Blob only, then take the shipping
   decision.

## What this unblocks

The frozen phase 40 stack (#359 Azure Files driver, #360 package rename to `MelangeDB.Storage.Azure`,
#361 CLI and load tool on Files, #362 Aspire methods, #363 the storage's own threads), and with it
putting the Azure package back into `ci.yml`'s `PACKABLE` lists and `melange shards push|pull` back
into the tool. Whether that ships as a beta, and in which release, is decision 7.

## Decisions (open)

1. *The shape.* Leaning: an awaitable durable wait (this plan), with dedicated call threads as the
   fallback if the engine split proves larger than planned.
2. *`IShardLogShipper` stays synchronous, called from a ship thread per log.* Leaning: yes for this
   phase. Revisit with an async shipper if a node holds enough shipped shards that their threads
   show up (64 shards is 64 mostly idle threads).
3. *Per-session pipelining* (read the next call while the last one waits for durability). Leaning: no.
   It changes what a session's order means, and phase 41 should change only which thread waits.
   Record it in the idea bin with what it would need.
4. *The deferred snapshot off the reply path on a shipped log.* Leaning: yes. Today an upload of a
   large snapshot is on some caller's reply.
5. *Handoff steps resume on the pool or on the handoff threads.* Leaning: the pool, since each
   continuation is a short reply, and phase 36's stall bound then never sees a waiting step.
   **Done that way:** the steps run on the handoff threads with the scheduler hidden, so the first
   await gives the thread back and the reply resumes on the pool.
6. *The scheduler on a shipped log.* Leaning: await the fire. One drain per shard is bounded, but it
   is one more held thread per shard for no reason. **Done that way**, for shipped logs only.
7. *When the Azure drivers ship.* Leaning: as a beta in the first release that has this phase, after
   measurement 3 passes. Where the plans live is part of it: this file starts `road-to-0.7/`, which
   then needs a README in the shape of `road-to-0.6/README.md`.
8. *Public API.* `MelangeEngine.InvokeAsync`, `MelangeReducerHost.CallAsync` and
   `ICommitLog.WaitDurableAsync` are additions; nothing is removed. Leaning: keep the sync methods
   without deprecation, since startup code and tests use them.

9. *The gate's bounds and outcomes.* Leaning: as [the cost gate](#the-cost-gate) states them (3% on
   single-caller latency, no worse on contention and the game's shape, a pass on Azure where today
   fails), with keep, keep-Azure-only and drop as the three answers, and the owner choosing. The
   switch is internal and is removed whichever way it goes.
   **Decided (the owner, 2026-12-08): keep, Azure only.** The gate ran and the owner chose from its
   numbers; see [the outcome](#gate-results). Shipped logs take the async path, local logs the sync
   one, and the switch became a per-log choice with a test-only override.

## Not in this phase

- An asynchronous reducer body. The body stays synchronous and inside the lock; this phase is about
  the wait after it.
- An async `IShardLogShipper`, or async I/O inside the drivers.
- Pipelined sessions.
- The hub's log on Azure storage.
