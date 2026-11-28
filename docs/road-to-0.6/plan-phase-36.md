# Phase 36: handoffs off the shared thread pool

**Status:** planned and built 2026-11-28; the interleaved re-measure (below) is the owner's to run.
The [0.6 README](README.md#36-handoffs-off-the-shared-thread-pool) has the shape and the settled
decision; this plan records where a saga's time goes today, the design, what could starve or
deadlock on the new threads, and how the result is measured.

## Why

Phase 31's first recorded lead ([plan-phase-31.md](../road-to-0.4/plan-phase-31.md#leads-past-1600-players-for-later-recorded-2026-11-22)).
In the game's shape (16 shards, 5x5 views), a handoff saga's round trips slow with the serve
process's thread-pool queue, not with any work they do:

- each round trip went from about 45 ms at 800 players to about 160 ms at 1,200 (freeze 147 ms,
  import 154 ms, release 181 ms), and the whole saga from 133 ms to 476 ms;
- the pool held a mean of 2,560 queued work items (p99 7,987) at 1,200 players, while the process
  used 12 of 32 cores and no shard's write lock was more than 18% busy;
- on the shared upstream link the mean saga was 95 ms in one 1,200-player run and 476 ms in
  another, and raising the pool's minimum to 256 threads did not help: the pool is busy, not
  starved.

[LOAD-TESTING.md](../LOAD-TESTING.md#where-the-games-shape-breaks-phase-31-2026-11-22) has the
tables. A saga's time is what the gateway holds the player's calls for, so a slow saga becomes held
calls, replayed bursts that trip the per-player rate limit, and players outrunning the border band.

Phase 30 found the same thing for liveness: a heartbeat that waited for the pool arrived seconds
late from a healthy node. It moved the ping onto a dedicated thread on the node
(`ShardNodeRuntime.StartPinger`), answered it on the hub's link reader (`NodeLink.InlineType`), and
made sends a plain lock instead of an async semaphore, so nothing on that path waits for a pool
thread. This phase applies the same rule to the saga's steps.

## Where saga time goes today (read from the code, 2026-11-28)

A completed saga with an origin is three round trips on node links: `handoff-freeze` to the
origin's owner, `handoff-import` to the destination's owner, then `handoff-release` to the origin
(an aborted saga sends `handoff-abort` instead of the release). Each round trip waits for the
shared pool twice: once on the node, once on the hub.

### The node: answering a step

1. The hub's frame arrives on the node's link reader, a dedicated thread doing blocking reads
   (`NodeLink.ReadLoop`, "MelangeDB node link reader").
2. It is not a reply and not the inline ping, so the reader hands it to the pool:
   `Task.Run(() => DispatchAsync(frame, body))`. The work item goes to the pool's global queue,
   behind everything else the process queued. **First wait.**
3. On a pool thread, `DispatchAsync` calls the node's handler (`ShardNodeRuntime.HandleAsync`),
   which runs the step synchronously and returns a completed task:
   - freeze: `RequireShard` (fencing check), then `ShardRuntime.FreezeAndCollect`: the
     application's `IHandoffSet.Collect` under the engine's write lock (`ReadConsistent`), then the
     freeze marker through `MelangeEngine.ApplyInternal` (the write lock, the append, the commit
     observers, the apply, then `WaitDurable` and any deferred snapshot outside the lock);
   - import: `ShardRuntime.Import`: the rows through `ApplyInternal` under the shard's ownership
     lock, then the borrowed-row sidecar written;
   - release: `ShardRuntime.Release`: the deletes through `ApplyInternal` under the ownership lock,
     then unfreeze;
   - abort: `ShardRuntime.Abort`: the abort marker, then unfreeze.
4. The reply is written synchronously on the same thread (`Send`, under the link's send lock).

### The hub: resuming the saga

1. The saga (`HubRuntime.TransferPlayerAsync`) calls `NodeLink.RequestAsync`, which registers a
   `TaskCompletionSource` created with `RunContinuationsAsynchronously`, writes the request
   synchronously, and awaits the source.
2. The reply arrives on the hub's link reader for that node, which calls `TrySetResult`. Because of
   `RunContinuationsAsynchronously` (and `ConfigureAwait(false)`), the awaiting continuation is
   queued to the pool. **Second wait.**
3. On a pool thread, `RequestAsync` returns and the saga continues inline: it records the step's
   duration (`ClusterMetrics.HandoffFreeze`, `HandoffImport`, `HandoffRelease`, which include both
   waits), then sends the next request. After the import it notifies the transfer listeners and the
   gateway observers synchronously (`NotifyTransferred`); after the release it records
   `melange.handoff.duration` and `ClusterMetrics.HandoffSaga`, and the `finally` block notifies
   `OnClosed`.

So a completed saga waits in the pool's queue six times, and a first-entry saga (no origin) twice.
At 1,200 players each wait was tens of milliseconds.

**Before the saga's clock starts** there are two more pool waits, outside `melange.handoff.duration`
and the gateway's hold: the hub dispatches the node's `handoff-request` notification with
`Task.Run`, and `HandleHandoffRequest` starts the saga with another `Task.Run`.

## Design

- **`HandoffScheduler`**, a `TaskScheduler` over a few dedicated background threads ("MelangeDB
  handoff #"), owned by each runtime: one on the hub, one on each shard node. Created with the
  runtime, disposed with it.
- **Size, from the core count, not a setting** (settled): `ProcessorCount / 8`, at least 2 and at
  most 8. That is 4 on the load test's 32-thread machine. A step is a lock hold and an append,
  about a millisecond of work, and phase 31's busiest run was about 85 handoffs a second (three
  steps each), so one thread is busy a fraction of the time. The minimum of 2 keeps one slow step (a
  deferred snapshot runs on the thread whose append triggered it) from holding up the others.
- **The node** answers `handoff-freeze`, `handoff-import`, `handoff-release` and `handoff-abort` on
  its scheduler. `NodeLink` gains `DedicatedTypes` and `DedicatedScheduler`; the reader queues
  frames of those types to the scheduler instead of `Task.Run`. The handler runs and the reply is
  written on the handoff thread. `handoff-abort` is included because it is the same kind of step,
  and an aborted saga's held calls wait for it.
- **The hub** resumes the saga on its scheduler. `RequestAsync` gains `resumeOn`: when given, the
  wait for the reply goes through a continuation scheduled on the handoff threads, so the reader's
  `TrySetResult` queues straight to them, and the saga then runs inline on that thread until its
  next request. A boundary-triggered saga starts on the scheduler instead of `Task.Run`. The public
  `TransferPlayerAsync` returns to its caller on the pool (`ConfigureAwaitOptions.ForceYielding`),
  so an application's continuation never runs on a handoff thread.
- **The ambient scheduler is hidden** (`TaskCreationOptions.HideScheduler`) in everything the
  scheduler runs. This is required, not tidy: an `await` that completes while a non-default
  scheduler is current is not run inline but queued to the pool, which would put the second wait
  back. It also keeps code a step reaches (`Task.Factory.StartNew`, `ContinueWith` without a
  scheduler) from landing on the handoff threads by accident.
- **A stall bound.** If every handoff thread has been inside one step for over 2 s while work is
  queued, the queued work moves to the shared pool and the scheduler logs EventId 1773 once for
  that stall. It is checked on every enqueue and by a timer every second. A healthy step is
  milliseconds and the hub gives up on a request after 15 s, so 2 s means something is wedged (the
  write lock, the disk, an application callback), and the fallback is today's path, so the
  scheduler can never hold work indefinitely.
- **Everything else stays where it is:** every other request type on the link, the hub's dispatch
  of `handoff-request` (before the saga's clock starts; the next candidate if a measurement shows
  trigger-to-start time, which nothing measures today), the reconciler's queries, border and
  replication traffic.

## What could starve or deadlock on the handoff threads

- **Sync-over-async.** The node's four steps are synchronous end to end and block on no task.
  `WaitDurable` returns at once under `FsyncPolicy.Interval`; under `OnCommit` the waiting threads
  run the flush themselves (a `Monitor.Wait` on a flusher that is a running thread). MelangeLog's
  page flush waits on its own dedicated flusher thread. So no step waits for a pool work item. The
  FASTER engine's paging path, which phase 33 removes, was not traced. On the hub, the saga never
  blocks on a task; it awaits. Its synchronous waits are the link's send lock (held only by
  running threads; a write that cannot drain in 15 s kills the link) and the membership store in
  `ResolveShard` (the Postgres store does synchronous Npgsql I/O, as it does today on a pool
  thread).
- **Locks held across awaits.** C# forbids `await` inside `lock`, and every lock a step takes (the
  shard's handoff and ownership locks, the engine's write lock, the membership lock) is a monitor
  held only for synchronous work. The saga holds none across its awaits. The gateway's attachment
  lock is a `SemaphoreSlim` held across a connect, but the saga never takes it:
  `OnDestinationAuthoritative` takes only the connection's state monitor and starts the swap with
  `Task.Run`.
- **The write lock.** A step waits for it like a reducer does, behind threads that are running.
  Nothing that holds it waits for a handoff thread: fan-out under the lock wakes send loops through
  the pool without waiting for them. Phase 31 measured the busiest shard's lock at most 18% busy in
  the game's shape.
- **Handlers that await other link requests.** None of the four node steps sends a link request. The
  hub's saga awaits node replies, which the link's own reader thread completes; the reader only
  enqueues to the scheduler and never waits on it, so there is no cycle. The reconciler's
  `handoff-query` path (node to hub to node) stays on the pool and never runs on these threads.
- **Inlining.** The scheduler runs a task inline only on its own threads, and never one already
  queued. Each step's inline chain ends at the saga's next request, so the stack does not grow.
- **Application code on the threads.** `IHandoffSet.Collect` (node, freeze), and
  `IShardTransferListener.OnTransferred` and the gateway's observers (hub) run on handoff threads,
  as they ran on pool threads before. One that blocks takes a thread; the stall bound keeps it
  from taking the scheduler.
- **Timeouts.** `RequestAsync`'s timeout is a `CancelAfter` timer on a token linked to the caller's,
  whose callback fails the request from the timer's thread, not a handoff thread. The saga then
  resumes on the scheduler, or on the pool if the scheduler is stalled. A test blocks a step and
  checks that the timeout still ends the saga.
- **Shutdown.** `Dispose` lets each thread finish its current step and exit, moves queued work to
  the pool, and sends anything queued later to the pool, so no continuation is stranded and an
  in-flight saga still ends (its links are closed, so its requests fail).

## Test plan

In `tests/MelangeDB.Cluster.Tests`:

- **`HandoffSchedulerTests`** (the scheduler alone): work runs on its own threads, never on pool
  threads, with the default scheduler current; an awaited reply resumes on a handoff thread; with
  every thread held past the stall bound, queued work moves to the pool and EventId 1773 is logged
  once; after `Dispose` the threads exit and work queued later still runs; the size follows the
  core count.
- **`HandoffSchedulingTests`** (a hub and two shard nodes, in a collection that runs alone,
  because it saturates the process's pool):
  - **The saga does not wait for a saturated pool.** Queue more blocking work items than the pool
    has threads, so its queue only drains at the pool's thread-injection rate, then transfer a
    player and wait, without awaiting, for the saga to close. It must finish within a few seconds.
    On the pool, each of its six waits sits behind the backlog, about half a second for every
    queued blocker past the pool's size.
  - **A blocked step still times out.** A node test hook blocks the freeze; the saga's request
    timeout (lowered for the test) fires, the saga aborts, and a second transfer for another
    player completes on the remaining thread meanwhile.
  - **Shutdown** stops a node's handoff threads.
- **The mutation check:** route the four step types back to `Task.Run` and drop `resumeOn`, and the
  saturation test must fail; then restore.
- The existing handoff, walk, drain and failover tests stay green, then the full solution.

## Measurement (the owner runs it)

Interleaved A/B of the game's shape, as in phase 31: A is `main`, B is this branch. Server GC is the
tool's default. Run nothing else on the machine, and let closed sockets drain between runs (phase 31
waited for `TIME_WAIT` to fall to a few hundred).

```powershell
# Build each arm once into its own directory.
git worktree add ..\melange-a main
dotnet build ..\melange-a\tools\MelangeDB.LoadTest -c Release -o C:\lt\a
dotnet build tools\MelangeDB.LoadTest -c Release -o C:\lt\b     # on phase-36/handoff-scheduler

function Wait-Ports { while ((Get-NetTCPConnection -State TimeWait -ErrorAction SilentlyContinue).Count -gt 500) { Start-Sleep 10 } }
$shape = '--nodes','4','--world-blocks','4x4','--block-chunks','8x8','--aoi','2'

# 1,200 players: A B B A
foreach ($arm in 'a','b','b','a') {
  Wait-Ports
  $run = "p36-1200-$arm-$(Get-Date -Format HHmmss)"
  & "C:\lt\$arm\MelangeDB.LoadTest.exe" all --players 1200 @shape --out "$run.csv" | Tee-Object -FilePath "$run.txt"
}

# 1,600 players: A B B A
foreach ($arm in 'a','b','b','a') {
  Wait-Ports
  $run = "p36-1600-$arm-$(Get-Date -Format HHmmss)"
  & "C:\lt\$arm\MelangeDB.LoadTest.exe" all --players 1600 @shape --out "$run.csv" | Tee-Object -FilePath "$run.txt"
}
```

Run the apphost (`MelangeDB.LoadTest.exe`), not `dotnet MelangeDB.LoadTest.dll`: `all` re-launches
its own executable as the serve process.

**What to compare,** per run, from the driver's summary:

| Number | Where in the summary | What B should show |
| --- | --- | --- |
| Saga time | `Handoff steps:` `saga` mean, `>1000`, max | Flat between runs and close to the 800-player figure (133 ms), not following the pool queue |
| Each round trip | `freeze`, `import`, `release` means | About the 800-player 40–49 ms or less |
| Pool depth | `Thread pool:` queued work items mean, p99 | Unchanged or lower; the point is that saga time stops tracking it |
| Gateway hold | `gateway_hold` mean, `>5000`; `held_calls` mean | Lower than A |
| Rate-limit rejections | `Rejected calls:` `rate_limited` | Lower than A |
| Delivery and tail | `Delta traffic` rows/s; `Call-to-delta` p50 / p99 | No worse than A |
| CPU on the new threads | `Server CPU:` by thread, `MelangeDB handoff #` | A small fraction of a core |
| Result | `LOADTEST RESULT=` | Pass, zero resync errors |

The "done when" test: across the four B runs at each size, saga mean should not rise with the
pool's mean queue the way A's does. Record the numbers beside phase 31's in LOAD-TESTING.md.

## Decisions

1. *Scheduler size.* Settled (README): a small fixed pool from the core count, not a setting:
   `ProcessorCount / 8`, from 2 to 8.
2. *`handoff-abort` on the dedicated threads too.* Taken here: it is the saga's compensation step,
   the same shape as the release, and an aborted saga's held calls wait on it.
3. *The hub's `handoff-request` dispatch.* Left on the pool: it is before the saga's clock starts
   and is not measured. The saga it starts begins on the handoff threads.
4. *The stall bound.* 2 s, a constant, not a setting, for the same reason as decision 1.

## Built (2026-11-28)

As designed above: `HandoffScheduler`, `NodeLink.DedicatedTypes` / `DedicatedScheduler` and
`RequestAsync`'s `resumeOn`, the node's four step types, and the hub's saga. No setting; EventId
1773 for a stall.

- **The saturation test catches the problem.** With more than 128 blocking items queued past the
  pool's size, the whole test, cluster start included, takes under half a second. Routed back to
  the pool, the saga had not passed its freeze after 5 s, with about 170 items still queued. Reverting either half alone fails it the same way:
  the node's dispatch (the hub still resuming on its threads), or the hub's resume (the node still
  answering on its threads). So does dropping `HideScheduler` from the resume, which also fails the
  scheduler's own test of a resumed caller.
- **A blocked step still times out.** With the origin's freeze held, a saga with a 1 s request
  timeout aborts in about a second, another player's transfer completes meanwhile on the origin's
  second thread, and the late freeze is aborted by the origin's reconciler.
- The cluster tests pass (205).

## Measured (2026-11-28)

Done: across the B runs, saga time no longer rises with the pool's queue. The full table is in
[LOAD-TESTING.md](../LOAD-TESTING.md#handoffs-off-the-shared-thread-pool-phase-36-2026-11-28).
In the order A B B A at each size:

- **1,200 players:** saga mean 262 and 198 ms (A) against 60 and 78 ms (B). Sagas over a second:
  359 and 18 against none. The pool's mean queue was 1,655–2,048 in both arms.
- **1,600 players:** saga mean 269 and 282 ms against 96 and 68 ms. The gateway's mean hold was
  521 ms and 3.6 s against 206 and 294 ms. Rate-limited calls were 6,093 and 260,896 against
  1,319 and 1,567. One A run failed, and both B runs passed.
- **Each round trip** (freeze, import, release) averaged 10–45 ms in B against 54–108 ms in A.

The handoff threads used about 0.1 of a core.
