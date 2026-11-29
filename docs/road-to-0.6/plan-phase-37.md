# Phase 37: smooth motion, conflation and an interpolation buffer

**Status:** built 2026-11-28 ([below](#built-2026-11-28)); the measurement is the owner's to run. The decisions are the README's
([37](README.md#37-smooth-motion)), all settled on 2026-11-28 when the owner took every leaning.
This plan says where each one lands in the code, what it costs, and how it is tested and measured.

The phase has two halves that ship together. The server **conflates**: for a table that opts in, a
subscriber's pending updates to one row merge into one before they are sent. The clients **buffer**:
a delay line over row deltas that hands the game the two states around its render time, so the
fewer, coalesced updates conflation sends can be smoothed over. Phase 31 recorded conflation as its
step 3 and as a lead past 1,600 players; phase 36 fixed the handoff wall first, which is what makes
delivery measurable as the limit (README, [Ordering](README.md#ordering)).

## The settled decisions, restated as constraints

1. **Opt-in per table, as a schema attribute.** The manifest and the generated bindings say which
   tables conflate.
2. **What a conflated frame guarantees.** Every row in it shows its state as of the frame's LSN. Ops
   compose the way a client cache already composes them. Transactions are no longer one frame each
   *for that table*; tables that do not opt in keep per-transaction frames, unchanged.
3. **A reducer's own result is never conflated away.**
4. **No new frame type and no protocol version bump.** A conflated frame is an ordinary
   `TransactionUpdate` with fewer ops. Phase 35 found a hard reason to keep this: the gateway's
   upstream offers only its own protocol version (`UpstreamSession`), so the first release that
   raises `ProtocolVersion` breaks hub-first rolling upgrades
   ([plan-phase-35.md](plan-phase-35.md)).

The stop condition was a design that needed a flag on the wire (decision 4), could not keep the LSN
guarantee (decision 2), or had the gateway decode relayed frames per client (undoing phase 31's
gateway fix). The design below needs none of those, so the phase is built.

## Where merging happens, and why there

### On one node: the connection's delta queue, at enqueue, under the write lock

Every delta a connection receives passes through `MelangeSocketConnection.QueueDelta`, called by
the fan-out under the engine's write lock, in LSN order. The frame waits in the connection's
`_delta` queue until the send loop takes it (`TryDequeueNext`), waits for the record's durability,
encodes it and writes it. That wait is the only place a subscriber has *pending* updates, so it is
where they merge.

The alternatives were worse:

- **In the fan-out, per subscription group.** A group's members share one op list, but they do not
  share a backlog: one member's socket is idle while another's is two seconds behind. Merging is a
  property of one connection's queue, not of the query.
- **In the send loop, at dequeue, off the lock.** Cheaper under the lock, but the backpressure
  ledger is credited at enqueue with the full length of every frame, so a slow client still runs
  into `Subscriptions:MaxBufferedBytes` exactly as fast as without conflation, and still holds every
  frame in memory. Conflation's best effect for a slow client is that its queue stops growing,
  which only an enqueue-time merge gives.
- **In a timed window** (send a conflated table at most every N ms). It would add that latency to
  every frame queued behind it, including non-conflated tables and the caller's own commits, and it
  would be a setting. Not built; see [Not built](#not-built).

### The send window

**The send window is the time a connection's newest queued delta waits before its send loop takes
it.** No timer opens or closes it. A connection that keeps up takes each frame within a pool
dispatch and the durability wait, so it merges little; a connection whose socket (or, in a cluster,
whose mux session's credit) is backed up has a long window and merges a lot. That is the intended
shape: the client that is behind receives the newest state rather than every intermediate one, and
the client that keeps up is unchanged.

Concretely, the connection keeps one reference, `_openDelta`, to the newest queued entry while it
can still absorb commits. A queued entry is a `PendingDelta` as today; the open one also carries a
`ConflatedDelta`, the merge state, with its own small lock:

- **Enqueue (under the write lock).** If `_openDelta` exists and its send loop has not taken it,
  the new commit's frame merges into it, and the entry's LSN becomes the new commit's. Otherwise
  the frame is queued as a new entry, which is open if the rules below allow.
- **Take (the send loop).** Under the entry's lock, the send loop marks it taken, builds the frame
  and reads its length. A taken entry absorbs nothing more; the next commit starts a new one.

The entry lock is held for a few field writes on the send side and for one merge on the enqueue
side, never across I/O. Only connections that have a conflated subscription ever allocate the merge
state; a deployment with no conflated table runs exactly the code it runs today.

### Which frames may merge

An entry stays open only while merging cannot change what a non-conflated table or the caller sees:

| A new commit's frame for this connection | What happens |
| --- | --- |
| Only conflated subscriptions' ops | Merges into the open entry, or opens a new one |
| Ops for a non-conflated subscription too | **Closes** the open entry without merging and is queued as it is: a frame that carries a non-conflated table's ops carries exactly that commit's ops at that commit's LSN, byte for byte as before |
| The caller's own commit (decision 3) | Closes the open entry without merging, and goes out as its own closed frame at its own LSN, with its ops exactly as computed |
| A re-scope diff (LSN 0) | Closes the open entry; the diff is queued as its own frame, as today |

Every change to the connection's subscription set also closes the open entry: a subscribe (initial
set registration, on or off the lock), an unsubscribe, a resume, and a backpressure drop (which
discards it with the queue). That keeps one invariant simple: **inside one entry a subscription id
names one registration**, so ops are merged per subscription id, and an entry's LSN never crosses
a registration's anchor. Without it, an unsubscribe followed by a subscribe under the same id
would compose the old registration's ops with the new one's, and stamp them with an LSN above the
new anchor, where the client would apply them.

### How ops compose

Per subscription, per row key, in the order keys first appear. The server computes each op from
that subscriber's own visibility, so the first op says whether the client held the row before the
entry (an update or delete: yes; an insert: no), and the last op says whether and how it holds it
after:

| Before (first op) | After (last op) | Sent |
| --- | --- | --- |
| absent (insert) | present (insert or update) | **insert**, with the last op's row and mask |
| present (update or delete) | present (update or insert) | **update**, with the last op's row and mask |
| present (update or delete) | absent (delete) | **delete** |
| absent (insert) | absent (delete) | **nothing** |

So insert then update is an insert, update then update is the last update, update then delete is a
delete, insert then delete is nothing, and delete then insert is an update. Every insert and update
carries the whole visible row (and its column mask), never a difference, so the last op's row is the
row's state. A client applying the composed ops reaches the same cache it would have reached
applying every op, with C7.3's `Inconsistencies` still zero.

### The LSN guarantee

An entry holds a run of consecutive commits *for this connection*: every commit that produced ops
for it between the entry opening and closing merged into it, because the entry is the queue's tail
and only the tail is open. So for a row in the frame, nothing changed it (visibly to this
subscriber) between the last commit that touched it and the entry's LSN, and its composed state is
its state as of the frame's LSN. That is decision 2's guarantee, exactly.

The resume cursor (C10.1) still advances on whole frames: a client that acked a conflated frame's
LSN has the state of every commit at or below it, and a resume replays from the next LSN. The
anchor test (C6.3) still holds: a subscription's ops in an entry come only from commits after its
registration, and registration closes the open entry, so a frame carrying them has an LSN above the
anchor. The epoch and the cursor are untouched. Resume's replay from the log is not conflated: it
queues closed frames (`EnqueueMeasured`), as today. Conflating a long replay is possible later and
is listed under [Not built](#not-built).

The durability gate is unchanged: the send loop takes the entry, then waits for its (final) LSN to
be durable before encoding it.

### A reducer's own result (decision 3)

`ReducerResult` rides the calls lane and is never queued with deltas, so a client always learns its
call committed and at which LSN. Decision 3 asks for more than that, and the design gives it: the
caller's own commit is never merged, either way. Its frame closes the open entry ahead of it and is
queued closed, so the client receives a frame at exactly the call's LSN, carrying exactly that
commit's ops, as for a table that does not conflate. None of the caller's ops can compose away (an
insert by someone else, then the caller's delete of the same row, is not reduced to nothing).

"The caller" is the commit's `Caller` identity against the connection's identity. That is the
right test in a cluster too: a shard node's upstream session for a player carries the player's
asserted identity, and so does the commit the player's reducer made there. A player with two
connections sees its own commits unmerged on both.

### Shared encode-once segments and the backpressure ledger

- **Encode-once segments survive where nothing merges.** An entry keeps each subscription's
  `SubscriptionUpdate` as the fan-out built it, shared `EncodedOps` included, until a later commit
  brings ops for the same subscription. Only that subscription's update is then rebuilt as a
  composed op list, and the send loop encodes it, off the lock, for this connection alone. A
  non-conflated subscription's update in a merged frame keeps its shared segment. A connection that
  keeps up never merges and keeps phase 31's sharing whole.
- **The ledger stays exact and under the lock.** An entry's length is maintained incrementally as
  ops compose: the serializer measures one op and the frame and update headers, so the entry's
  length is exactly what it will encode to (a test checks it against `Measure`). A merge credits
  the ledger by the difference, which may be negative (insert then delete), under the write lock,
  and the drop-and-resync verdict is taken there, as now. The send loop debits exactly what the
  entry was credited, read under the entry's lock as it takes it. A backpressure drop discards the
  open entry with the queue.

### In a cluster: on the shard node (and the hub), never at the gateway

The gateway relays upstream frames without decoding them, over one shared mux link per gateway and
node, and phase 31 found that the gateway decoding every relayed row was the wall. Merging per client
at the gateway would mean decoding every relayed frame again. It does not need to:

- A player's shard attachment is an ordinary `MelangeSocketConnection` on the shard node, on a
  virtual socket over the mux link. The gateway awaits its write to the client before reading the
  next frame from that session, and the mux grants a session credit only as its reader consumes, so
  a slow client backs up into **its own session's queue on the node**, exactly as a slow socket
  does on one node. Merging there is the single-node mechanism, unchanged.
- The hub attachment is the same: `Global` and `Replicated` tables conflate on the hub.
- The gateway, the mux link and the node link are not changed at all.

A gateway swap re-issues the client's shard subscriptions on the destination node, a fresh
connection with its own queue; the muted origin's queued entries are dropped by the gateway as
they are today.

## The attribute, the manifest and the bindings

- **`[Table(Public = true, Conflate = true)]`**, a property on `TableAttribute` like `KeepKeys`.
  Default false. Its XML doc says what decision 2 says, in user terms.
- **`TableSchema.Conflate`**, set by the generated registration and by a `conflate:` constructor
  parameter for the reflection path.
- **Analyzer diagnostic `MELANGE0033` (warning): "Conflate on a table no client can subscribe
  to."** Conflation changes only what subscribers receive, so on a table that is not `Public`
  (including a `Scheduled` table, which is always private, and an archive table, which cannot be
  public) it does nothing. A warning, not an error: it is harmless, and an error would make a
  table's visibility change a two-step edit. The generator drops the flag on such a table.
- **The manifest** gains `"conflate": true` on a conflated table, after `"type"`. It is omitted when
  false, so every existing manifest, schema hash and committed corpus manifest stays byte-identical,
  and a parser that predates it ignores it (C2.4's spirit for the manifest).
- **C# client bindings:** each table handle gets `public bool Conflated` (a constant from the
  manifest), and its row codec class a `public const bool Conflated`. **TypeScript bindings:** the
  table's codec gets `conflated: true` when set (so `TableCodec` gains an optional
  `readonly conflated?: boolean`).
- **The load tool** gets `--conflate-positions`, which marks `PlayerPos` conflated for the run. It
  is a tool switch over an internal registration hook, not a product setting: decision 1 says the
  schema decides, and an A/B needs the same build both ways.

No configuration item is added. Conflation is a schema property; there is no knob for the window.

## The conformance contract

`CLIENT-CONFORMANCE.md` changes in three places:

- **C7.1** becomes: one `TransactionUpdate` is one commit, *except* for subscriptions on a conflated
  table, which C7.4 covers.
- **C7.4 (new) — A conflated table's frames compose commits.** For a table the manifest marks
  `conflate`, one `TransactionUpdate` may carry the net effect of several commits for that table's
  subscriptions, composed per row (the table above), and its LSN is the last of them. Every row in
  it shows its state as of the frame's LSN. Apply it exactly as any other frame: whole, in order,
  advancing the cursor to its LSN. A client needs no change to be correct; what it must not do is
  assume one frame per commit, or count frames as commits, for such a table. The caller's own
  commits are never merged: a call's own frame arrives at the call's LSN with that commit's ops.
  Tables without `conflate` keep one frame per commit, byte for byte. *Fails if:* a client derives
  motion speed or a commit count from frames per second, or waits for a frame at an LSN other than
  its own call's (a commit merged into a later frame never has its own).
- **C7.5 (new) — The interpolation buffer** is what the clients ship for this; it is optional for a
  third-party client, and the live suite's `interpolation-buffer` scenario holds the two shipped
  clients to the semantics below.

**The corpus** gains a session, `conflation`, recorded against a conformance-module table declared
`Conflate = true` (`Mover`): with the recording connection's delta lane held (an internal transport
seam the recorder uses, so the merge is deterministic), commits insert-then-update one row,
update-then-update another, update-then-delete a third and insert-then-delete a fourth, then the
lane is released and the one merged frame is recorded; then a commit by the recording connection's
own identity, which arrives unmerged. A decoder needs nothing new to decode it, and the existing
sessions are unchanged byte for byte.

**The live suite** gains two scenarios: `conflation` (the client's cache after a merged frame
equals the server's state, with the right events and no inconsistency) and `interpolation-buffer`
(the buffer's delay and two-state answer, on a clock the adapter controls). The adapter protocol
gains `bufferCreate`, `bufferClock` and `bufferSample` for the second.

## The interpolation buffer

The idea-bin entry's narrower version: a delay line over a row's states with a known depth. It
records each state as it arrives, with the local time it arrived, and answers "which two states
bracket my render time", where render time is now minus the delay. It does not interpolate. The
curve, what to do across a gap (hold, extrapolate, snap), the snap threshold and which columns are
interpolatable are the caller's.

**The answer, `TrySample(key)`**, at render time `t = now - delay`:

- the row's **from** state is its newest state at or before `t`, and its **to** state is the next
  one after `t`: the pair to interpolate between, with `fraction` = (t − from.time) / (to.time −
  from.time) in [0, 1);
- if nothing newer than `from` has arrived (a gap longer than the delay), the pair is the two most
  recent states, so `fraction` is above 1: the caller extrapolates, holds or snaps;
- with one state, `from` and `to` are the same state and `fraction` is 0;
- no answer when the row has no state at or before `t` (it appeared less than a delay ago) or was
  deleted at or before `t`. A delete is a state too: before render time reaches it, the row is
  still shown.

States older than the one before `from` are pruned as time passes, so a row holds about a delay's
worth of states, plus a fixed cap per row against a caller that never samples.

**C#** (`MelangeDB.Client`):

```csharp
var buffer = new InterpolationBuffer<Identity, PlayerPos>(TimeSpan.FromMilliseconds(100));
using var feed = buffer.FeedFrom(conn.Db.PlayerPos.Cache, static p => p.PlayerId);
// each frame:
if (buffer.TrySample(id, out var s))
    Draw(Lerp(s.From.Row.X, s.To.Row.X, Math.Clamp(s.Fraction, 0, 1)));
```

`InterpolationBuffer<TKey, TRow>(TimeSpan delay, TimeProvider? time = null, int maxStatesPerRow =
32)`: `Push(key, row)`, `Remove(key)`, `TrySample(key, out InterpolationSample<TRow>)` (and an
overload with an explicit render time), `Delay`, `Now`, `Count`, `Clear()`. `FeedFrom` attaches it
to a typed `ClientCache<TRow>` or an untyped `MelangeSubscription` and returns an `IDisposable` that
detaches. `InterpolationSample<TRow>` carries `From` and `To` (each a row and the time it arrived),
`RenderTime` and `Fraction`. Thread-safe: events fire on the receive loop or `FrameTick`, sampling
runs on the game's thread. Times come from the `TimeProvider`, monotonic.

**TypeScript** (`@melangedb/client`):

```ts
const buffer = new InterpolationBuffer<string, PlayerPos>({ delayMs: 100 });
const stop = buffer.feedFrom(conn.db.PlayerPos.cache, (p) => p.PlayerId.toString());
const s = buffer.sample(id); // { from: { row, at }, to: { row, at }, renderTime, fraction } | undefined
```

`new InterpolationBuffer<K, R>({ delayMs, now?, maxStatesPerRow? })`, where `now` defaults to
`performance.now()`: `push`, `remove`, `sample(key, renderTime?)`, `delayMs`, `size`, `clear()`,
`feedFrom(cache | subscription, keyOf)` returning an unsubscribe function.

## The changes, in order

1. **Schema surface.** `TableAttribute.Conflate`; `TableSchema.Conflate`; the model extractor,
   server emitter and registration; `MELANGE0033` with its release-tracking row; the manifest field;
   the manifest parser; the C# and TypeScript client emitters.
2. **Protocol helpers.** `MessagePackFrameSerializer` measures one op and the frame and update
   headers, for the incremental ledger; `SubscriptionUpdate` gains an internal `Conflated` flag the
   fan-out sets (never on the wire).
3. **The fan-out** marks each conflated subscription's update and hands the sink the commit's
   caller (`IDeltaSink.EnqueueCommitQuietly(frame, caller)`, defaulting to today's quiet enqueue).
4. **The connection**: `ConflatedDelta` (merge state, composition, exact length), the open-entry
   rules above, the take in `TryDequeueNext`, the closes on registration changes, and a
   `melange.subscription.conflated_rows` counter of ops composed away, by table. An internal
   delta-lane hold for tests and the corpus recorder.
5. **The clients' buffers** and their unit tests.
6. **Conformance**: the `Mover` table and reducers, the corpus session, the two scenarios, the
   adapter ops in both adapters, the contract text.
7. **The load tool's switch**, then the docs.

## Test plan

In `tests/MelangeDB.Transport.Tests` (one node, real sockets, the delta-lane hold making merges
deterministic):

- **Composition:** insert+update, update+update, update+delete, insert+delete, delete+insert, and a
  longer run, each read back as the one composed op, through a raw socket so the frame itself is
  checked, and through `MelangeClient` so the cache ends at the server's state with zero
  `Inconsistencies`.
- **The LSN guarantee:** a merged frame's LSN is the last merged commit's; every row in it equals
  the row as of that LSN (read from the engine); the client's cursor advances to it.
- **The caller's own result:** with the lane held, the caller's own update+delete of one row arrive
  as two frames at the calls' own LSNs, and an open entry ahead of it is closed, not merged.
- **Non-conflated tables unchanged:** with the lane held, a non-conflated table's commits arrive one
  frame per commit with their own LSNs; a commit touching both closes the entry; and with no
  conflated subscription the bytes are identical to a build without the feature (the committed
  corpus still passing is the wider check).
- **Registration closes the entry:** unsubscribe and resubscribe under the same id with the lane
  held; the old registration's ops never apply to the new cache.
- **Backpressure:** a merge credits the ledger by the difference (the entry's length matches
  `Measure` of the built frame); a slow client on a conflated table stays under
  `MaxBufferedBytes` where the same commits on a non-conflated table trip `overflow_resync`; and
  drop-and-resync with an open entry still converges.
- **Shared segments:** a group's shared `EncodedOps` is kept for a member whose entry did not merge
  that subscription, and the merged member's frame decodes to the composed ops.

In `tests/MelangeDB.Cluster.Tests`: a client through the gateway on a conflated partitioned table,
its shard attachment's lane held on the node; the merged frame reaches the client through the
gateway undecoded, and the cache converges.

In `tests/MelangeDB.CodeGen.Tests`: `Conflate` reaches the registration and the manifest;
`MELANGE0033` on a private and a scheduled table, none on a public one; the manifest omits the
field when false; both client emitters carry it.

Client buffers: C# unit tests on a fake `TimeProvider` and TypeScript unit tests on an injected
clock for the bracket, the gap (fraction above 1), one state, the delay hiding a new row, a delete
ahead of and behind render time, pruning, the cap, and feeding from a cache. Both clients run the
two new live scenarios through their adapters.

**Mutation checks** (on file copies, restored after): disable composition (append ops instead), and
the composition tests must fail; drop the caller rule, and the caller test must fail; let a
non-conflated update merge, and the non-conflated test must fail; skip the close on registration,
and the re-registration test must fail.

Then: the affected test projects, the TypeScript tests, the compatibility suite
(`dotnet run --project tools/MelangeDB.Compat -c Release`), and `dotnet test MelangeDB.slnx`.

## Measurement (the owner runs it)

Interleaved A/B of the game's shape (LOAD-TESTING.md, phases 31 and 36): A is the build without the
switch, B the **same build** with `--conflate-positions`. Order A B B A at each size. Run nothing
else on the machine and let closed sockets drain between runs.

```powershell
dotnet build tools\MelangeDB.LoadTest -c Release -o C:\lt\p37     # on phase-37/smooth-motion

function Wait-Ports { while ((Get-NetTCPConnection -State TimeWait -ErrorAction SilentlyContinue).Count -gt 500) { Start-Sleep 10 } }
$shape = '--nodes','4','--world-blocks','4x4','--block-chunks','8x8','--aoi','2'

foreach ($players in 1200, 1600) {
  foreach ($arm in 'a','b','b','a') {
    Wait-Ports
    $switch = if ($arm -eq 'b') { @('--conflate-positions') } else { @() }
    $run = "p37-$players-$arm-$(Get-Date -Format HHmmss)"
    & C:\lt\p37\MelangeDB.LoadTest.exe all --players $players @shape @switch --out "$run.csv" | Tee-Object -FilePath "$run.txt"
  }
}
```

Run the apphost, not `dotnet MelangeDB.LoadTest.dll`: `all` re-launches its own executable as the
serve process, and passes the switch through.

**What to compare,** per run, from the driver's summary:

| Number | Where in the summary | What B should show |
| --- | --- | --- |
| Delivered rows per viewer | `Delta traffic:` rows/client/s, and rows/s aggregate | Lower than A: the done-when number |
| Rows composed away | `Conflation:` rows/s and rows/client/s; `conflated_rows_per_s=` in the result line | Zero in A; in B, about the gap between A's and B's delivered rows |
| Call-to-delta | `Call-to-delta` p50 / p99 | No worse than A (it reads the caller's own row, which is never merged) |
| Rejections | `Rejected calls:` by code | No higher than A |
| Resyncs | resync errors, `overflow_resync` | No higher than A; fewer if A's slow clients tripped backpressure |
| CPU | `Server CPU:` process cores, GC pause share | Within noise of A; merging is under the lock only for clients that are behind |
| Result | `LOADTEST RESULT=` | Pass |

"At the same visual result" is what the guarantee gives: a viewer holds each row's latest state at
every frame either way, and B's buffer has the same states to bracket, minus intermediate ones it
would have skipped anyway. If B delivers no fewer rows, the clients were keeping up and the window
was short; that is recorded as such (the README's ordering paragraph), not tuned away.

## Not built

- **A timed send window** (`Subscriptions:ConflationWindowMs`): holding a conflated table's frames
  for a minimum time to cap a viewer's update rate. It adds latency to everything queued behind it
  and is a setting. *Trigger:* the A/B showing merges are rare because clients keep up, while the
  owner still wants a rate cap per viewer.
- **Conflating resume replay.** A long gap's replay is queued as closed frames. *Trigger:* resume
  replay time showing up for position-heavy subscriptions.
- **Per-column conflation, or conflation per subscription.** The decision is per table.

## Decisions

The four settled ones are above. Taken here, within them:

1. *Where.* The connection's queue, at enqueue, on whichever node serves the subscription; never
   the gateway.
2. *The window.* The natural queue wait; no timer, no setting.
3. *The caller's own commit.* Closed both ways: it neither absorbs the open entry nor is absorbed.
4. *The attribute's misuse.* A warning (`MELANGE0033`), and the flag dropped on such a table.
5. *The buffer's time.* Local arrival time, monotonic: the wire carries LSNs, not commit times, and
   the delay line smooths arrival jitter, which is what the player sees.

## Measured (2026-11-28)

Done: for the conflated position table, rows delivered per viewer fell by about a quarter at the
same visual result. The full table is in
[LOAD-TESTING.md](../LOAD-TESTING.md#conflation-phase-37-2026-11-28). In the order A B B A, A
without `--conflate-positions` and B with it, same build:

- **1,200 players:** 314 and 327 rows per client a second (A) against 239 and 245 (B); 124,900
  rows a second composed away. Call-to-delta p50 421–476 ms against 268–343 ms; p99 about the
  same (5.1–5.7 s).
- **1,600 players:** 367 and 387 against 284 and 291; 221,000–234,000 rows a second composed away.
  Call-to-delta p50 1.1–1.7 s against 0.37–0.44 s, p99 7.5–8.3 s against 4.1–4.3 s. Rejected
  calls about 10,000 and 21,000 against 0 and 450.
- **Cost:** none measurable; B used about a core less and half the GC pause time.

## Built (2026-11-28)

As designed above, with these specifics:

- **The connection** (`MelangeSocketConnection.QueueDelta`) holds `_openDelta`, a `ConflatedDelta`
  queued as the tail of `_delta`. The fan-out marks a conflated subscription's update
  (`SubscriptionUpdate.Conflated`, never on the wire) and hands the sink the commit's caller
  (`IDeltaSink.EnqueueCommitQuietly`). A frame merges only when every update in it is conflated, its
  LSN is not 0, and its caller is not the connection's identity; any other frame closes the open
  entry and is queued exactly as before. So a commit touching a conflated and a non-conflated table
  goes out as its own frame (simpler than merging its conflated part first, which a draft of this
  plan described, and it keeps such a frame byte-identical to an unconflated build). Subscribe (both
  paths), unsubscribe, rescope, resume and a backpressure drop close the entry.
- **The ledger** is exact: `ConflatedDelta.Length` is maintained from per-op and header measures
  (`MessagePackFrameSerializer.MeasureOp`, `MeasureUpdate`, `MeasureUpdateHeader`,
  `MeasureTransactionHeader`), and a test checks it against `Measure` and the encoded bytes across
  every MessagePack width boundary.
- **The test seam** is `DeltaLaneHold.Hold(identity)`: it holds the delta lane of every connection
  authenticated as that identity, on any node, so the transport tests, the gateway test and the
  corpus recorder make merges deterministic. It costs a send loop one volatile read per delta.
- **The load tool's switch** uses an internal builder hook (`ConflateTableForMeasurement`) over
  `TableSchema.WithConflate`, not a product setting. No configuration item was added.
- **No EventId** was added. One metric: `melange.subscription.conflated_rows`.

**Tests.** `ConflationTests` (10, one node over real sockets: each composition case, the LSN
guarantee, the caller's own commits, a non-conflated table and a mixed commit unchanged, a
re-registration under the same id, a rescope, staying under `MaxBufferedBytes`, drop-and-resync
with an open entry, and a client cache with no inconsistency); `ConflatedDeltaTests` (6: exact
length, a shared `EncodedOps` kept, an unmerged entry sent as the very frame, no merge after take,
what composition removed, which frames are mergeable); `ConflationGatewayTests` (a merged frame
through the gateway, the node's lane held); `ConflateTests` in CodeGen (registration, manifest,
both emitters, `MELANGE0033`); `InterpolationBufferTests` (9, C#) and `interpolation.test.ts` (10,
TypeScript). Both clients pass all 16 live scenarios, the two new ones included, and the existing
corpus sessions are byte-identical (the new `conflation` session is appended last).

**Mutation checks** (file copies, restored after): composing disabled (every op appended) fails 6
transport tests and the gateway test; dropping the caller rule fails the caller test; letting a
non-conflated update merge fails the non-conflated and mergeable tests; skipping the close on a
subscription-set change fails the re-registration test; sampling at now instead of now minus the
delay fails 5 of the C# buffer tests.
