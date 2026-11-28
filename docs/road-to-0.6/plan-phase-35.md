# Phase 35: rolling upgrades, tested

**Status:** planned and built 2026-11-28. The [0.6 README](README.md#35-rolling-upgrades-tested) has
the shape and the three settled decisions; this plan records what a mixed-version cluster can
break, the harness that runs one, the exact sequences it runs, the client window, the CI wiring,
and what the first runs against 0.5.3 found.

## Why

The 0.5.0 upgrade notes say "Mixed-version clusters keep working. Binary node-link frames and the
new assertion field are negotiated, so a rolling upgrade needs no ordering." Nothing tested it:
every cluster test runs one build in one process (`ClusterFixture`), so two versions have never
shared a cluster outside a deployment. Phase 34 then wants to drop client protocol version 2 and
JSON-only node links, which is safe only inside a window that is written down and checked.

The settled window (README decision 1): a cluster may run **two adjacent minor versions at once, in
either order**, and a **client may be up to two minors behind** the server. Anything older is
refused with a message naming the versions.

## What a mixed cluster can break

Read from the code on 2026-11-28. Each item names what the suite checks for it.

### The node link

- **Authentication and frame format.** A node's `AuthRequest` carries `LinkFormat` (the highest
  frame format it reads, `LinkCodec.BinaryFormat` = 2 since 0.5.0); the hub answers with the format
  it will send in `AuthReply.LinkFormat` and switches its end of the link to binary before the
  reply. A node from before 0.5.0 sends no `LinkFormat`, which reads as 0, and both ends stay on
  JSON. Every 0.5.x tag (`v0.5.0` to `v0.5.3`) sends 2 unconditionally from
  `ShardNodeRuntime.ConnectAndServeAsync`, and there is no setting that turns it off. *Checked:* a
  relay between each node and the hub reads every frame off the wire, records what each side
  offered and accepted, and counts how every later frame was encoded in each direction.
- **Optional message fields.** Fields added after a message first shipped are optional with a
  default, so an older peer's message deserializes, and `System.Text.Json` ignores a field it does
  not know: `AuthRequest.Originators` (0.5.3), `HeartbeatRequest.StaleTerms` and `.Originators`
  (0.5.3), `HeartbeatReply.Replicas`, `ShardLoadDto.Draining` and `.DurableLsn`,
  `ReplicaBatch.PrevLsn`, `ShardExecute.ClientOriginated`, `.CallerIsGuest` and `.Claims`. A
  reader that required one of them, or a writer that renamed one, breaks the older peer. *Checked:*
  by everything that rides on those messages: registration, heartbeats, replica placement, routed
  calls.
- **Message types.** A peer that receives a type it does not know answers with an error
  (`Unknown node-link message`). A new message type sent to an older peer fails that operation; a
  new type the older peer never receives is harmless. `border-reset-part` was added as a type of
  its own, not as fields, precisely so a node that predates it refuses it. *Checked:* by every
  operation below, and by the error scan of every host log.

### Ownership

- **Assignments and fencing.** Membership lives on the hub (`melange.membership.json` since 0.5.3).
  A drain bumps the shard's fencing token, the destination opens the shard's log under it, and the
  owner reports the term its log is at (#314). A version that read the token or the term
  differently would refuse an open or accept a stale writer. *Checked:* after every step, every
  shard is owned by a live node, its token never goes back and rises with every move.
- **Originators.** A shard's AutoInc originator is recorded in its directory (`melange.originator`,
  0.5.3) and reported when a node registers. A hub that ignored the report, or a node that refused
  an assignment over it, would mint duplicate ids. *Checked:* each shard keeps the originator it
  started with through every step, and every AutoInc id on it carries that originator.
- **Warm replicas** (`Cluster:ShardReplicas` = 1, the default). The replica stream runs owner node
  to hub to replica node, each of which may be on either version. *Checked:* with both nodes up,
  each shard has a replica on the other node.

### Moving players and rows

- **Handoffs between an old and a new shard.** The saga is `handoff-freeze` on the origin's owner,
  `handoff-import` on the destination's, `handoff-release` on the origin, driven by the hub, with
  the rows as `WireOp` arrays in a binary attachment. Phase 36 changed where these run (dedicated
  threads), not what they say. The gateway swaps the player's upstream and replays held calls.
  *Checked:* three walkers (a 0.5.3 C# client, a 0.5.3 TypeScript client, the current C# client)
  each cross from shard 0 to shard 1 and back at every checkpoint. After each crossing: the hub's
  `PlayerShardMap` names the destination, a call commits there, the walker's own subscription
  follows it and shows its row, and its pack (gold, read by a producer on the destination) crossed
  with it.
- **Border batches.** An owner shard streams its border band to the observer as `border-batch`
  (owner node to hub) and `border-apply` (hub to observer node). *Checked:* each shard's owner
  writes a row in the band at every checkpoint, and a watcher on the other shard sees it at that
  checkpoint's value.
- **Replicated tables.** A hub write to a Replicated table reaches every shard engine through the
  replica stream and `replica-read` at open (#283). *Checked:* at every checkpoint a new Replicated
  row is written on the hub, and a shard reducer on each shard refuses until it can read it.
- **Domain events.** A shard's events reach the hub's handlers as `events-forward`. *Checked:* every
  event published on either shard is handled on the hub (it writes a Global row a watcher reads).

### Backups and rollbacks

- **Backups taken mid-upgrade.** The hub's `/melange/backup` reads every shard directory on shared
  storage itself, so a hub of one version archives shard directories the other version wrote. The
  archive must then restore under either version. *Checked:* one archive with a current hub over
  0.5.3 nodes, one with a 0.5.3 hub over current nodes. Each is verified by both CLIs
  (`melange backup verify`) and restored by both with `--check`, then restored by the version that
  did not take it, booted, and found to hold every row, every originator, and the next AutoInc id
  under the same originator.
- **On-disk formats a rollback must open.** A new version must not write anything into a shard or
  hub directory that the previous version cannot open. In 0.5.3 that means the shard log and
  snapshot, `melange.originator`, `borrowed.sidecar`, the shape sidecar, the hub's log and
  `melange.membership.json`. *Checked:* after the full upgrade, node a is rolled back to 0.5.3 and
  its shard drained back onto it (0.5.3 opens a shard log the current build wrote, and takes a warm
  replica of the other), then the hub is rolled back (0.5.3 opens the membership file and log the
  current hub wrote).
- **Not covered: long keys on a rollback.** Phase 32 lets MelangeLog hold a primary key longer than
  about 1 KiB; 0.5.3's MelangeLog refuses one. A shard that has stored such a key under the current
  build cannot be rebuilt by a 0.5.3 node under `HotStore:PagedEngine = MelangeLog`. That is the
  0.5.0 upgrade note's limit seen from the other side, not a new format: the commit log records the
  key the same way, and a 0.5.3 node on `Faster` rebuilds it. It needs an Upgrading line in 0.6's
  changelog (decision 3); the suite's hosts run the in-memory hot store, so it does not exercise it.

### Clients

- **Clients connected throughout.** A node upgrade drains the node's shards, so its clients' shard
  sessions are swapped under them; a hub upgrade restarts the gateway, so every client drops and
  reconnects (the gateway does not resume sessions). *Checked:* two watchers of the previous
  release and the three walkers stay connected from the first step to the last, with automatic
  reconnect on; at every checkpoint each is connected, no delta ever contradicted its caches
  (`Inconsistencies`), and no connection-scoped error reached it.
- **The client handshake.** A client offers a protocol range in `Hello`; the server and the gateway
  answer with the highest common version (`MessagePackFrameSerializer.Negotiate`, 2 to 3 today) or
  refuse with `unsupported_version` naming both ranges. The gateway's own upstream to a shard node
  offers exactly its own version (`UpstreamSession.ConnectAsync` sends `ProtocolVersion` as both
  minimum and maximum), so **the first release that raises `ProtocolVersion` breaks a hub-first
  upgrade**: its gateway would offer only the new version to old nodes, which refuse it. Nothing
  in 0.6 raises it unless phase 37's conflation needs a flag (its decision 4), so this is recorded
  for whoever does: the gateway must offer `MinProtocolVersion` upward, as the client does, and the
  suite will fail at its first hub-first checkpoint until it does.

## The harness

**Separate processes, one per cluster role.** `ClusterFixture` runs a cluster in one process, so it
can only ever run one build. The suite (`tools/MelangeDB.Compat`) runs a hub and two shard nodes as
separate processes of one host program, `tools/MelangeDB.Compat.Host`. The host takes its role,
name, ports and data root from the command line, announces `VERSION` and `READY`, and stops
gracefully when its standard input closes, which works the same on every platform. The hub also
serves a small control surface for the driver (`/compat/state`, `/compat/ensure-block`,
`/compat/drain/{shard}`), built only from public API: `MelangeClusterCoordinator` and
`IMembershipStore`.

**One source, two builds.** The host and the C# client agent each have one project. Built normally,
they reference this repository's projects; built with `-p:MelangeVersion=X.Y.Z`, the same source
references `MelangeDB.Cluster` and `MelangeDB.CodeGen` (or `MelangeDB.Client`) `[X.Y.Z]` from
nuget.org instead, exactly as a consumer restores them. Each published build goes to its own
`artifacts/compat/<name>-<version>` (`--artifacts-path`), under a NuGet configuration that names
nuget.org alone, so a developer's own feeds or the CI prerelease feed can never stand in for a
release. The TypeScript agent is one script (`ts-agent/agent.mjs`) beside an `npm install` of
`@melangedb/client@X.Y.Z`. Every host reports the MelangeDB version it loaded, and the driver
refuses one that is not the side it asked for.

**The schema is the same on both sides.** An application schema change is a stop-the-fleet deploy
([MIGRATION.md](../MIGRATION.md)); the suite tests a MelangeDB upgrade under one application. The
world is two blocks of 8x8 chunks, one shard each, with a Partitioned position and pack that hand
off, a Partitioned border row, an AutoInc table, a Replicated table, Global tables, a producer and
a domain event handled on the hub.

**Pinned in one place.** `tools/MelangeDB.Compat/Versions.props`:

- `MelangeCompatPrevious` — the releases the current build must share a cluster with: the newest
  release of the previous minor, and, once the current minor has shipped, its newest release too
  (several separated by `;`; the suite runs every sequence against each). Today `0.5.3`.
- `MelangeCompatClients` — the client releases the current server must serve: the newest patch of
  each of the two minors before the one in development. Today `0.5.3;0.4.1`.

The post-release bump updates both (RELEASING.md, step 5).

**Processes are started, stopped and upgraded by the driver.**

- A node's link to the hub runs through a TCP relay the driver owns, one per node name, that
  outlives the node process: the node dials the relay, the relay dials the hub. It forwards bytes
  unchanged and reads every frame: the length prefix, the first byte (`{` for JSON, `0xB1` for
  binary), the envelope's `Type`, and the `LinkFormat` in the auth request and its reply.
- The hub keeps its HTTP and node-link ports across restarts: clients reconnect to the same
  gateway address, nodes to the same relay. A node takes a fresh HTTP port on every start, which
  the product allows (a node announces its address on every registration).
- **Replacing the hub**: stop it (standard input closed, a graceful host stop), start the other
  side's build on the same data and ports, and wait until every node has re-authenticated over a
  fresh link.
- **Replacing a node** (the procedure RELEASING.md now gives operators): drain each of its shards to
  the other node (`DrainShardAsync`), stop it, start the other side's build under the same name,
  wait for it to register, and drain its home shard back onto it.

## The sequences

Both run on a fresh cluster: hub, node a owning shard 0 (block 0,0) and node b owning shard 1
(block 1,0), everything on the previous release, with the five long-lived clients connected through
the gateway. The checkpoint battery (below) runs at the start and after every step.

**Hub first:**

1. checkpoint: hub 0.5.3, a 0.5.3, b 0.5.3
2. replace the hub with current; checkpoint; **backup** (a current hub archiving 0.5.3-written shards)
3. replace a with current; checkpoint (current hub, mixed nodes)
4. replace b with current; checkpoint (all current)
5. the client window (below), against the all-current cluster
6. roll a back to 0.5.3; checkpoint (0.5.3 opens a shard the current build wrote)
7. roll the hub back to 0.5.3; checkpoint (0.5.3 opens the current hub's log and membership)

**Nodes first:**

1. checkpoint: all 0.5.3
2. replace a with current; checkpoint (0.5.3 hub, mixed nodes)
3. replace b with current; checkpoint; **backup** (a 0.5.3 hub archiving current-written shards)
4. replace the hub with current; checkpoint (all current)

Then every archive is verified, restored with `--check` by both CLIs, and booted under the version
that did not take it.

**The checkpoint battery**, in order:

1. Every shard owned by a live node; fencing tokens never back, up with every move; each shard's
   originator unchanged; a warm replica on the other node.
2. For each node: binary frames offered and accepted at authentication, and every later frame
   binary in both directions, read off the wire.
3. Every long-lived client connected.
4. A Replicated row written on the hub, read by a shard reducer on shard 0 for each walker.
5. Each walker: earn gold, walk to shard 1 (a handoff), and check the map, a call, its own row
   and its gold on the destination, then read the Replicated row there, write an AutoInc note and
   an event there; the first walker writes the border row; then the same back to shard 0.
6. Each shard's border row visible on the other shard at this checkpoint's value.
7. Every event so far handled on the hub.
8. Each shard holding exactly its own notes, every id under its originator.
9. No inconsistency in any client cache, and no connection-scoped error since the previous
   checkpoint. Across a hub restart two kinds are expected and counted instead: a stopping gateway
   sends each client `overflow_resync` for its hub and shard attachments before the socket
   closes, and a call it was relaying at that moment fails as `internal` ("closed the WebSocket
   connection").
10. No `fail` or `crit` line in any host's log since the previous checkpoint.

## The client window

Decision 1: a client may be up to two minors behind. For a server in development as 0.6 that is
0.5.x and 0.4.x clients; the suite runs the newest patch of each (`MelangeCompatClients`), in both
runtimes: `MelangeDB.Client` 0.5.3 and 0.4.1 from nuget.org through the C# agent, and
`@melangedb/client` 0.5.3 and 0.4.1 from npm through the TypeScript agent. Against the all-current
cluster, each one: connects and negotiates protocol 3; calls a reducer; calls a producer; reads a
Replicated row through a shard reducer; sees its own row and a border row from the other shard in
its subscriptions; walks across the seam and finds its row and gold on the other side; and ends
with no cache inconsistency. Two agents speak the same JSON-line protocol, so one script drives
every client.

Through the whole of both sequences, 0.5.3 C# and TypeScript clients are also the ones connected
throughout, so a client one minor behind is tested against every mixed state, not only the end.

*What "refused with a message naming the versions" means today.* A client offers a protocol range,
not a release version, so the server can refuse only by protocol: the refusal names both protocol
ranges. Every client release from 0.3.0 on speaks protocol 3, so nothing in the window, or just
outside it, is refused today. Phase 34's removal of protocol 2 is the first refusal the window
produces (0.2 clients); its message should name the release that protocol belongs to, not only its
number. The same holds for node links: a hub cannot tell a 0.4 node from a 0.5 one except by
`LinkFormat`, so phase 34's refusal of JSON-only links is where a node outside the window first
gets a message, and it should say "nodes from before 0.5.0".

## CI

Decision 2: on the release workflow and nightly, not on every PR.

- **`.github/workflows/compat.yml`** (new): runs `dotnet run --project tools/MelangeDB.Compat -c
  Release` on `ubuntu-latest` with .NET 10 and Node 24. Triggers: `schedule` (nightly, 04:17 UTC),
  `workflow_dispatch`, and `workflow_call`. It sets `MELANGE_TEST_TIME_SCALE=2`, which the driver
  reads as the integration tests do: its waits for a cluster to settle get twice the wall clock on a
  shared runner, and no check changes. On failure it uploads the report, every host's and agent's
  log and the archives as a workflow artifact, and it writes the report to the job summary either
  way.
- **`.github/workflows/ci.yml`**: a `compat` job that calls `compat.yml` on `release` events only,
  and `publish` gains it in `needs`. Decision 3: a failure blocks the release.
- The projects are in the solution, so every PR still compiles them with warnings as errors and
  an API change that breaks the host or an agent fails there, but nothing runs them per PR.

**Locally**, one command from the repository root:

```
dotnet run --project tools/MelangeDB.Compat -c Release
```

`--only hub-first` (or `nodes-first`) runs one sequence, `--no-build` reuses `artifacts/compat`, and
`--previous X.Y.Z` / `--clients "A;B"` override `Versions.props`. It needs network access the first
time (nuget.org and npm) and Node 22 or later on `PATH`.

## When a change cannot keep the window

Decision 3. The PR that breaks it says so in the changelog's Upgrading section for that release (what
order or procedure works instead), and changes the suite in the same PR so it checks the narrower
window rather than failing. The window returns to two adjacent minors with the next release.

The suite's form of that is `tools/MelangeDB.Compat/KnownGaps.cs`: a gap names the releases it
applies to and the exact configuration it covers, and a check that fails in that configuration is
reported as **known**, with the gap's changelog pointer, instead of failing. The same check still
fails in every other configuration, and passes where the gap does not show. A gap whose releases
have all left `Versions.props` is deleted. The first one is the Replicated-table gap below.

## Results against 0.5.3

Recorded 2026-11-28 on the development machine (one Windows host, 32 logical processors; another
agent was building on it at the same time). A full run, both orders and both archives, takes about
two and a quarter minutes once the builds and restores are done; the first run adds a minute or two
for them.

**Everything crossed the versions in both orders except one thing**, below:

- **Node links.** Every pair, 0.5.3 node with a current hub and current node with a 0.5.3 hub, at
  every checkpoint of both orders: the node offered `LinkFormat` 2, the hub accepted 2, and every
  frame after authentication was binary in both directions. From the code as well as the wire:
  every 0.5.x tag sends `LinkCodec.BinaryFormat` (2) unconditionally and has no setting that turns
  it off. **Every 0.5.x node negotiates binary node-link frames**, so phase 34 dropping the
  JSON-only path refuses only nodes from before 0.5.0, which are outside the window.
- **Ownership.** Tokens rose with every drain and never went back; both shards kept originators 1
  and 2 from the first step to the last, including across both hub restarts and the rollback.
- **Handoffs, border batches, events.** Every walker crossed both ways at every checkpoint, the
  0.5.3 TypeScript and C# clients and the current C# client alike, including a 0.5.3 shard handing
  to a current one and back. Border rows crossed both ways; every event reached the hub.
- **Backups.** The archive a current hub took over 0.5.3 shards and the one a 0.5.3 hub took over
  current shards each verified and restored with `--check` under both CLIs, and booted under the
  other version with every note, every originator, the next AutoInc id under the same originator,
  and every Replicated row.
- **Rollback.** A 0.5.3 node opened a shard the current build had written, and a 0.5.3 hub opened
  the log and `melange.membership.json` a current hub had written.
- **Client window.** `MelangeDB.Client` 0.5.3 and 0.4.1, and `@melangedb/client` 0.5.3 and 0.4.1,
  each passed the whole script against the all-current cluster.

**Found: a node stopped receiving Replicated writes after its hub link was replaced.** At the first
hub restart, a Replicated row written on the new hub never reached either shard. A control run,
0.5.3 alone with the hub restarted on 0.5.3, fails the same way, and so did `main` before the fix,
so it is a bug in both builds, not an incompatibility:

- The hub runs one Replicated stream per node link (`StartReplicaPump`), and it ends with the
  link. The node keeps a mark of what it last subscribed from (`_replicaSubscribedFrom`) and skips
  the subscribe when the mark is already low enough. The mark survived the link, so on the new
  link the node never subscribed, and its shards kept serving with Replicated tables frozen until
  the node's shard set next changed. A dropped link that reconnects does the same; only a lease
  expiry, which closes every shard, cleared it.
- **Fixed** (small, and clearly a bug: the hub's own comment says "a reconnecting node just
  re-subscribes from its persisted cursor"): the node resets the mark on every new hub link
  (`ShardNodeRuntime.ConnectAndServeAsync`). `ReplicaResubscribeTests` drops a node's hub link and
  checks a later Replicated write arrives; it fails without the fix.
- **0.5.x nodes keep the bug**, so the window narrows for 0.6: the changelog's Upgrading section
  says to upgrade the nodes before the hub, or to move each 0.5.x node's shards once after the hub
  restarts. The suite reports exactly that configuration (a 0.5.3 node that kept its shards across a
  hub restart, until a drain changes its shard set) as a known gap. The same run shows the fix
  working against the old hub: after the 0.5.3 hub restarts in the rollback, the current node
  re-subscribes and its shard reads the new row.

**Observed, not a fault:** a stopping hub's gateway tells each client `overflow_resync` twice (its
hub and shard attachments closing) before the socket closes, and a call it was relaying fails as
`internal`; the TypeScript client surfaces the latter through `onError`. Both are counted as
expected across a hub restart and nowhere else.

**The geometry matters.** With 4x4 blocks and a two-chunk band, a walker's band reached a
neighbouring block, and the hub's `handoff-approach` created a third shard; the suite's world uses
8x8 blocks and keeps walkers to rows and columns outside every band but the seam, so the topology
stays what each check assumes. A shard the suite did not create is reported, not ignored.
