# Phase 34: keep the promises

**Status:** in progress, started 2026-11-28. The three decisions in the
[0.6 README](README.md#34-keep-the-promises) were settled the same day: drop client protocol
version 2, drop the JSON-only node link now that phase 35 has written the window down and tested
it, and remove only what is already documented as deprecated, giving anything else a deprecation
in 0.6 and a removal in 0.7. This plan records the sweep, what each removal breaks and why that is
inside the [upgrade window](../RELEASING.md#the-upgrade-window), the errors a refused peer now
sees, and the tests.

Phase 35 came first for the conditional half: its suite runs 0.5.3 nodes, hubs and clients and
0.4.1 clients against this build, and found that every 0.5.x node offers and accepts binary
node-link frames ([results](plan-phase-35.md#results-against-053)).

## The sweep

Read from the code on 2026-11-28: `[Obsolete`, "deprecated", "for compatibility", "older client",
"older node", "older hub", "predates", "from before", "too old", "before 0.x", "version 2" and
"legacy" across `src/`, `clients/` and `tools/`.

### Removed

| Item | Where | Documented as | Who it breaks, and why that is inside the window |
| --- | --- | --- | --- |
| Coercion of out-of-contract subscription parameters, and its warning (EventId 1207) | `MelangeSocketConnection.WarnOnWidenedParameters`, `ParameterShapes`, `MelangeTransport.ReportedParameterShapes` | Deprecated in the 0.4.0 changelog, "0.5 refuses them"; C15.3 | A client that binds a float into an integer column, a decimal string into an integer or timestamp, a base64 string into bytes, or a hex string into an identity. Neither shipped client does; the server has named such callers in its log since 0.4.0 |
| `StorageTier.Relational` | `MelangeDB.Abstractions/TableAttribute.cs` | `[Obsolete(error: true)]` since 0.3.0 | Nobody who compiles: the name has been a compile error for three releases. An assembly compiled against 0.2 still means the same thing, because the value (1) is `HotWithRelationalBackplane` |
| Client protocol version 2 | `MessagePackFrameSerializer.MinProtocolVersion`, the server's and the gateway's `Hello` handling, `MIN_PROTOCOL_VERSION` in `@melangedb/client` | Decision 1 | Clients from 0.2.x, the last to speak only version 2. Every client from 0.3.0 on offers 2 to 3 and settles on 3; the window serves clients two minors back (0.4 and 0.5) |
| The C# and TypeScript clients' "producers need protocol 3" refusals | `MelangeClient.CallProducerAsync`, `MelangeClient.callProducer` | Decision 1 (C3.2) | Nobody: a client that offers only 3 cannot settle on 2 |
| The server's and the gateway's "CallProducer requires protocol version 3" refusals | `MelangeSocketConnection.HandleCallProducer`, `GatewayConnection` | Decision 1 | Nobody, for the same reason |
| JSON row data on the node link: base64 byte arrays and JSON `WireOp` arrays | `LinkCodec.BytesConverter`, `LinkCodec.WireOpsConverter` | Decision 2 | Nodes and hubs from before 0.5.0, which never offer binary frames. Every 0.5.x node and hub offers and accepts format 2, unconditionally, with no setting to turn it off (phase 35) |
| Negotiating down to JSON | `HubRuntime.HandleAuth`, `ShardNodeRuntime.ConnectAndServeAsync` | Decision 2 | Same: the hub now refuses a node that offers less than 2, and a node refuses a hub that accepts less, each naming the releases |
| The hub's relay of a whole `border-reset`, and a node's `border-reset-apply` handler | `HubRuntime`, `ShardNodeRuntime` | Decision 2 | Only a node from before 0.5.0 sends a whole reset; every 0.5.x node sends `border-reset-part`. A 0.6 hub refuses such a node at authentication, so the relay is unreachable; a 0.5 hub relays one only from a 0.4 node, which is two minors from a 0.6 node |
| A node's fallback when the hub does not answer `replica-read`, and its warning (EventId 1764) | `ShardNodeRuntime.CatchUpReplicated` | Decision 2 | Only a hub from before 0.4.1 lacks `replica-read`. A 0.6 node refuses every hub before 0.5.0 at authentication, so the fallback is unreachable |

The last two are not deprecations of their own. They are code that only a peer from before 0.5.0
can reach, and decision 2 already turns that peer away at authentication; keeping them would leave
paths no test can exercise.

### Kept

| Item | Where | Why |
| --- | --- | --- |
| `HotStore:Engine = Faster`, `UseFasterHotStore()`, the `MelangeDB.Storage.Faster` forwarder package, the deletion of FASTER files (EventId 1521) | Phase 33 | Deprecated in 0.6 by phase 33, removed in 0.7 as that phase settled |
| `ShardExecute.ArgsB64`, a reducer call's arguments as a base64 string | `NodeMessages.cs` | A field of the JSON control envelope that 0.5.x peers read and write by that name; it is not row data riding the JSON path. Moving it to the attachment changes the message 0.5 nodes understand, so it waits for a release with no 0.5 peer in the window (0.7 at the earliest), recorded under [left for later](#left-for-later) |
| JSON frames themselves | `NodeLink.Decode` and `Encode` | The authentication exchange (the hub's `challenge`, the node's `auth`) and a refusal are sent before either end knows the other's version, so they stay JSON frames a peer of any version can read. They carry no row data, and the codec now refuses row data in one. Binary frames keep their JSON envelope |
| Optional node-link fields with defaults (`AuthRequest.Originators`, `HeartbeatRequest.StaleTerms` and `.Originators`, `HeartbeatReply.Replicas`, `ShardLoadDto.Draining` and `.DurableLsn`, `ReplicaBatch.PrevLsn`, `ShardExecute.ClientOriginated`, `.CallerIsGuest`, `.Claims`) | `NodeMessages.cs` | A field default is how the link adds a field, not a path for an old peer. `Originators` and `StaleTerms` (0.5.3) are absent from 0.5.0–0.5.2 nodes, inside the window. The rest predate 0.5.0; their defaults are now unreachable from a peer that passes authentication, and they cost nothing |
| A node keeping its own failure timeout when the hub sends none (`AdoptHubTimeout`) | `ShardNodeRuntime` | A guard against a zero, not a fallback anything in the window takes |
| Short reducer and producer argument arrays (defaulted trailing parameters) | `ReducerArgsReader`, CodeGen | A feature: an older client's bindings keep calling after a parameter is added (road-to-0.4). Not deprecated |
| `queryTable` reading a 64-bit integer as a JSON number | `clients/typescript/src/sql.ts` | `BigInt` takes either form, so there is no separate path; it reads a pre-0.4 server for free |
| On-disk formats: log record version 1, the single legacy log segment (`melange.log`), shape sidecars written before tiers or uniqueness were recorded | `LogRecordCodec`, `LogSegments`, `ShapeGuard` | Not version skew between running peers: a record is read for as long as the log holds it, and a world written by 0.1 is still a world. Nothing documents them as deprecated, and the upgrade window says nothing about them, so they are out of this phase's scope rather than deprecated by it |
| `MelangeClient.ProtocolVersion`, `@melangedb/client`'s `protocolVersion` | Both clients | What the `Welcome` said. Always 3 now, and the place a later version will show |

Nothing found in the sweep needed a new deprecation: everything compatibility-shaped was either
already deprecated, decided by the README, unreachable once those decisions land, or not a
version-skew path at all.

## Subscription parameters

**Where the check runs.** In `ServerSubscription.ApplyPredicate`, after the table, column,
`[ServerOnly]` and index checks and before the operand is encoded, so a refusal can name the
column without revealing a private table or a server-only column, and a refused re-scope leaves the
subscription as it was. It runs only for a query the socket parsed from a `Subscribe` or `Resume`
frame (`SubscriptionQuery.ContractParameters`): ad-hoc SQL over HTTP binds JSON parameters, which
have no `bin` type, and keeps its coercion. Literals in the query text are not parameters and are
not checked, as before.

**The closed set** is C15.2's, unchanged. A parameter compared against:

| Column kind | Must be |
| --- | --- |
| `Bool` | a MessagePack `bool` |
| signed integers (and enums over them) | a MessagePack integer in the kind's range |
| unsigned integers (and enums over them) | a non-negative MessagePack integer in the kind's range |
| `Timestamp` | a MessagePack integer: microseconds since the Unix epoch |
| `String` | a MessagePack `str` |
| `Bytes` | a MessagePack `bin` |
| `Identity` | a MessagePack `bin` of exactly 32 bytes |

`nil` stays a `parse` refusal, and an array, map or extension value stays a protocol error that
closes the connection, both as C15.2 already says.

**The error** is how every subscription refusal is reported today (C14.1): an `Error` frame with the
subscription's id and a stable code. The code is `invalid_args`, which the server already uses for
an ad-hoc aggregate's operand that does not coerce, and which both clients already surface as a
failed subscribe. The message names the table, the column, its kind, the parameter, the shape sent
and the shape expected:

```
Table 'Chunk': parameter :p for column 'Id' (Int64) is a float, but a parameter compared against
this column must be a MessagePack integer in the column's range (C15.2 in docs/CLIENT-CONFORMANCE.md).
MelangeDB 0.4 and 0.5 coerced this shape; 0.6 refuses it.
```

On `Resume`, the refusal fails the resume (`ResumeResult` false, "A resumed subscription failed
validation: ..."), the client's full resync re-subscribes, and the subscribe is refused as above.

**An integer out of the kind's range** (300 into a `UInt8` column, 2^40 into an `Int32`) was an
unhandled `ArgumentException` on the subscribe path, which escaped the read loop and left the
client's subscribe unanswered. It is outside the closed set too ("in the kind's range"), so it is
now the same `invalid_args` refusal, and the connection carries on. Found writing the range tests:
with the fix taken out, the test hangs on that subscribe.

**EventId 1207 is retired**, not repurposed: an alert on it means "a caller will break", and a
refusal is already counted by `melange.subscription.rejected` with `reason = invalid_args`.

## Protocol version 2

`MinProtocolVersion` becomes 3, so the server, the gateway and both clients offer and accept 3 to 3.
A 0.6 client still connects to every server from 0.3.0 on: they accept 2 to 3 and settle on 3.

**The refusal names releases.** `MessagePackFrameSerializer.Refusal` builds the message from a table
of which releases speak which version (1: 0.1, 2: 0.2, 3: 0.3 and later), so the server and the
gateway say the same thing:

```
This server speaks protocol 3 (MelangeDB 0.3 and later); the client offered 2 (MelangeDB 0.2).
Upgrade the client to MelangeDB 0.3 or later.
```

The gateway's starts "This gateway speaks". A client offering only a newer version is told to
upgrade the server ("a MelangeDB release newer than this server"). The code is unchanged,
`unsupported_version`, connection-scoped and followed by a close (C3.4). A later protocol version
adds a row to the table; the message is what C3.4's refusal says, not a contract.

The gateway's upstream to a shard node already offers exactly its own version, so nothing changes
there. Phase 35's note stands for whoever raises `ProtocolVersion`: the gateway must then offer
`MinProtocolVersion` upward to its upstreams.

## The node link

**What "JSON-only" meant.** Every node-link frame is a JSON envelope (`Id`, `Re`, `Type`, `Body`).
On a binary frame (format 2, `0xB1` first), row data rides after the JSON in an attachment and the
JSON holds offsets; on a JSON frame, row data rode inside the JSON as base64 strings and arrays of
`WireOp` objects. A link sent JSON frames until both ends had said at authentication that they read
binary ones, and kept sending them for the life of the link when either end was older.

**From 0.6.** The envelope stays. Row data travels only in an attachment: the codec refuses to
write a byte array or a `WireOp` array into a JSON frame, and refuses to read one from JSON. JSON
frames remain for the authentication exchange and a refusal, which carry none.

**The hub refuses a node that offers less than format 2**, after the node has proved the secret and
before it is registered, so it never appears in membership or takes an assignment. The node gets an
error reply on a JSON frame, which a node of any version can read and shows in its own log:

```
Node 'node-a' offered node-link format 0 (JSON frames only: MelangeDB before 0.5.0), and this hub
needs binary frames (format 2: MelangeDB 0.5.0 and later). Upgrade the node to MelangeDB 0.5.0 or
later; a cluster may run two adjacent minor versions at once (docs/RELEASING.md, "The upgrade window").
```

The hub logs it as **EventId 1774 `NodeLinkFormatRefused`** (Error), once per node name per process,
since the refused node reconnects every half second.

**A node refuses a hub that accepts less than format 2**, after the hub has proved the secret and
before the node applies any assignment or renews a lease:

```
The hub at 10.0.0.5:7100 accepts node-link format 0 (JSON frames only: MelangeDB before 0.5.0), and
this node needs binary frames (format 2: MelangeDB 0.5.0 and later). Upgrade the hub to MelangeDB
0.5.0 or later; a cluster may run two adjacent minor versions at once (docs/RELEASING.md, "The
upgrade window"). This node stops connecting until it is restarted.
```

It logs **EventId 1775 `HubLinkFormatRefused`** (Error) and **stops reconnecting**. Retrying would
be worse than stopping: a pre-0.5 hub registers a node at authentication and assigns it unowned
shards, and a node that re-authenticated every half second without ever heartbeating would look
alive to that hub forever while serving none of them. A restart of the node retries.

EventIds 1774 and 1775 follow 1773 (phase 36), the highest the cluster layer used on 2026-11-28.

## Conformance

- **C3.1** offers `minVersion 3, maxVersion 3`; **C3.2** (producer frames need version 3) becomes
  history: every connection is version 3.
- **C3.4** says what the `unsupported_version` message names.
- **C15.3** stops describing coercion: the server refuses with `invalid_args`, from 0.6.
- **Finding 4** records that the refusal shipped in 0.6, not 0.5 as the 0.4 changelog said.
- **The corpus** re-records: every session's `Hello` offers 3 to 3, and `call-and-subscribe-failures`
  gains a step that binds a float to an integer column and records the refusal.

## Tests

- **Parameters** (`ParameterShapeTests`, transport): each out-of-contract shape refused through a
  real client with `invalid_args` and a message naming the table, the column and the expected
  shape (a float into a `long` key, a decimal string into an indexed `long`, a hex string and a
  16-byte `bin` into an `Identity` key, a `bool` into an `int`); bytes, timestamps and the rest of
  the matrix at the unit level against a schema of every kind; an integer out of range refused and
  the connection still usable; in-contract shapes still delivering rows; a re-scope with a refused
  shape leaving the subscription as it was; literals unchecked; ad-hoc SQL still coercing.
- **Protocol** (`HandshakeTests`, transport; `ClusterAcceptanceTests`, cluster): a raw `Hello`
  offering 2 to 2 refused at the server and at the gateway with `unsupported_version` and the
  release-naming message; `Negotiate` unit cases for 2 to 2, 2 to 3, 3 to 3 and 4 to 5.
- **Node link** (`NodeLinkFramingTests`, `LinkFormatRefusalTests`, cluster): every row byte arrives
  identical on a binary link; row data refused in a JSON frame on both the writing and the reading
  side; a node offering format 0 refused by the real hub with the message, over a JSON frame, and
  absent from membership; a fake hub answering format 0 (raw TCP, JSON frames only, as a 0.4 hub)
  refused by a real node, which records the message, closes the link without a heartbeat and does
  not dial again.
- **Removed**: the cross-format framing cases (JSON to JSON, binary to JSON), the JSON-versus-binary
  size comparison, the JSON-frame oversize case in `BorderResetPartTests` (its binary twin in
  `NodeLinkFramingTests` stays), the version-2 producer refusal in `ProducerWireTests`, the
  coercion-and-warning test, and `StorageTierRenameTests`' CS0619 case, which now expects CS0117.
- **The compatibility suite** runs once at the end: 0.5.3 nodes and hub in both orders, and 0.5.3
  and 0.4.1 clients in both runtimes, must stay green.
- **Mutation check**: re-allow one refused shape, then accept format 0, and see the tests above fail.

## Docs

CHANGELOG `[Unreleased]` (Upgrading, Removed, Changed), [OBSERVABILITY.md](../OBSERVABILITY.md)
(1207 and 1764 retired, 1774 and 1775 added), [CLIENT-CONFORMANCE.md](../CLIENT-CONFORMANCE.md),
[MIGRATION.md](../MIGRATION.md) (the 0.3 rename section becomes history), the
[GLOSSARY](../GLOSSARY.md)'s *Node link*, [RELEASING.md](../RELEASING.md)'s window (what a client or
node outside it is told), and [LOAD-TESTING.md](../LOAD-TESTING.md)'s `link-bench` description,
which now measures binary frames only.

## Left for later

- **`ShardExecute.ArgsB64`** into the attachment, once no 0.5 peer is in the window (0.7 at the
  earliest). It is the one base64 field left in the control envelope.
- **On-disk compatibility** (log record version 1, the legacy segment name, old sidecars) has no
  plan to go and needs none until a format change wants the room.
