# Phase 42: one world, many clients — a multiplayer example

**Status:** planned 2026-12-08, not started. Every decision below is open, with a leaning, except
decision 1, which the owner settled on 2026-12-08. Nothing here is built. Statements marked *(guess)* have not been
checked against code, a toolchain, or a run, and are listed again under [Guesses](#guesses-to-verify).

The phase adds an example that runs **one MelangeDB server and several game clients of different
flavors at once**, all in one shared world, each player seeing every other player move and talk.
The working name for the world is **Plaza** *(placeholder; decision 8)*.

## Why

Every sample in `samples/` today shows one mechanism from one client:

| Sample | What it shows | Clients |
| --- | --- | --- |
| `MelangeDB.Sample.Worker` + `MelangeDB.Sample.Client` | A host, typed C# bindings, a reducer call, a live delta | One C# console |
| `MelangeDB.Sample.Wallet` | Producers | None (tests only) |
| `MelangeDB.Sample.ClusterHost` + `MelangeDB.Sample.AppHost` | A hub, shard nodes, handoffs, Aspire | None interactive (the AppHost test) |

None of them shows the thing MelangeDB is for: **many players, on different runtimes, sharing one
live world**. The parts that make that work are all shipped and each is documented on its own:

- the C# client and the TypeScript client, held to one conformance contract
  ([CLIENT-CONFORMANCE.md](../CLIENT-CONFORMANCE.md));
- typed bindings for both from one `melange-schema.json` ([CLIENT-BINDINGS.md](../CLIENT-BINDINGS.md));
- `DispatchMode.Manual` and `FrameTick` for engine main loops;
- conflation and `InterpolationBuffer` for motion (road-to-0.6 [phase 37](../road-to-0.6/plan-phase-37.md));
- connect tickets for browsers (phase 04), and `ClientConnected` / `ClientDisconnected` lifecycle
  reducers for presence (phase 05).

An example that wires them together is the cheapest proof that they compose, and it is the first
thing someone evaluating the project wants to run. It also has a second job, in the spirit of
phase 11's live port: a world with three different client runtimes in it is a cross-client test that
the suites, which run each client alone against a server, do not do. The conformance suite drives one client at a time through its adapter
(`tools/MelangeDB.Conformance`, `clients/typescript/conformance/adapter.ts`).

## Shape

```
samples/multiplayer/                  (decision 4)
  Plaza.Server/        one ASP.NET Core host: tables, reducers, dev tokens, serves Plaza.Web
  Plaza.Console/       .NET terminal client: ASCII map, WASD, chat; --bot walks on its own
  Plaza.Web/           browser client: TypeScript, <canvas>, no bundler
  Plaza.Godot/         Godot 4 .NET project using the C# client          (decision 1)
  melange-schema.json  exported from Plaza.Server, committed, shared by all three clients
  README.md            "run the server, open three clients"
```

One `dotnet run --project samples/multiplayer/Plaza.Server` gives a server on
`http://localhost:5310` that also serves the browser client at `/`. The console and Godot clients
take the server's URL as an argument. Playing across machines on a local network is the same with
the host's address in place of `localhost`; the README says so without naming any address.

### The world

Deliberately small. The point is the clients, not the game.

| Table | Columns | Notes |
| --- | --- | --- |
| `Player` | `Id: Identity` (key), `Name`, `Color: uint`, `Flavor: string`, `Online: bool`, `JoinedAt` | Public. `Flavor` is `console`, `web` or `godot`, so every client can label who is on what. |
| `Position` | `Id: Identity` (key), `X: float`, `Y: float`, `Facing: byte`, `MovedAt` | Public, **`Conflate = true`**: the motion table, and the one clients smooth. |
| `Chat` | `Id: ulong` (AutoInc key), `Author: Identity`, `Text`, `At` | Public. Lets the console client be a full participant even though it draws motion coarsely. |

| Reducer | What it does |
| --- | --- |
| `Join(name, color, flavor)` | Inserts or updates the caller's `Player` and places a `Position` at a spawn point. Rejects an empty or over-long name. |
| `Move(x, y, facing)` | Moves the caller. The server clamps to the plaza's bounds and to a maximum distance per call since `MovedAt` (decision 9). |
| `Say(text)` | Appends a `Chat` line; trims to the newest 200 rows *(the retention mechanism, a delete in the reducer or a scheduled reducer, is to choose when building)*. |
| `ClientConnected` / `ClientDisconnected` (lifecycle) | Set `Online`. A dropped socket fires `ClientDisconnected` after the heartbeat timeout (`LifecycleTests`), so a pulled cable greys a player out a few seconds late, not never. A player who disconnects stays in `Player` and greys out; their `Position` is deleted, so they vanish from the map. |

All three clients subscribe to all three tables whole (`SubscribeAll`). The plaza is one screen; an
area-of-interest example is a different, larger thing (see [Not in this phase](#not-in-this-phase)).

### The server: `Plaza.Server`

The `MelangeDB.Sample.Worker` host's composition, minus the greeter: `AddMelangeDb`, the tables and
reducers, `MapMelangeSocket`, health checks. Two additions:

- **A dev token endpoint** (decision 3). `POST /dev/token {"name": "..."}` mints a short-lived
  HS256 token against the sample's own dev issuer, as `DevIdentity` does today for the console
  sample. It is mapped only in Development and the README calls it a stand-in for an IdP. The
  browser then exchanges the token for a connect ticket (`useTicket: true`), so the JWT never sits
  in a URL and the signing key never leaves the server.
- **Static files** for the built `Plaza.Web`, so the browser client needs no second server.
  `Transport:SchemaEndpointEnabled` stays at its Development default, so `melange schema
  http://localhost:5310` works against the running sample.

Single node (decision 2). The same tables and reducers could run under the cluster sample's hub
and shard nodes, but that is a follow-up, not this phase.

### The clients

Every client does the same five things, which is the point of the example: get a token, connect,
`Join`, subscribe, then send `Move`s at a capped rate and draw what the cache holds.

| | Console (.NET) | Web (TypeScript) | Godot (.NET) |
| --- | --- | --- | --- |
| Library | `MelangeDB.Client` | `@melangedb/client` | `MelangeDB.Client` |
| Bindings | the CodeGen analyzer over `melange-schema.json` | `melange generate --lang ts` | the CodeGen analyzer over `melange-schema.json` |
| Dispatch | default (events on the receive path) | `dispatch: "manual"`, `frameTick()` from `requestAnimationFrame` | `DispatchMode.Manual`, `FrameTick()` from `_Process` |
| Drawing | an ASCII grid, redrawn on change | `<canvas>`, one circle and name per player | one sprite and `Label` per player |
| Motion | snaps to the newest row | `InterpolationBuffer`, linear between `from` and `to` | `InterpolationBuffer`, linear |
| Input | WASD, Enter to chat | WASD / arrows, a chat box | WASD / arrows, a `LineEdit` |
| Move rate | on key press | at most 15 calls/s while a key is held | at most 15 calls/s while a key is held |
| Extra | `--bot` walks randomly and says hello: fills the plaza, and drives the end-to-end test | none | none |

*(15 calls/s is the player move rate phase 37 cites for the game shape; whether a sample needs that
or 10 is a tuning choice.)*

**Console.** A small reuse of `MelangeDB.Sample.Client`'s pattern, with `FileTokenStore` so a
restarted console keeps its identity. Bot mode is the workhorse: `--bot --count 5` runs five
players in one process, which is how a person fills the plaza from one terminal and how CI checks
that clients see each other.

**Web.** Plain TypeScript compiled by `tsc` into ES modules and served by `Plaza.Server`. No
bundler and no framework: the client library has no dependencies, and an example with a bundler
config teaches the bundler. The generated `melange-bindings.ts` is committed, and CI checks it is
current (decision 6). The `@melangedb/client` import resolves to the repo's own
`clients/typescript` build *(guess: through a `file:` dependency or an import map; to choose when
building)*, so the example always tests `main`.

**Godot.** A Godot 4 .NET project whose one script node owns the connection: it sets
`DispatchMode.Manual`, calls `FrameTick` from `_Process`, and awaits reducers without blocking, the
two rules [CLIENT-BINDINGS.md](../CLIENT-BINDINGS.md) calls out (and that
[engine-integration-packages.md](../idea-bin/engine-integration-packages.md) names as the footguns a
package would own). The project targets `net10.0` to match `MelangeDB.Client` *(guess: Godot 4's
.NET SDK accepts a newer target framework than its own minimum; to check against the current
stable Godot, and against whether the export templates support it)*. It is **built** in CI with
`dotnet build` and **played** by hand (decision 7).

## Testing

- **One end-to-end test, on every PR** *(guess at cost: one server and a handful of clients for a
  few seconds)*. It starts `Plaza.Server` in-process the way the worker's host tests do, then:
  - two console bots (in-process, through the same code path as `--bot`);
  - one headless TypeScript client: the web client's non-drawing module run under Node, which the
    TypeScript client supports. Node is already in CI for `clients/typescript`.

  It passes when every client's cache holds every other client's `Player` and `Position` rows,
  each client sees another's `Move` arrive, a `Say` from each flavor reaches the other two, and a
  disconnected client's `Online` turns false everywhere.
- **Godot** is built, not run (decision 7). A broken Godot scene is caught by a person; a broken
  C# integration is caught by the build.
- **The manifest and the TS bindings are checked current**: CI regenerates both and fails on a
  diff, the way a stale manifest would otherwise fail at runtime by name.

## Done when

- `dotnet run` on the server and three clients of three flavors, started in any order, show the same
  plaza: every player visible to every other, moving smoothly in the web and Godot clients.
- The end-to-end test runs on every PR and checks cross-flavor visibility, chat and presence.
- `samples/multiplayer/README.md` gets someone from a fresh clone to three clients in a few commands,
  and the root README's samples list links it.
- Anything the example finds in either client or the server is fixed in this phase or filed, and
  recorded here, as phase 11 recorded what its port found.
- The standing conventions hold: any new configuration key in
  [CONFIGURATION.md](../CONFIGURATION.md), any new noun in [GLOSSARY.md](../GLOSSARY.md) *(none
  expected: this is a sample)*.

## Decisions (open; each has a leaning)

1. *Which client flavors.* **Settled 2026-12-08 (owner):** console .NET, browser TypeScript and
   Godot (.NET). Godot needs no library change and is the engine the C# client's threading
   documentation was written against. Unity is out: `MelangeDB.Client` targets `net10.0`, and Unity
   needs `netstandard2.1`, which is a library change larger than this phase. A Python or other
   client is out for the reasons in
   [additional-client-languages.md](../idea-bin/additional-client-languages.md).
2. *Single node or a cluster.* Leaning: single node. Every client sees one socket either way, so a
   cluster adds setup without showing anything new about clients. Running Plaza under the AppHost is
   a natural follow-up once the cluster sample's world and this one are worth merging.
3. *How a client gets an identity.* Leaning: a Development-only `POST /dev/token` on the server, as
   above. Not a signing key in the browser, even a sample's, because samples get copied.
4. *Where it lives.* Leaning: `samples/multiplayer/` with short project names, because it is several
   projects that only make sense together. The alternative is four more flat
   `MelangeDB.Sample.*` folders.
5. *Phase or plain sample.* Leaning: a phase in road-to-0.7, because it adds a CI test and is
   expected to find defects across clients, and that finding is worth a written record.
6. *Generated TypeScript bindings: committed or built.* Leaning: committed, with a CI freshness
   check, so a person can read the web client without running the CLI first.
7. *Godot in CI.* Leaning: build only. Running a headless Godot in CI means downloading the editor
   in every run, for a client whose library code the end-to-end test already covers through the
   console bots.
8. *Name.* Leaning: Plaza. Any short, generic place name works; it must not be the name of the
   reference workload's game.
9. *Movement authority.* Leaning: the server validates every `Move` (bounds and a maximum step),
   so the example shows the reducer as the authority rather than trusting the client. That is two
   checks in one reducer, not an anti-cheat system.

## Not in this phase

- **Area-of-interest subscriptions.** A bigger world with "players near me" is the shape
  [area-of-interest-subscriptions.md](../idea-bin/area-of-interest-subscriptions.md) describes;
  this example is one screen and subscribes whole tables. It would be a natural second example, and
  a second consumer for that idea's trigger.
- **Engine packages.** The Godot client is example code that follows the documented rules, not a
  package. If writing it shows the rules are easy to get wrong, that is evidence for the
  [engine-integration-packages](../idea-bin/engine-integration-packages.md) trigger, and goes there.
- **Unity**, for the target-framework reason in decision 1.
- **Hosting it anywhere.** The example runs locally and on a LAN. A public demo server is
  operations work with its own auth and abuse questions.

## Guesses to verify

| Guess | How to check |
| --- | --- |
| Godot 4's .NET SDK builds a project that targets `net10.0`, and its export templates run it | Build a minimal Godot project against `MelangeDB.Client` with the current stable Godot |
| The web client can import the repo's `clients/typescript` build without a bundler | Try a `file:` dependency and an import map |
| The end-to-end test fits in a PR run's budget | Time it on CI |
| 15 move calls/s per player is right for a sample | Play it |

## Ordering

Independent of phase 41. Within the phase: the server and the console bots first, with the
end-to-end test; then the web client and its headless half in the test; then Godot.
