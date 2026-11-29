# Phase 38: an Aspire integration

**Status:** built 2026-11-28 ([below](#built-2026-11-28)): step 0 as its own change, steps 1 and 2
after it. The decisions below were all settled on 2026-11-28, when the owner took every leaning.
The owner asked for it after an outside review suggested it. It is additive work, not 0.6's
pay-down theme, but it is small enough to ship with 0.6.

## Why

MelangeDB's pitch is a library inside your own .NET host: full DI, `IConfiguration`, OpenTelemetry.
Standing up a cluster shows the cost of that freedom. A hub and two shard nodes are three processes
of the same host, each with a role, a node name, a shared cluster secret, a node-link port, the
hub's address, its own public address, a shared shard data directory, and usually a Postgres
connection string. [CLUSTERING.md](../CLUSTERING.md) documents every key. Getting all of them
consistent by hand is the first hour of anyone's evaluation.

Aspire is where .NET teams already go to wire up multi-process applications with Postgres and
telemetry. An integration turns that hour into:

```csharp
var builder = DistributedApplication.CreateBuilder(args);
var pg = builder.AddPostgres("pg").AddDatabase("melange");

var cluster = builder.AddMelangeCluster("world").WithPostgres(pg);
cluster.AddHub<Projects.Game>("hub");
cluster.AddShardNodes<Projects.Game>("shard", count: 2);

builder.Build().Run();
```

That is one `dotnet run`, with the dashboard showing every node's MelangeDB spans and metrics.

The names above are the shape, not a commitment. Step 1 checks them against current Aspire.

## What exists, and one gap found while planning

- **Configuration:** every cluster setting is an ordinary `MelangeDb:Cluster:*` key
  ([CONFIGURATION.md](../CONFIGURATION.md)), so environment variables (`MelangeDb__Cluster__Role`,
  and so on) are all an integration needs to set. No product change is required to be
  Aspire-configurable.
- **Health checks:** MelangeDB registers `melange-log`, `melange-applier`, `melange-retention`, and on a
  cluster the shard and capacity checks. The host maps them, and Aspire's service defaults map
  `/health` and `/alive`, which `WaitFor` uses.
- **Telemetry:** the engine and the server publish under one `ActivitySource` and one `Meter`,
  both named `MelangeDB` (`EngineTelemetry.SourceName`).
- **The gap: `MelangeDB.OpenTelemetry` has no code.** The project holds only its `.csproj`, and git
  history shows it never had a source file. Its package description and
  [OBSERVABILITY.md](../OBSERVABILITY.md) both tell users to call `AddMelangeDbInstrumentation()` on
  their tracer and meter builders. That method does not exist: the package has been published empty
  since it first shipped, and following the docs fails to compile. This is a bug on its own,
  independent of Aspire. It is step 0 below, because Aspire's service defaults need exactly this
  method.

## Design

### Step 0: `AddMelangeDbInstrumentation()` (a fix, shippable on its own)

Two extension methods in `MelangeDB.OpenTelemetry`, on `TracerProviderBuilder` and
`MeterProviderBuilder`. They add the `MelangeDB` source and meter, and nothing else: exporters stay
the host's choice. Two tests: spans and a metric from a reducer call reach an in-memory exporter
through each method. Docs: the OBSERVABILITY.md snippet then compiles as written. A CHANGELOG
**Fixed** entry says the 0.5 packages shipped without it. It can ship in a 0.5.x patch if the
owner wants it sooner.

### Step 1: `MelangeDB.Aspire.Hosting` (the AppHost package)

A new package for the AppHost project, depending on `Aspire.Hosting`. The `Aspire.Hosting.*`
prefix is Microsoft's, so third-party integrations use their own prefix. It models a cluster as
a parent resource that its node resources reference:

- **`AddMelangeCluster(name)`** creates the cluster's shared pieces:
  - the cluster secret, an Aspire secret parameter with a generated default, so nothing is checked
    in;
  - the shard data directory (see "Shared shard storage");
  - an optional `WithPostgres(database)`, which sets `MelangeDb:Postgres:ConnectionString` on every
    node from the database resource's connection string.
- **`AddHub<TProject>(name)`** adds a project resource and sets on it:
  - `Cluster:Role = Hub`, the secret, and `NodeName = name`;
  - a named TCP endpoint for the node link (`Cluster:NodeListenPort` bound to it).

  It also maps the gateway's client websocket endpoint as the resource's HTTP endpoint.
- **`AddShardNodes<TProject>(prefix, count)`** adds **`count` separate project resources**
  (`shard-a`, `shard-b`, …), not one resource with replicas, because Aspire's `WithReplicas` doesn't
  fit a shard node:
  - **replicas share one name**, while every shard node needs a unique `Cluster:NodeName`;
  - **replicas sit behind a load-balancing proxy**, while the gateway must reach each node's
    own `PublicAddress`;
  - **replicas can't use fixed target ports.**

  Each node gets:
  - `Role = Shard`, the secret, and its own name;
  - `HubAddress` as `host:port`, built from the hub's node-link endpoint (a `ReferenceExpression`
    over the endpoint's host and port);
  - `PublicAddress` from its own HTTP endpoint, and `ShardDataPath`;
  - `WaitFor(hub)`.
- **Telemetry:** nothing extra. The node projects use the AppHost's service defaults, which call
  step 0's method. The Aspire templates' `ServiceDefaults` project is the user's, so the integration
  documents the one line to add rather than shipping a service-defaults package of its own.

Everything the integration sets is visible as environment variables in the dashboard, and anything
can be overridden with an ordinary `WithEnvironment` after it.

### Shared shard storage

A shard node's directory must be reachable by whichever node owns it next
([CLUSTERING.md](../CLUSTERING.md#node-roles-hub-and-shard)), so all shard nodes share one
`ShardDataPath`.

- **In run mode (local development)** every node is a process on the same machine, so the
  integration gives them one folder under the AppHost's working directory. That is phase 09's
  shared-storage assumption, met trivially.
- **In publish mode (deployment)** this is the hard part. Kubernetes and Azure Container Apps make
  a volume that every replica can read and write possible but awkward, and a platform without one
  is exactly the reopening trigger of
  [idea-bin/object-storage-driver.md](../idea-bin/object-storage-driver.md).

The first version supports run mode only (decision 2).

### Step 2: a sample

`samples/MelangeDB.Sample.AppHost` and a small game host, `samples/MelangeDB.Sample.ClusterHost`,
with one spatial table, a reducer and a Replicated table. The AppHost starts:
- Postgres;
- the hub and two shard nodes;
- the existing `MelangeDB.Sample.Client`, pointed at the gateway.

The dashboard then shows every node's MelangeDB spans and metrics, and the client's calls crossing
shards.

## Test plan

- **Step 0:** the two exporter tests above.
- **Step 1, unit:** build the application model with Aspire's testing builder and assert each
  resource's environment: roles, unique node names, the hub address expression, public addresses,
  the shared secret parameter, Postgres wiring, and `WaitFor`. No processes are started.
- **Step 1, end to end:** start the sample AppHost through Aspire's testing host. Wait for every
  node to report healthy, call a reducer on each shard through the gateway, and check that a
  Replicated row written on the hub is read on both shards. This starts several processes and
  Postgres, so it runs where the other multi-process suites run: nightly, beside the compatibility
  suite, not on every PR (decision 4).
- **Publish mode:** generating a manifest with a shard node refuses as decision 2 says, with the
  message pointing at the shared-storage requirement.

## The changes, in order

1. Step 0, `AddMelangeDbInstrumentation()`, with its tests and docs, as its own PR.
2. Verify the API names against the current Aspire release: the parameter-default API, endpoint
   reference expressions, project resource helpers (`AddProject<T>` against `AddDotnetProject`),
   and the testing builder. Then pin the Aspire version in one place.
3. `MelangeDB.Aspire.Hosting`: resources, wiring, unit tests, and the package added to `PACKABLE`
   and to the package list in [RELEASING.md](../RELEASING.md).
4. The sample AppHost and host, and the end-to-end test.
5. Docs:
   - a new `docs/ASPIRE.md` (setup, what each method sets, overriding, the run-mode limit);
   - README, CLUSTERING, GLOSSARY and OBSERVABILITY updates;
   - a CHANGELOG entry.

## Decisions (settled 2026-11-28: every leaning taken)

1. *Package name.* Settled: `MelangeDB.Aspire.Hosting`. It follows the convention third-party
   hosting integrations use, and keeps the door open for a client-side `MelangeDB.Aspire` later
   if one is ever needed. Today nothing needs one, because MelangeDB runs inside the host and the
   host's own service defaults cover it.
2. *Publish mode in the first version.* Settled: run mode only. Generating a deployment manifest
   with shard nodes refuses, and says the nodes need storage every shard node can reach. A
   `WithShardDataVolume(...)` escape hatch, for a user who has a shared volume, can follow when
   someone deploys with one. Deployment without shared storage waits on the object-storage
   driver's trigger.
3. *Ship step 0 sooner.* Settled: yes, as its own PR now, and in a 0.5.x patch if the owner wants
   one. It is a bug fix for a documented method that does not exist.
4. *Where the end-to-end test runs.* Settled: nightly with the compatibility suite, plus on the
   release workflow before `publish`. It does not run on every PR: it starts Postgres and several
   processes.
5. *Dashboard commands.* Aspire lets an integration add commands to a resource's menu in the
   dashboard, such as drain this shard node or take a backup. Settled: not in the first version.
   They are useful, but they are product surface over operations that already have endpoints. Add
   them when someone asks.

## Built (2026-11-28)

As designed above, with these specifics. The user-facing description is [ASPIRE.md](../ASPIRE.md).

- **Aspire 13.6.5**, the newest stable release at least two weeks old (17.0.0 was ten days old). It
  is pinned once, as `AspireVersion` in `Directory.Build.props`. The AppHost SDK's version cannot
  come from a property, so the sample AppHost writes it in its `Sdk` attribute and a build target
  fails when it differs from `AspireVersion`. The AppHost sets `AspireUseCliBundle=false` (and
  silences `ASPIRE010`), so DCP and the dashboard come from NuGet and a build needs no Aspire CLI.
- **The API names, checked against 13.6.5.** `AddProject<TProject>` is current (there is no
  `AddDotnetProject`; `AddCSharpApp` is for file-based apps). The secret is
  `AddParameter(name, new GenerateParameterDefault { MinLength = 32, Special = false }, secret: true)`.
  The hub's address is `ReferenceExpression.Create($"{link.Property(EndpointProperty.Host)}:{link.Property(EndpointProperty.Port)}")`;
  13.6 also has `EndpointProperty.HostAndPort`, but the explicit expression is what the plan named
  and reads plainly in the dashboard. The node-link endpoint is
  `WithEndpoint(name: "node-link", scheme: "tcp", env: "MelangeDb__Cluster__NodeListenPort")`, which
  binds the listener to the endpoint's target port.
- **The cluster resource** is a plain `Resource` with an initial `Running` state, excluded from the
  manifest; the nodes and the secret parameter are its children in the dashboard.
- **What the plan left implicit, settled in the build.** Every node also gets its own
  `CommitLog:Path`, `HotStore:Path` and `Events:DeadLetterPath` under the cluster's data directory,
  since nodes of one project otherwise share `./data` and its log locks. Nodes are added without the
  project's launch profile (`ExcludeLaunchProfile`), because its fixed port would be every node's.
  Each node gets an HTTP health check on `/health`, which is what makes `WaitFor(hub)` wait for a
  listening hub rather than a started process, and what lets a caller wait for a shard node to have
  registered (its `melange-shard` check is unhealthy until then). `WithPostgres` takes any
  connection-string resource and also waits for it. In publish mode no local paths are set, so a
  hub alone publishes; `AddShardNode` refuses (`InvalidOperationException`) at the call. Shard names
  run `a` to `z` and then `aa`, so any count gets distinct names.
- **The sample host** (`MelangeDB.Sample.ClusterHost`) is one executable for every role: the hub
  maps its socket and the gateway, a shard node maps the shard sockets. Its tables are `Explorer`
  (Partitioned by chunk, spatial strategy, 4 by 4 chunk blocks), `Home` (Global and projected to
  Postgres; the strategy's session locator reads it) and `Notice` (Replicated). It registers the
  Postgres tier on the hub only: shard nodes hold no backplane tables, and one applier checkpoint
  per Postgres schema is what the tier expects. Its `ServiceDefaults.cs` is the template's
  telemetry and health half, with `AddMelangeDbInstrumentation()` on both builders.
- **The sample console client is not in the AppHost.** It is generated from the worker sample's
  schema (`Visitor`, `Greet`), so against the cluster host it would fail on its first subscription.
  The end-to-end test is the cluster's client instead.
- **No configuration key** was added. `Sample:DataPath` is the sample AppHost's own setting.

**Tests.** `tests/MelangeDB.Aspire.Hosting.Tests`, 21 tests. `ClusterModelTests` (20) build a model
without starting anything and run each resource's environment callbacks, comparing the unresolved
values: the hub's role, name, secret and node-link endpoint bound to `NodeListenPort`; three shard
nodes' distinct names, the hub address expression `{hub.bindings.node-link.host}:{hub.bindings.node-link.port}`
and each one's own public endpoint; one shared `ShardDataPath` and per-node data paths; `WaitFor(hub)`
(waiting for healthy), the health checks and the parent relationships; `WithPostgres` before and after
the nodes, and no connection string without it; a later `WithEnvironment` winning; the generated
secret parameter; a shard node before the hub and a second hub refused; publish mode refusing shard
nodes with the shared-storage message, and writing no local paths for a hub; the suffix sequence (7
cases); and the sample AppHost's model, read through Aspire's testing builder. The model tests use
a plain `DistributedApplication.CreateBuilder`, because the testing builder starts from an AppHost
entry point and these models are the tests' own. The end-to-end test (category `EndToEnd`) starts
the sample AppHost through `DistributedApplicationTestingBuilder`, waits for the hub and both shard
nodes to be healthy, posts a notice on the hub through the gateway, and spawns players in blocks
until a `Step` reducer has run on both `shard-a` and `shard-b`, each reading the notice from its own
Replicated copy; then it checks the hub's `Home` rows in Postgres. It takes about 23 seconds locally
and passed four runs in a row. The PR job runs the model tests (the project is in
`CI_TEST_PROJECTS`, and the filter excludes `EndToEnd`); `compat.yml`'s new `aspire` job runs the
end-to-end test nightly and, through ci.yml's `compat` job, before `publish`.

**Mutation checks** (restored after): dropping `WaitFor(hub)` fails the wait test; giving every node
the cluster's name fails the hub, shard-name and sample-model tests; skipping the publish-mode
refusal fails the publish test.

**Found while building:** the gateway opens the blocks a player borders as soon as the player
attaches (the approach pre-open), so with two nodes and fewest-shards placement, the main blocks
along one row all landed on one node. The end-to-end test therefore tries blocks in two rows rather
than predicting placement. The sample's first chunk decoder also did not sign-extend, so a block
west or south of the origin decoded to the wrong shard; it does now.

## Not built here

- Deployment to Kubernetes or Azure Container Apps (decision 2).
- A client integration package (decision 1).
- Dashboard commands (decision 5).
- An object-storage log driver: it stays in the idea bin, and this phase's publish-mode refusal is
  the evidence its trigger needs.
