# Aspire

`MelangeDB.Aspire.Hosting` runs a MelangeDB cluster from an [Aspire](https://aspire.dev) AppHost: a
hub, shard nodes and Postgres from one `dotnet run`, with every node's MelangeDB spans and metrics in
the Aspire dashboard. It is an AppHost package. The nodes are your own host project, unchanged: the
integration only sets the configuration keys [CLUSTERING.md](CLUSTERING.md) and
[CONFIGURATION.md](CONFIGURATION.md) document, as environment variables.

It supports run mode (local development) only. See [The run-mode limit](#the-run-mode-limit).

## Setup

The AppHost references the package and the node project:

```xml
<Project Sdk="Aspire.AppHost.Sdk/13.6.5">
  <ItemGroup>
    <PackageReference Include="Aspire.Hosting.PostgreSQL" Version="13.6.5" />
    <PackageReference Include="MelangeDB.Aspire.Hosting" Version="0.6.0" />
    <ProjectReference Include="..\Game\Game.csproj" />
  </ItemGroup>
</Project>
```

and describes the cluster:

```csharp
var builder = DistributedApplication.CreateBuilder(args);
var postgres = builder.AddPostgres("postgres").AddDatabase("melange");

var cluster = builder.AddMelangeCluster("world").WithPostgres(postgres);
cluster.AddHub<Projects.Game>("hub");
cluster.AddShardNodes<Projects.Game>("shard", count: 2);

builder.Build().Run();
```

MelangeDB is built and tested against Aspire 13.6.5, the version pinned as `AspireVersion` in
`Directory.Build.props`.

One project serves as every node. It reads `MelangeDb:Cluster:Role` and maps what that role serves:

```csharp
var builder = WebApplication.CreateBuilder(args);
builder.AddServiceDefaults();
var role = builder.Configuration.GetValue("MelangeDb:Cluster:Role", ClusterRole.None);

builder.Services.AddMelangeDb(melange => melange.AddTablesFrom(typeof(Explorer).Assembly) /* ... */);
builder.Services.AddSingleton<IShardStrategy>(/* your strategy */);
builder.Services.AddMelangeCluster();

var app = builder.Build();
app.UseWebSockets();
app.MapDefaultEndpoints();                 // /health and /alive
if (role == ClusterRole.Shard)
    app.MapMelangeShardSockets();
else
{
    app.MapMelangeSocket();
    app.MapMelangeGateway();
}
app.Run();
```

Clients connect to the hub's gateway: `ws://{hub's http endpoint}/gateway`. The dashboard shows the
endpoint.

### Telemetry

Aspire's `ServiceDefaults` project is yours, so the integration ships none. Add MelangeDB's source and
meter to it, beside the template's own instrumentation:

```csharp
builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics.AddMelangeDbInstrumentation())
    .WithTracing(tracing => tracing.AddMelangeDbInstrumentation());
```

`AddMelangeDbInstrumentation()` is in `MelangeDB.OpenTelemetry` ([OBSERVABILITY.md](OBSERVABILITY.md)).
The template's `UseOtlpExporter()` then sends both to the dashboard, which the AppHost points every
node at, under the node's own resource name.

### Health

Each node gets an HTTP health check on `/health`, which Aspire's service defaults map. MelangeDB
registers its checks (`melange-log`, `melange-applier`, `melange-shard`, `melange-capacity`, ...) into
the same health check service, so `/health` reports them. A shard node's `melange-shard` check is
unhealthy until it has registered with the hub, so a healthy shard node is one the hub can place
shards on. The template maps `/health` in Development only; map it yourself if you run the AppHost in
another environment.

## What each method sets

Every key below is an environment variable (`MelangeDb__Cluster__Role` for
`MelangeDb:Cluster:Role`), visible on the resource in the dashboard.

### `AddMelangeCluster(name, dataPath = null)`

Adds a cluster resource. It runs nothing; the nodes nest under it in the dashboard.

- **The secret:** a secret parameter named `{name}-secret`, generated at startup (32 letters and
  digits) unless `Parameters:{name}-secret` is configured. Every node gets it as
  `MelangeDb:Cluster:Secret`. It is not persisted: nothing durable depends on it, and all nodes of
  one run share one value.
- **The data directory:** `dataPath`, resolved against the AppHost project's directory, by default
  `data/{name}` there. Each node keeps its own data in a folder named after it, and the shard nodes
  share `shards`.

### `WithPostgres(database)`

Sets `MelangeDb:Postgres:ConnectionString` on every node, those added before the call and after it,
from the database resource's connection string, and makes each node wait for the database to be
healthy. Any resource with a connection string works: `AddPostgres(...).AddDatabase(...)`, or
`AddConnectionString(...)` for a database Aspire does not run.

What a node does with the connection string is the host's choice. MelangeDB's Postgres tier belongs
on the hub, which owns the Global tables it projects: register `AddPostgres()` there and not on the
shard nodes, which hold no backplane tables and would otherwise share the hub's applier checkpoint.

### `AddHub<TProject>(name)`

Adds the hub as a project resource, without the project's launch profile (its fixed port would be
every node's port), and sets:

| Key | Value |
| --- | --- |
| `Cluster:Role` | `Hub` |
| `Cluster:NodeName` | `name` |
| `Cluster:Secret` | the cluster's secret parameter |
| `Cluster:NodeListenPort` | the target port of a TCP endpoint named `node-link` |
| `CommitLog:Path`, `HotStore:Path`, `Events:DeadLetterPath` | `{data}/{name}/log`, `/hot`, `/deadletter` |
| `Postgres:ConnectionString` | the database's, after `WithPostgres` |

It also adds an HTTP endpoint named `http` (Aspire passes its port in `ASPNETCORE_URLS`), which
serves the gateway, and the `/health` check. A cluster has one hub; a second `AddHub` throws.

### `AddShardNodes<TProject>(prefix, count)` and `AddShardNode<TProject>(name)`

`AddShardNodes` adds `count` shard nodes named `{prefix}-a`, `{prefix}-b`, and so on (after `z`, `aa`).
They are separate resources, not replicas of one: replicas share a name, sit behind one
load-balancing address, and cannot have fixed target ports, while every shard node needs its own
`NodeName` and an address the gateway reaches directly. `AddShardNode` adds one, for a node you want
to configure differently. Each shard node gets the hub's keys above with `Role = Shard`, and:

| Key | Value |
| --- | --- |
| `Cluster:HubAddress` | the hub's `node-link` endpoint as `host:port` |
| `Cluster:PublicAddress` | its own `http` endpoint's URL |
| `Cluster:ShardDataPath` | `{data}/shards`, the same on every shard node |

and waits for the hub to be healthy before it starts. Add the hub first: a shard node needs its
address, and `AddShardNode` throws without one.

## Overriding

A `WithEnvironment` after the integration's call wins, because Aspire applies environment callbacks
in order:

```csharp
cluster.AddShardNodes<Projects.Game>("shard", count: 2)[1]
    .WithEnvironment("MelangeDb__Cluster__ReplicaResidency", "Paged");
```

Settings the integration does not touch (heartbeats, rebalancing, residency, ...) come from the
node project's own configuration as usual.

## The run-mode limit

A shard's directory must be reachable by whichever node owns the shard next
([CLUSTERING.md](CLUSTERING.md#node-roles-hub-and-shard)), so every shard node shares one
`ShardDataPath`. In run mode every node is a process on one machine, and a folder under the AppHost
meets that trivially.

A deployment needs storage every shard node can read and write, which a generated manifest does not
provide. So publishing (`aspire publish`, or any `--operation publish`) with shard nodes **refuses**:
`AddShardNode` throws, naming `ShardDataPath` and the shared-storage requirement. A hub alone
publishes, with no local paths written. Deploy shard nodes yourself, on a volume they all mount.

### Shards on Azure Blob storage

> **Not shipped in 0.6.0.** The Azure Blob shard storage driver is not published in 0.6.0: under
> load its commit wait starves the thread pool
> ([CLUSTERING.md](CLUSTERING.md#shards-on-azure-blob-storage-not-shipped-in-060)).
> Everything below needs `MelangeDB.Storage.AzureBlob` built from source. The Aspire methods for it
> are written but frozen, unmerged, until the commit path is fixed.

[Azure Blob shard storage](CLUSTERING.md#shards-on-azure-blob-storage-not-shipped-in-060) removes the
shared-directory requirement, but the integration does not set it up: `WithShardStorage(blobs)`
is step 5 of [phase 39](road-to-0.6/plan-phase-39.md#aspire) and is not in 0.6.0. Every shard node the
integration adds gets the shared `{data}/shards` and the default `FileSystem` storage.

To try Azure storage under an AppHost from source, reference the driver project and call
`UseAzureBlobShardStorage()` in the node project (hub and shard nodes alike), and override with
`WithEnvironment` on the hub and on every shard node:

| Key | Value |
| --- | --- |
| `MelangeDb__Cluster__ShardStorage` | `AzureBlob`, the same on every node |
| `MelangeDb__Cluster__AzureBlob__ServiceUri` or `__ConnectionString` | the account, the same on every node |
| `MelangeDb__Cluster__AzureBlob__Container` | the container, the same on every node |
| `MelangeDb__Cluster__ShardDataPath` | a directory **of each node's own**; with `AzureBlob` it is a working copy and must not be shared |

The cluster refuses a node whose storage differs from the hub's, so a node you forget to override
is turned away rather than run against the shared folder. **Publishing still refuses shard nodes**,
with or without these settings: the check is in `AddShardNode`, and deploying from Aspire is a
separate decision (phase 39's decision 5).

A `WithShardDataVolume(...)` for a user who has such a volume, deployment targets, a client-side
integration package, and dashboard commands (drain a shard node, take a backup) are not built; the
[phase 38 plan](road-to-0.6/plan-phase-38.md#decisions-settled-2026-11-28-every-leaning-taken) says
why.

## The sample

`samples/MelangeDB.Sample.AppHost` runs Postgres, a hub and two shard nodes of
`samples/MelangeDB.Sample.ClusterHost`: a small game with one spatial table (`Explorer`), a hub-side
`Home` table the shard strategy reads, and a Replicated notice board.

```
dotnet run --project samples/MelangeDB.Sample.AppHost
```

It needs Docker for Postgres. `Sample:DataPath` moves the nodes' data (the end-to-end test gives each
run a fresh folder). The sample console client is written against the worker sample's schema, not
this one, so the AppHost does not start it.

Its end-to-end test (`tests/MelangeDB.Aspire.Hosting.Tests`, category `EndToEnd`) starts the AppHost
through Aspire's testing host, waits for every node to be healthy, calls a reducer through the
gateway on each shard node, checks that a notice written on the hub is read on both, and that the
hub's `Home` rows reach Postgres. It runs nightly and before a release publishes
(`.github/workflows/compat.yml`, job `aspire`), not on pull requests, where the integration's model
tests run instead.
