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
  share `shards`, unless the shards are [in Azure storage](#withazureblobshardstorage-and-withazurefilesshardstorage).

### `WithPostgres(database)`

Sets `MelangeDb:Postgres:ConnectionString` on every node, those added before the call and after it,
from the database resource's connection string, and makes each node wait for the database to be
healthy. Any resource with a connection string works: `AddPostgres(...).AddDatabase(...)`, or
`AddConnectionString(...)` for a database Aspire does not run.

What a node does with the connection string is the host's choice. MelangeDB's Postgres tier belongs
on the hub, which owns the Global tables it projects: register `AddPostgres()` there and not on the
shard nodes, which hold no backplane tables and would otherwise share the hub's applier checkpoint.

### `WithAzureBlobShardStorage` and `WithAzureFilesShardStorage`

```csharp
cluster.WithAzureBlobShardStorage(storage, container: null, prefix: null);
cluster.WithAzureFilesShardStorage(storage, share: null, prefix: null);
```

Beta. Keeps the shards in Azure Blob Storage or an Azure Files share
([CLUSTERING.md](CLUSTERING.md#shards-on-azure-blob-storage-not-shipped-in-060)) instead of a directory the shard
nodes share. `storage` is any resource with a connection string, so the package has no Azure
dependency. Every node, those added before the call and after it, gets:

| Key | Value |
| --- | --- |
| `Cluster:ShardStorage` | `AzureBlob` or `AzureFiles` |
| `Cluster:{AzureBlob or AzureFiles}:ServiceUri` | the account's endpoint, when the connection string is one; otherwise empty |
| `Cluster:{AzureBlob or AzureFiles}:ConnectionString` | the connection string, when it carries a key; otherwise empty |
| `Cluster:AzureBlob:Container` | `container`; else the container the connection string names (`AddBlobContainer`); else `melange-shards` |
| `Cluster:AzureFiles:Share` | `share`, else `melange-shards` |
| `Cluster:{AzureBlob or AzureFiles}:Prefix` | `prefix`, when given |
| `Cluster:ShardDataPath` | on a shard node, `{data}/{name}/shards`: a working copy of its own, never shared |

Each node also waits for `storage`, as for the database: for an emulator, until it is healthy. The
hub gets no `ShardDataPath`. The other driver settings (`MinAppendIntervalMs`,
`Cluster:AzureFiles:SegmentBytes`) come from the node project's configuration, or a `WithEnvironment`.

Which of `ServiceUri` and `ConnectionString` the account goes in is decided from the connection
string's value when each node starts, since only then is it known. The other is set empty, so a
value in the node's own configuration cannot make two. What Aspire 13.6.5's resources write:

| Resource | Connection string | Becomes |
| --- | --- | --- |
| `AddAzureStorage(…).RunAsEmulator().AddBlobs(…)` | `DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=…;BlobEndpoint=…` | `ConnectionString` |
| `AddAzureStorage(…).AddBlobs(…)`, provisioned | `https://{account}.blob.core.windows.net/` | `ServiceUri`, signed in with `DefaultAzureCredential` |
| `AddBlobContainer(…, "world")` | either of the above, then `;ContainerName=world` (provisioned: `Endpoint=https://…;ContainerName=world`) | as above, and `Container = world` |
| `AddConnectionString(…)` | whatever is configured: an `http(s)` URI, or a connection string | `ServiceUri` or `ConnectionString` |

Aspire 13.6.5 has no Azure Files resource, and Azure Files has no emulator, so Files takes
`AddConnectionString`: `https://{account}.file.core.windows.net` for an identity, or an account's
connection string. A connection string that names a blob container is refused for Files, and one
whose container differs from `container`, for blobs. Either is found as the node starts: the AppHost
logs the reason and the node does not start.

A cluster has one shard storage: a second call throws. So does a call in publish mode
([below](#the-run-mode-limit)). See [Shards in Azure storage](#shards-in-azure-storage) for the
whole setup, including the line the node project needs.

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
| `Cluster:ShardStorage`, `Cluster:AzureBlob:*` or `Cluster:AzureFiles:*` | after `WithAzureBlobShardStorage` or `WithAzureFilesShardStorage` |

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
| `Cluster:ShardDataPath` | `{data}/shards`, the same on every shard node; with shard storage in Azure, `{data}/{name}/shards`, its own |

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

[Shard storage in Azure](#shards-in-azure-storage) removes the shared directory, but not the rest of
what a deployed cluster needs, which the integration does not set up for any target: every shard
node reaching the hub's node-link port across hosts, the gateway reaching each shard node's public
address, and the cluster secret held as a deployment secret. Deploying from Aspire is a separate
decision ([phase 39](road-to-0.6/plan-phase-39.md#decisions), decision 5), so with shard storage
publishing still refuses: `AddShardNode` says what is missing, and `WithAzureBlobShardStorage` and
`WithAzureFilesShardStorage` throw too, since a published hub alone has no use for them.

A `WithShardDataVolume(...)` for a user who has a shared volume, deployment targets, a client-side
integration package, and dashboard commands (drain a shard node, take a backup) are not built; the
[phase 38 plan](road-to-0.6/plan-phase-38.md#decisions-settled-2026-11-28-every-leaning-taken) says
why.

## Shards in Azure storage

Not shipped: both drivers are built from source, not published. With [Azure Blob](CLUSTERING.md#shards-on-azure-blob-storage-not-shipped-in-060) or
[Azure Files](CLUSTERING.md#shards-on-azure-files-not-shipped) shard storage, each shard node needs only a
directory of its own, and the storage fences a former owner. It takes a call in the AppHost and a
registration in the node project.

**In the AppHost**, the storage and one call, before or after the nodes:

```csharp
// Azure Blob on the Azurite emulator (needs Aspire.Hosting.Azure.Storage and Docker):
var blobs = builder.AddAzureStorage("storage").RunAsEmulator().AddBlobs("blobs");
var cluster = builder.AddMelangeCluster("world").WithPostgres(postgres)
    .WithAzureBlobShardStorage(blobs, container: "world-shards");
```

or, for Azure Files, on a real share that already exists (there is no emulator):

```csharp
var files = builder.AddConnectionString("shard-files");   // ConnectionStrings:shard-files
var cluster = builder.AddMelangeCluster("world").WithPostgres(postgres)
    .WithAzureFilesShardStorage(files, share: "world-shards");
```

Without `RunAsEmulator()`, `AddAzureStorage` provisions an account in your subscription when the
AppHost runs (Aspire's Azure provisioning settings), and the nodes sign in with
`DefaultAzureCredential`, which needs **Storage Blob Data Contributor** on it. Files with an identity
needs **Storage File Data Privileged Contributor** on the share
([CLUSTERING.md](CLUSTERING.md#shards-on-azure-files-not-shipped)).

**In the node project**, the driver, on the hub and on every shard node. The integration sets
configuration only; it cannot register a service in another process, and a node asked for
`AzureBlob` without the registration fails at startup:

```csharp
var shardStorage = builder.Configuration.GetValue("MelangeDb:Cluster:ShardStorage", ShardStorageKind.FileSystem);
builder.Services.AddMelangeDb(melange =>
{
    melange.AddTablesFrom(typeof(Explorer).Assembly) /* ... */;
    if (shardStorage == ShardStorageKind.AzureBlob)
        melange.UseAzureBlobShardStorage();       // MelangeDB.Storage.Azure
    else if (shardStorage == ShardStorageKind.AzureFiles)
        melange.UseAzureFilesShardStorage();
});
```

Choosing by the setting, as the sample does, keeps one project for either storage. Register one
driver only: both register the same service, and the first wins.

The cluster refuses a node whose storage differs from the hub's, and the integration gives every node
the same, so a node added any other way, or overridden with `WithEnvironment`, is turned away rather
than run against another place. What each node gets is
[above](#withazureblobshardstorage-and-withazurefilesshardstorage).

## The sample

`samples/MelangeDB.Sample.AppHost` runs Postgres, a hub and two shard nodes of
`samples/MelangeDB.Sample.ClusterHost`: a small game with one spatial table (`Explorer`), a hub-side
`Home` table the shard strategy reads, and a Replicated notice board.

```
dotnet run --project samples/MelangeDB.Sample.AppHost
```

It needs Docker for Postgres. `Sample:DataPath` moves the nodes' data (the end-to-end test gives each
run a fresh folder). `Sample:ShardStorage=AzureBlob` keeps the shards in Azure Blob Storage on the
Azurite emulator, a second container, through `WithAzureBlobShardStorage`; the cluster host
registers the driver when `MelangeDb:Cluster:ShardStorage` asks for it. Unset, the shards are on disk
and nothing but Postgres runs in Docker:

```
dotnet run --project samples/MelangeDB.Sample.AppHost -- --Sample:ShardStorage=AzureBlob
```

The sample console client is written against the worker sample's schema, not this one, so the AppHost
does not start it.

Its end-to-end tests (`tests/MelangeDB.Aspire.Hosting.Tests`, category `EndToEnd`) start the AppHost
through Aspire's testing host and wait for every node to be healthy. The first calls a reducer through
the gateway on each shard node, checks that a notice written on the hub is read on both, and that the
hub's `Home` rows reach Postgres. The second runs with `Sample:ShardStorage=AzureBlob`: four players
step as fast as they are answered, spread over both shard nodes, while `shard-a`'s process is killed.
Once the players it served are answered again, by `shard-b`, each player's step count must be at
least the steps acknowledged to it and at most those attempted. They run nightly and before a release
publishes (`.github/workflows/compat.yml`, job `aspire`), not on pull requests, where the
integration's model tests run instead.
