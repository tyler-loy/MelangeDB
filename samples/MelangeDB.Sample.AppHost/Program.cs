// A hub and two shard nodes of the sample game host, with Postgres, in one `dotnet run`. The
// dashboard shows every node's MelangeDB spans and metrics, and the environment each method set.
// Clients connect to the hub's gateway: ws://{hub http endpoint}/gateway. See docs/ASPIRE.md.
var builder = DistributedApplication.CreateBuilder(args);

var postgres = builder.AddPostgres("postgres").AddDatabase("melange");

// Sample:DataPath moves the nodes' data elsewhere (the end-to-end test gives each run a fresh
// folder); unset, it is data/world under this project, which git ignores.
var cluster = builder.AddMelangeCluster("world", builder.Configuration["Sample:DataPath"])
    .WithPostgres(postgres);

// Sample:ShardStorage=AzureBlob keeps the shards in Azure Blob Storage, on the Azurite emulator (a
// second container), instead of a folder every shard node shares. Unset, the shards are on disk.
// The node project registers the driver itself (WorldHost: UseAzureBlobShardStorage).
switch (builder.Configuration["Sample:ShardStorage"])
{
    case null or "" or "FileSystem":
        break;
    case "AzureBlob":
        var blobs = builder.AddAzureStorage("storage").RunAsEmulator().AddBlobs("blobs");
        cluster.WithAzureBlobShardStorage(blobs, container: "world-shards");
        break;
    case var other:
        throw new InvalidOperationException($"Sample:ShardStorage is '{other}'; the sample runs FileSystem (the default) or AzureBlob.");
}

cluster.AddHub<Projects.MelangeDB_Sample_ClusterHost>("hub");
cluster.AddShardNodes<Projects.MelangeDB_Sample_ClusterHost>("shard", count: 2);

builder.Build().Run();
