// A hub and two shard nodes of the sample game host, with Postgres, in one `dotnet run`. The
// dashboard shows every node's MelangeDB spans and metrics, and the environment each method set.
// Clients connect to the hub's gateway: ws://{hub http endpoint}/gateway. See docs/ASPIRE.md.
var builder = DistributedApplication.CreateBuilder(args);

var postgres = builder.AddPostgres("postgres").AddDatabase("melange");

// Sample:DataPath moves the nodes' data elsewhere (the end-to-end test gives each run a fresh
// folder); unset, it is data/world under this project, which git ignores.
var cluster = builder.AddMelangeCluster("world", builder.Configuration["Sample:DataPath"])
    .WithPostgres(postgres);

cluster.AddHub<Projects.MelangeDB_Sample_ClusterHost>("hub");
cluster.AddShardNodes<Projects.MelangeDB_Sample_ClusterHost>("shard", count: 2);

builder.Build().Run();
