using MelangeDB.Cluster;
using MelangeDB.Core;
using MelangeDB.Server;
using MelangeDB.Storage.Azure;
using MelangeDB.Storage.Postgres;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace MelangeDB.Sample.ClusterHost;

/// <summary>
/// One executable for every node. <c>MelangeDb:Cluster:Role</c> decides which: the hub maps its
/// own socket and the gateway clients connect to; a shard node maps the shard sockets the gateway
/// reaches it on. Everything else (names, the secret, addresses, data paths) is configuration,
/// which the Aspire sample AppHost sets per node.
/// </summary>
public static class WorldHost
{
    public static WebApplication Build(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);
        builder.AddServiceDefaults();

        var role = builder.Configuration.GetValue("MelangeDb:Cluster:Role", ClusterRole.None);
        var postgres = builder.Configuration["MelangeDb:Postgres:ConnectionString"];
        var shardStorage = builder.Configuration.GetValue("MelangeDb:Cluster:ShardStorage", ShardStorageKind.FileSystem);

        builder.Services.AddDevJwtAuthentication();
        builder.Services.AddMelangeDb(melange =>
        {
            melange
                .AddTablesFrom(typeof(Explorer).Assembly)
                .AddReducersFrom(typeof(WorldReducers).Assembly);

            // The Postgres tier projects the hub's Global tables. Shard nodes hold none, so only
            // the hub runs an applier; one applier per Postgres schema is also what its
            // checkpoint expects.
            if (role != ClusterRole.Shard && !string.IsNullOrEmpty(postgres))
                melange.AddPostgres();

            // Shards in Azure need the driver registered on the hub and on every shard node. The
            // AppHost sets Cluster:ShardStorage and the account (WithAzureBlobShardStorage) but
            // cannot register a service in this process, so the host picks the driver by the
            // setting, and one executable serves either storage.
            if (shardStorage == ShardStorageKind.AzureBlob)
                melange.UseAzureBlobShardStorage();
            else if (shardStorage == ShardStorageKind.AzureFiles)
                melange.UseAzureFilesShardStorage();
        });
        builder.Services.AddWorld();
        builder.Services.AddMelangeCluster();

        var app = builder.Build();
        app.UseWebSockets();
        app.MapDefaultEndpoints();
        if (role == ClusterRole.Shard)
        {
            app.MapMelangeShardSockets();
        }
        else
        {
            app.MapMelangeSocket();
            if (role == ClusterRole.Hub)
                app.MapMelangeGateway();
        }

        return app;
    }
}
