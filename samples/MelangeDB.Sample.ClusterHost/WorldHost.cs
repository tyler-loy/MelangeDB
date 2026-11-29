using MelangeDB.Cluster;
using MelangeDB.Core;
using MelangeDB.Server;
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
