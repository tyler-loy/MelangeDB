using System.Globalization;
using System.Net;
using System.Reflection;
using MelangeDB;
using MelangeDB.Cluster;
using MelangeDB.Compat.Host;
using MelangeDB.Core;
using MelangeDB.Server;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

// One cluster process for the rolling-upgrade suite: a hub (with the gateway) or a shard node,
// configured entirely from the command line, so the driver can start the same role from either
// version's build. It announces READY once Kestrel listens, and stops gracefully when its standard
// input closes: the driver's "stop this process" works the same on every platform.
//
//   --role hub|shard --name <node> --data <cluster root> --http-port <port>
//   hub:   --node-port <port>              (the node-link listener)
//   shard: --hub <host:port>               (where to dial the hub's node link)
//   any:   --set Key=Value                 (repeatable; an extra MelangeDb setting)
var options = ParseArgs(args);
var role = options.Value("role") switch
{
    "hub" => ClusterRole.Hub,
    "shard" => ClusterRole.Shard,
    var other => throw new ArgumentException($"--role must be hub or shard, not '{other}'."),
};
var name = options.Value("name");
var root = options.Value("data");
var httpPort = int.Parse(options.Value("http-port"), CultureInfo.InvariantCulture);
var nodeRoot = Path.Combine(root, name);

var settings = new Dictionary<string, string?>
{
    ["MelangeDb:CommitLog:Path"] = Path.Combine(nodeRoot, "log"),
    ["MelangeDb:HotStore:Path"] = Path.Combine(nodeRoot, "hot"),
    ["MelangeDb:Events:DeadLetterPath"] = Path.Combine(nodeRoot, "deadletter"),
    ["MelangeDb:Cluster:Role"] = role.ToString(),
    ["MelangeDb:Cluster:NodeName"] = name,
    ["MelangeDb:Cluster:Secret"] = "melange-compat-cluster-secret",
    ["MelangeDb:Cluster:ShardSpanCheck"] = "Always",
    ["MelangeDb:Cluster:HeartbeatIntervalMs"] = "200",

    // Long enough that a hub restart (a process start, a few seconds) never costs a node its
    // lease; the suite upgrades by draining a node first, so nothing waits on failure detection.
    ["MelangeDb:Cluster:FailureTimeoutMs"] = "15000",

    // Shared storage for shard logs (what a drain's destination recovers from), node-local
    // scratch for their hot stores.
    ["MelangeDb:Cluster:ShardDataPath"] = Path.Combine(root, "shards"),
    ["MelangeDb:Cluster:LocalScratchPath"] = Path.Combine(nodeRoot, "scratch"),
    ["MelangeDb:Cluster:BorderBandChunks"] = "2",
    ["MelangeDb:Cluster:HandoffMarginChunks"] = "1",
    ["MelangeDb:Cluster:HandoffMinIntervalMs"] = "500",
    ["MelangeDb:Backup:Enabled"] = "true",
};
if (role == ClusterRole.Hub)
{
    settings["MelangeDb:Cluster:NodeListenPort"] = options.Value("node-port");
}
else
{
    settings["MelangeDb:Cluster:HubAddress"] = options.Value("hub");
    settings["MelangeDb:Cluster:PublicAddress"] = $"http://127.0.0.1:{httpPort}";
}

foreach (var pair in options.Values("set"))
{
    var split = pair.IndexOf('=', StringComparison.Ordinal);
    settings["MelangeDb:" + pair[..split]] = pair[(split + 1)..];
}

var version = typeof(MelangeEngine).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? "unknown";

var builder = WebApplication.CreateBuilder();
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(static console =>
{
    console.SingleLine = true;
    console.TimestampFormat = "HH:mm:ss.fff ";
});
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Logging.AddFilter("MelangeDB", LogLevel.Information);
builder.WebHost.ConfigureKestrel(kestrel =>
    kestrel.Listen(IPAddress.Loopback, httpPort, static listen => listen.Protocols = HttpProtocols.Http1));
builder.Configuration.AddInMemoryCollection(settings);
builder.Services.AddAuthentication().AddJwtBearer(jwt =>
{
    jwt.TokenValidationParameters = new Microsoft.IdentityModel.Tokens.TokenValidationParameters
    {
        ValidIssuer = CompatTokens.Issuer,
        ValidateAudience = false,
        IssuerSigningKey = new Microsoft.IdentityModel.Tokens.SymmetricSecurityKey(
            System.Text.Encoding.UTF8.GetBytes(CompatTokens.SigningKey)),
        RoleClaimType = "role",
    };
});
builder.Services.AddMelangeDb(melange => melange
    .AddTablesFrom(typeof(PlayerPos).Assembly)
    .AddReducersFrom(typeof(CompatReducers).Assembly)
    .AddProducersFrom(typeof(CompatProducers).Assembly)
    .AddEventHandler<NoteWrittenHandler>());
builder.Services.AddSingleton<IShardStrategy>(static provider => new SpatialShardStrategy(
    provider.GetRequiredService<SchemaRegistry>(),
    new SpatialGeometry
    {
        BlockWidthChunks = Chunks.BlockW,
        BlockHeightChunks = Chunks.BlockH,
        DecodeChunk = Chunks.At,
    },
    static session => new ShardKey(
        session.HubDb.Find<PlayerShardMap>(session.Identity)?.Shard
        ?? SpatialShardStrategy.ShardOfBlock(0, 0).Value),
    provider.GetRequiredService<Microsoft.Extensions.Options.IOptionsMonitor<MelangeDbOptions>>()));
builder.Services.AddSingleton<IHandoffSet, CompatHandoffSet>();
builder.Services.AddSingleton<IMigrationAnchors, CompatAnchors>();
builder.Services.AddSingleton<IShardTransferListener>(static provider => new CompatTransferListener(provider));
builder.Services.AddMelangeCluster();

var app = builder.Build();
app.UseWebSockets();
if (role == ClusterRole.Hub)
{
    app.MapMelangeSocket();
    app.MapMelangeGateway();
    MapHubControl(app);
}
else
{
    app.MapMelangeShardSockets();
}

app.MapGet("/compat/version", () => Results.Json(new { version, role = role.ToString(), name }));

await app.StartAsync();
Console.WriteLine($"VERSION {version}");
Console.WriteLine("READY");

// The driver closes standard input to stop this process: a graceful host stop, bounded, because
// the gateway's client sockets only close when their clients do.
await Console.In.ReadToEndAsync();
using (var bounded = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
{
    try
    {
        await app.StopAsync(bounded.Token);
    }
    catch (OperationCanceledException)
    {
    }
}

await app.DisposeAsync();
Console.WriteLine("STOPPED");
return 0;

// The hub's control surface for the driver: the ownership map and membership, shard creation, and
// the operator drain. Everything goes through public API, so it compiles against either version.
static void MapHubControl(WebApplication app)
{
    var coordinator = app.Services.GetRequiredService<MelangeClusterCoordinator>();
    var membership = app.Services.GetRequiredService<IMembershipStore>();
    app.MapGet("/compat/state", () => Results.Json(new
    {
        nodes = membership.Nodes().Select(static n => new { name = n.NodeName, alive = n.Alive }),
        shards = coordinator.OwnershipMap().Select(static a => new
        {
            shard = a.Shard.Value.ToString(CultureInfo.InvariantCulture),
            node = a.NodeName,
            token = a.FencingToken,
            originator = (int)a.Originator,
            replica = a.ReplicaNode,
        }),
    }));
    app.MapPost("/compat/ensure-block", (int bx, int by) =>
    {
        var shard = SpatialShardStrategy.ShardOfBlock(bx, by);
        coordinator.EnsureShard(shard);
        return Results.Json(new { shard = shard.Value.ToString(CultureInfo.InvariantCulture) });
    });
    app.MapPost("/compat/drain/{shard}", async (string shard, string? to, CancellationToken ct) =>
    {
        try
        {
            await coordinator.DrainShardAsync(new ShardKey(ulong.Parse(shard, CultureInfo.InvariantCulture)), to, ct);
            return Results.Ok();
        }
        catch (Exception exception) when (exception is InvalidOperationException or NodeLinkException or TimeoutException)
        {
            return Results.Problem(exception.Message, statusCode: StatusCodes.Status409Conflict);
        }
    });
}

static Options ParseArgs(string[] args)
{
    var values = new List<(string Key, string Value)>();
    for (var i = 0; i < args.Length; i++)
    {
        if (!args[i].StartsWith("--", StringComparison.Ordinal) || i + 1 >= args.Length)
            throw new ArgumentException($"Unexpected argument '{args[i]}'.");
        values.Add((args[i][2..], args[++i]));
    }

    return new Options(values);
}

internal sealed record Options(List<(string Key, string Value)> All)
{
    public string Value(string key) =>
        All.LastOrDefault(p => p.Key == key).Value ?? throw new ArgumentException($"--{key} is required.");

    public IEnumerable<string> Values(string key) => All.Where(p => p.Key == key).Select(static p => p.Value);
}
