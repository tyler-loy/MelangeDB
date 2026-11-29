using Aspire.Hosting.ApplicationModel;

// Aspire's convention: hosting integrations put their extension methods in Aspire.Hosting, so an
// AppHost needs no extra using.
namespace Aspire.Hosting;

/// <summary>
/// Adds a MelangeDB cluster (a hub and its shard nodes) to an Aspire AppHost. Each method sets the
/// ordinary <c>MelangeDb:*</c> configuration keys as environment variables, which the dashboard
/// shows and a later <c>WithEnvironment</c> overrides. See docs/ASPIRE.md.
/// </summary>
public static class MelangeClusterBuilderExtensions
{
    /// <summary>The hub's node-link endpoint: the TCP port shard nodes connect to (<c>MelangeDb:Cluster:NodeListenPort</c>).</summary>
    public const string NodeLinkEndpointName = "node-link";

    /// <summary>Every node's HTTP endpoint: the gateway on the hub, the shard sockets on a shard node.</summary>
    public const string HttpEndpointName = "http";

    /// <summary>The path each node's health check probes. Aspire's service defaults map it.</summary>
    public const string HealthCheckPath = "/health";

    /// <summary>
    /// Adds a cluster: a generated secret parameter (<c>{name}-secret</c>), and a data directory
    /// under which each node gets its own folder and the shard nodes share <c>shards</c>.
    /// </summary>
    /// <param name="builder">The AppHost's builder.</param>
    /// <param name="name">The cluster's resource name.</param>
    /// <param name="dataPath">
    /// The data directory; relative paths resolve against the AppHost project's directory. The
    /// default is <c>data/{name}</c> there. Run mode only: in publish mode no paths are set.
    /// </param>
    public static IResourceBuilder<MelangeClusterResource> AddMelangeCluster(
        this IDistributedApplicationBuilder builder, [ResourceName] string name, string? dataPath = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrEmpty(name);

        // 32 letters and digits: about 190 bits, and nothing a shell or a connection string would
        // need escaped. Not persisted: all nodes of one run share it, and nothing durable is keyed
        // by it, so a new one per run costs nothing. Configure Parameters:{name}-secret to pin one.
        var secret = builder.AddParameter(
            $"{name}-secret",
            new GenerateParameterDefault { MinLength = 32, Special = false },
            secret: true);

        var root = Path.GetFullPath(dataPath ?? Path.Combine("data", name), builder.AppHostDirectory);
        var cluster = builder.AddResource(new MelangeClusterResource(name, secret, root))
            .WithInitialState(new CustomResourceSnapshot
            {
                ResourceType = "MelangeCluster",
                State = KnownResourceStates.Running,
                Properties = [new("melange.data", root)],
            })
            .ExcludeFromManifest();
        secret.WithParentRelationship(cluster);
        return cluster;
    }

    /// <summary>
    /// Points every node's <c>MelangeDb:Postgres:ConnectionString</c> at <paramref name="database"/>
    /// (nodes added before and after this call alike), and makes each node wait for it. The hosts
    /// decide what to do with it; MelangeDB's Postgres tier belongs on the hub.
    /// </summary>
    public static IResourceBuilder<MelangeClusterResource> WithPostgres<TDatabase>(
        this IResourceBuilder<MelangeClusterResource> cluster, IResourceBuilder<TDatabase> database)
        where TDatabase : IResourceWithConnectionString
    {
        ArgumentNullException.ThrowIfNull(cluster);
        ArgumentNullException.ThrowIfNull(database);
        if (cluster.Resource.PostgresBuilder is not null)
            throw new InvalidOperationException($"Cluster '{cluster.Resource.Name}' already has a Postgres database.");

        cluster.Resource.PostgresBuilder = (IResourceBuilder<IResourceWithConnectionString>)database;
        foreach (var node in cluster.Resource.NodeBuilders)
            ApplyPostgres(node, cluster.Resource.PostgresBuilder);
        return cluster;
    }

    /// <summary>
    /// Adds the hub: <c>Role = Hub</c>, <c>NodeName = </c><paramref name="name"/>, the secret, its
    /// own data folders, an HTTP endpoint (the gateway clients connect to), and a TCP endpoint
    /// named <see cref="NodeLinkEndpointName"/> bound to <c>MelangeDb:Cluster:NodeListenPort</c>.
    /// The host maps <c>MapMelangeSocket()</c>, <c>MapMelangeGateway()</c> and <see cref="HealthCheckPath"/>.
    /// </summary>
    public static IResourceBuilder<ProjectResource> AddHub<TProject>(
        this IResourceBuilder<MelangeClusterResource> cluster, [ResourceName] string name)
        where TProject : IProjectMetadata, new()
    {
        ArgumentNullException.ThrowIfNull(cluster);
        if (cluster.Resource.HubBuilder is { } existing)
        {
            throw new InvalidOperationException(
                $"Cluster '{cluster.Resource.Name}' already has a hub ('{existing.Resource.Name}'); a MelangeDB cluster has exactly one.");
        }

        var hub = AddNode<TProject>(cluster, name, "Hub")
            .WithEndpoint(name: NodeLinkEndpointName, scheme: "tcp", env: ConfigKeys.NodeListenPort);
        cluster.Resource.HubBuilder = hub;
        return hub;
    }

    /// <summary>
    /// Adds <paramref name="count"/> shard nodes as separate resources named
    /// <c>{prefix}-a</c>, <c>{prefix}-b</c>, and so on, each as <see cref="AddShardNode{TProject}"/>
    /// describes. Separate resources rather than replicas: every shard node needs its own
    /// <c>NodeName</c> and its own address the gateway reaches directly.
    /// </summary>
    public static IReadOnlyList<IResourceBuilder<ProjectResource>> AddShardNodes<TProject>(
        this IResourceBuilder<MelangeClusterResource> cluster, string prefix, int count)
        where TProject : IProjectMetadata, new()
    {
        ArgumentNullException.ThrowIfNull(cluster);
        ArgumentException.ThrowIfNullOrEmpty(prefix);
        ArgumentOutOfRangeException.ThrowIfLessThan(count, 1);
        return [.. Enumerable.Range(0, count).Select(i => cluster.AddShardNode<TProject>($"{prefix}-{Suffix(i)}"))];
    }

    /// <summary>
    /// Adds one shard node: <c>Role = Shard</c>, <c>NodeName = </c><paramref name="name"/>, the
    /// secret, its own data folders, <c>HubAddress</c> as the hub's node-link <c>host:port</c>,
    /// <c>PublicAddress</c> as its own HTTP endpoint, the cluster's shared <c>ShardDataPath</c>,
    /// and a wait for the hub. The host maps <c>MapMelangeShardSockets()</c> and <see cref="HealthCheckPath"/>.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The AppHost is publishing (shard nodes need storage every one of them can reach, which a
    /// generated deployment does not provide), or no hub has been added yet.
    /// </exception>
    public static IResourceBuilder<ProjectResource> AddShardNode<TProject>(
        this IResourceBuilder<MelangeClusterResource> cluster, [ResourceName] string name)
        where TProject : IProjectMetadata, new()
    {
        ArgumentNullException.ThrowIfNull(cluster);
        if (cluster.ApplicationBuilder.ExecutionContext.IsPublishMode)
        {
            throw new InvalidOperationException(
                $"MelangeDB shard node '{name}' cannot be published. Shard nodes need storage that every shard node can " +
                "read and write (MelangeDb:Cluster:ShardDataPath), because a shard's next owner opens the same directory, " +
                "and a generated deployment provides none. MelangeDB.Aspire.Hosting supports run mode only, where the nodes " +
                "share a folder on this machine; deploy shard nodes on a volume they all mount. See docs/ASPIRE.md.");
        }

        var hub = cluster.Resource.HubBuilder
            ?? throw new InvalidOperationException(
                $"Add the hub to cluster '{cluster.Resource.Name}' (AddHub) before shard node '{name}': a shard node needs the hub's node-link address.");

        var node = AddNode<TProject>(cluster, name, "Shard");
        var link = hub.GetEndpoint(NodeLinkEndpointName);
        node.WithEnvironment(
                ConfigKeys.HubAddress,
                ReferenceExpression.Create($"{link.Property(EndpointProperty.Host)}:{link.Property(EndpointProperty.Port)}"))
            .WithEnvironment(ConfigKeys.PublicAddress, node.GetEndpoint(HttpEndpointName))
            .WaitFor(hub);
        if (cluster.ApplicationBuilder.ExecutionContext.IsRunMode)
            node.WithEnvironment(ConfigKeys.ShardDataPath, cluster.Resource.ShardDataPath);
        return node;
    }

    private static IResourceBuilder<ProjectResource> AddNode<TProject>(
        IResourceBuilder<MelangeClusterResource> cluster, string name, string role)
        where TProject : IProjectMetadata, new()
    {
        // No launch profile: its fixed applicationUrl would give every node of one project the
        // same port. Aspire allocates one per node and passes it in ASPNETCORE_URLS.
        var node = cluster.ApplicationBuilder
            .AddProject<TProject>(name, static options => options.ExcludeLaunchProfile = true)
            .WithHttpEndpoint(name: HttpEndpointName)
            .WithHttpHealthCheck(HealthCheckPath)
            .WithParentRelationship(cluster)
            .WithEnvironment(ConfigKeys.Role, role)
            .WithEnvironment(ConfigKeys.NodeName, name)
            .WithEnvironment(ConfigKeys.Secret, cluster.Resource.SecretParameter);

        if (cluster.ApplicationBuilder.ExecutionContext.IsRunMode)
        {
            var own = Path.Combine(cluster.Resource.DataPath, name);
            node.WithEnvironment(ConfigKeys.CommitLogPath, Path.Combine(own, "log"))
                .WithEnvironment(ConfigKeys.HotStorePath, Path.Combine(own, "hot"))
                .WithEnvironment(ConfigKeys.DeadLetterPath, Path.Combine(own, "deadletter"));
        }

        if (cluster.Resource.PostgresBuilder is { } postgres)
            ApplyPostgres(node, postgres);
        cluster.Resource.AddNode(node);
        return node;
    }

    private static void ApplyPostgres(
        IResourceBuilder<ProjectResource> node, IResourceBuilder<IResourceWithConnectionString> database) =>
        node.WithEnvironment(ConfigKeys.PostgresConnectionString, database).WaitFor(database);

    /// <summary>a, b, … z, aa, ab, …: spreadsheet column names, so any count gets distinct names.</summary>
    internal static string Suffix(int index)
    {
        var letters = new Stack<char>();
        for (var n = index + 1; n > 0; n = (n - 1) / 26)
            letters.Push((char)('a' + ((n - 1) % 26)));
        return new string([.. letters]);
    }

    /// <summary>
    /// The configuration keys this integration sets, as environment variables. Each is documented
    /// in docs/CONFIGURATION.md under its <c>MelangeDb:</c> name.
    /// </summary>
    internal static class ConfigKeys
    {
        public const string Role = "MelangeDb__Cluster__Role";
        public const string NodeName = "MelangeDb__Cluster__NodeName";
        public const string Secret = "MelangeDb__Cluster__Secret";
        public const string NodeListenPort = "MelangeDb__Cluster__NodeListenPort";
        public const string HubAddress = "MelangeDb__Cluster__HubAddress";
        public const string PublicAddress = "MelangeDb__Cluster__PublicAddress";
        public const string ShardDataPath = "MelangeDb__Cluster__ShardDataPath";
        public const string CommitLogPath = "MelangeDb__CommitLog__Path";
        public const string HotStorePath = "MelangeDb__HotStore__Path";
        public const string DeadLetterPath = "MelangeDb__Events__DeadLetterPath";
        public const string PostgresConnectionString = "MelangeDb__Postgres__ConnectionString";
    }
}
