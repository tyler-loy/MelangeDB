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
    /// Beta. Keeps the cluster's shards in Azure Blob Storage (<c>MelangeDb:Cluster:ShardStorage = AzureBlob</c>)
    /// on every node, those added before and after this call alike: the account from
    /// <paramref name="storage"/>'s connection string, the container and prefix, and on each shard node
    /// a <c>ShardDataPath</c> of its own (a working copy, never shared) instead of the shared one. Each
    /// node waits for <paramref name="storage"/>. The node project must also call
    /// <c>UseAzureBlobShardStorage()</c> from <c>MelangeDB.Storage.Azure</c>, on the hub and every shard
    /// node; the integration cannot.
    /// </summary>
    /// <param name="cluster">The cluster.</param>
    /// <param name="storage">
    /// Any resource with a connection string: <c>AddAzureStorage(…).AddBlobs(…)</c> or
    /// <c>AddBlobContainer(…)</c> from <c>Aspire.Hosting.Azure.Storage</c>, with or without
    /// <c>RunAsEmulator()</c>, or <c>AddConnectionString(…)</c>. An endpoint URI becomes
    /// <c>Cluster:AzureBlob:ServiceUri</c> (a managed identity); a connection string with a key becomes
    /// <c>Cluster:AzureBlob:ConnectionString</c>. A container named in the connection string
    /// (<c>ContainerName=</c>, as <c>AddBlobContainer</c> writes it) becomes <c>Container</c>.
    /// </param>
    /// <param name="container">The blob container; by default the one the connection string names, else <c>melange-shards</c>.</param>
    /// <param name="prefix">A name prefix inside the container, so several clusters can share it; by default none.</param>
    /// <exception cref="InvalidOperationException">The cluster already has shard storage, or the AppHost is publishing.</exception>
    public static IResourceBuilder<MelangeClusterResource> WithAzureBlobShardStorage<TStorage>(
        this IResourceBuilder<MelangeClusterResource> cluster, IResourceBuilder<TStorage> storage, string? container = null, string? prefix = null)
        where TStorage : IResourceWithConnectionString =>
        WithShardStorage(cluster, ShardStorageSettings.AzureBlob, storage, container, prefix);

    /// <summary>
    /// Beta. Keeps the cluster's shards in an Azure Files share, reached through its REST API
    /// (<c>MelangeDb:Cluster:ShardStorage = AzureFiles</c>), on every node, those added before and
    /// after this call alike: the account from <paramref name="storage"/>'s connection string, the share
    /// and prefix, and on each shard node a <c>ShardDataPath</c> of its own instead of the shared one.
    /// Each node waits for <paramref name="storage"/>. The share must exist: the driver never creates
    /// one. The node project must also call <c>UseAzureFilesShardStorage()</c> from
    /// <c>MelangeDB.Storage.Azure</c>, on the hub and every shard node.
    /// </summary>
    /// <param name="cluster">The cluster.</param>
    /// <param name="storage">
    /// Any resource with a connection string, usually <c>AddConnectionString(…)</c>: Aspire 13.6 has no
    /// Azure Files resource, and Azure Files no emulator. An endpoint URI
    /// (<c>https://{account}.file.core.windows.net</c>) becomes <c>Cluster:AzureFiles:ServiceUri</c>; a
    /// connection string with a key becomes <c>Cluster:AzureFiles:ConnectionString</c>.
    /// </param>
    /// <param name="share">The file share; by default <c>melange-shards</c>.</param>
    /// <param name="prefix">A directory inside the share, so several clusters can share it; by default none.</param>
    /// <exception cref="InvalidOperationException">The cluster already has shard storage, or the AppHost is publishing.</exception>
    public static IResourceBuilder<MelangeClusterResource> WithAzureFilesShardStorage<TStorage>(
        this IResourceBuilder<MelangeClusterResource> cluster, IResourceBuilder<TStorage> storage, string? share = null, string? prefix = null)
        where TStorage : IResourceWithConnectionString =>
        WithShardStorage(cluster, ShardStorageSettings.AzureFiles, storage, share, prefix);

    private static IResourceBuilder<MelangeClusterResource> WithShardStorage<TStorage>(
        IResourceBuilder<MelangeClusterResource> cluster, string kind, IResourceBuilder<TStorage> storage, string? place, string? prefix)
        where TStorage : IResourceWithConnectionString
    {
        ArgumentNullException.ThrowIfNull(cluster);
        ArgumentNullException.ThrowIfNull(storage);
        if (place is not null)
            ArgumentException.ThrowIfNullOrWhiteSpace(place, kind == ShardStorageSettings.AzureBlob ? "container" : "share");
        if (cluster.Resource.ShardStorageSettings is { } existing)
        {
            throw new InvalidOperationException(
                $"Cluster '{cluster.Resource.Name}' already keeps its shards in {existing.Kind} ('{existing.Storage.Resource.Name}'); " +
                "every node of a cluster uses one shard storage.");
        }

        if (cluster.ApplicationBuilder.ExecutionContext.IsPublishMode)
        {
            throw new InvalidOperationException(
                $"MelangeDB cluster '{cluster.Resource.Name}' cannot be published with {kind} shard storage. Shard storage removes " +
                "the shared directory that kept shard nodes from being published, but deploying a cluster from Aspire is not " +
                "built: every shard node must reach the hub's node-link port, the gateway must reach each shard node's public " +
                "address, and the cluster secret must be a deployment secret, on a real target (phase 39, decision 5). " +
                "MelangeDB.Aspire.Hosting supports run mode only. See docs/ASPIRE.md.");
        }

        cluster.Resource.ShardStorageSettings = new ShardStorageSettings(
            kind, (IResourceBuilder<IResourceWithConnectionString>)storage, place, string.IsNullOrEmpty(prefix) ? null : prefix);
        foreach (var node in cluster.Resource.NodeBuilders)
            node.WaitFor(cluster.Resource.ShardStorageSettings.Storage);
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
    /// <c>PublicAddress</c> as its own HTTP endpoint, a <c>ShardDataPath</c> (the cluster's shared one,
    /// or its own with shard storage in Azure), and a wait for the hub. The host maps
    /// <c>MapMelangeShardSockets()</c> and <see cref="HealthCheckPath"/>.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The AppHost is publishing (shard nodes need storage every one of them can reach, which a
    /// generated deployment does not provide, and a deployed cluster's node link, secret and public
    /// addresses are not set up), or no hub has been added yet.
    /// </exception>
    public static IResourceBuilder<ProjectResource> AddShardNode<TProject>(
        this IResourceBuilder<MelangeClusterResource> cluster, [ResourceName] string name)
        where TProject : IProjectMetadata, new()
    {
        ArgumentNullException.ThrowIfNull(cluster);
        if (cluster.ApplicationBuilder.ExecutionContext.IsPublishMode)
        {
            throw new InvalidOperationException(
                $"MelangeDB shard node '{name}' cannot be published. On a filesystem, shard nodes need storage that every " +
                "shard node can read and write (MelangeDb:Cluster:ShardDataPath), because a shard's next owner opens the same " +
                "directory, and a generated deployment provides none. Shard storage in Azure (WithAzureBlobShardStorage, " +
                "WithAzureFilesShardStorage) removes that need, but deploying a cluster is still not built: the node link " +
                "between hosts, the gateway's route to each shard node's public address, and the secret as a deployment " +
                "secret (phase 39, decision 5). MelangeDB.Aspire.Hosting supports run mode only; deploy shard nodes yourself. " +
                "See docs/ASPIRE.md.");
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
        {
            // Read when the node starts, so shard storage set after this call still gives the node
            // a directory of its own, and a WithEnvironment after this call still wins.
            var resource = cluster.Resource;
            node.WithEnvironment(context => context.EnvironmentVariables[ConfigKeys.ShardDataPath] = resource.ShardDataPathOf(name));
        }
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

        // The storage keys are read when the node starts, so a node added before WithAzure*ShardStorage
        // gets them too, in this callback's place: a WithEnvironment after AddHub or AddShardNode wins.
        var resource = cluster.Resource;
        node.WithEnvironment(context => ApplyShardStorage(context, resource.ShardStorageSettings));
        if (cluster.Resource.ShardStorageSettings is { } storage)
            node.WaitFor(storage.Storage);
        cluster.Resource.AddNode(node);
        return node;
    }

    private static void ApplyShardStorage(EnvironmentCallbackContext context, ShardStorageSettings? storage)
    {
        if (storage is null)
            return;

        var env = context.EnvironmentVariables;
        env[ConfigKeys.ShardStorage] = storage.Kind;
        env[storage.Key("ServiceUri")] = new ShardStorageValue(storage, "ServiceUri");
        env[storage.Key("ConnectionString")] = new ShardStorageValue(storage, "ConnectionString");
        env[storage.Key(storage.PlaceName)] = storage.Kind == ShardStorageSettings.AzureBlob
            ? new ShardStorageValue(storage, "Container")
            : storage.Place ?? ShardStorageSettings.DefaultPlace;
        if (storage.Prefix is { } prefix)
            env[storage.Key("Prefix")] = prefix;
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
        public const string ShardStorage = "MelangeDb__Cluster__ShardStorage";
        public const string AzureBlobServiceUri = "MelangeDb__Cluster__AzureBlob__ServiceUri";
        public const string AzureBlobConnectionString = "MelangeDb__Cluster__AzureBlob__ConnectionString";
        public const string AzureBlobContainer = "MelangeDb__Cluster__AzureBlob__Container";
        public const string AzureBlobPrefix = "MelangeDb__Cluster__AzureBlob__Prefix";
        public const string AzureFilesServiceUri = "MelangeDb__Cluster__AzureFiles__ServiceUri";
        public const string AzureFilesConnectionString = "MelangeDb__Cluster__AzureFiles__ConnectionString";
        public const string AzureFilesShare = "MelangeDb__Cluster__AzureFiles__Share";
        public const string AzureFilesPrefix = "MelangeDb__Cluster__AzureFiles__Prefix";
    }
}
