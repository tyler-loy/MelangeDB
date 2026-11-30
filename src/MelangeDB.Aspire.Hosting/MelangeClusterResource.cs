namespace Aspire.Hosting.ApplicationModel;

/// <summary>
/// A MelangeDB cluster in an Aspire application model: the pieces its nodes share. It runs nothing
/// itself; the hub and shard nodes are ordinary project resources, nested under it in the
/// dashboard. Created by <see cref="MelangeClusterBuilderExtensions.AddMelangeCluster"/>.
/// </summary>
public sealed class MelangeClusterResource : Resource
{
    private readonly List<IResourceBuilder<ProjectResource>> _nodes = [];

    internal MelangeClusterResource(string name, IResourceBuilder<ParameterResource> secret, string dataPath)
        : base(name)
    {
        SecretParameter = secret;
        DataPath = dataPath;
    }

    /// <summary>
    /// The cluster secret (<c>MelangeDb:Cluster:Secret</c> on every node): a secret parameter named
    /// <c>{cluster}-secret</c>, generated at startup unless <c>Parameters:{cluster}-secret</c> is
    /// configured.
    /// </summary>
    public ParameterResource Secret => SecretParameter.Resource;

    /// <summary>
    /// The directory every node's own data lives under, one folder per node, in run mode. By
    /// default <c>data/{cluster}</c> under the AppHost project's directory.
    /// </summary>
    public string DataPath { get; }

    /// <summary>
    /// The one directory every shard node roots its shards under (<c>MelangeDb:Cluster:ShardDataPath</c>)
    /// while the cluster keeps its shards on a filesystem. Shared on purpose: a shard's next owner
    /// opens the same directory. With <see cref="ShardStorage"/> set, each shard node gets a working
    /// directory of its own instead (<see cref="ShardDataPathOf"/>).
    /// </summary>
    public string ShardDataPath => Path.Combine(DataPath, "shards");

    /// <summary>The hub, once <see cref="MelangeClusterBuilderExtensions.AddHub{TProject}"/> has added it.</summary>
    public ProjectResource? Hub => HubBuilder?.Resource;

    /// <summary>The database every node's <c>MelangeDb:Postgres:ConnectionString</c> points at, if any.</summary>
    public IResourceWithConnectionString? Postgres => PostgresBuilder?.Resource;

    /// <summary>
    /// The storage account the shards live in, after
    /// <see cref="MelangeClusterBuilderExtensions.WithAzureBlobShardStorage"/> or
    /// <see cref="MelangeClusterBuilderExtensions.WithAzureFilesShardStorage"/>; <see langword="null"/>
    /// while the shards are on a filesystem.
    /// </summary>
    public IResourceWithConnectionString? ShardStorage => ShardStorageSettings?.Storage.Resource;

    /// <summary>
    /// <c>MelangeDb:Cluster:ShardStorage</c> on every node: <c>FileSystem</c>, <c>AzureBlob</c> or
    /// <c>AzureFiles</c>.
    /// </summary>
    public string ShardStorageKind => ShardStorageSettings?.Kind ?? "FileSystem";

    /// <summary>The hub and shard nodes, in the order they were added.</summary>
    public IReadOnlyList<ProjectResource> Nodes => [.. _nodes.Select(static n => n.Resource)];

    internal IResourceBuilder<ParameterResource> SecretParameter { get; }

    internal IResourceBuilder<ProjectResource>? HubBuilder { get; set; }

    internal IResourceBuilder<IResourceWithConnectionString>? PostgresBuilder { get; set; }

    internal ShardStorageSettings? ShardStorageSettings { get; set; }

    internal IReadOnlyList<IResourceBuilder<ProjectResource>> NodeBuilders => _nodes;

    /// <summary>
    /// The <c>MelangeDb:Cluster:ShardDataPath</c> shard node <paramref name="node"/> gets in run mode:
    /// the shared <see cref="ShardDataPath"/> on a filesystem, or <c>{data}/{node}/shards</c>, a
    /// working copy of its own, with <see cref="ShardStorage"/> set.
    /// </summary>
    public string ShardDataPathOf(string node) =>
        ShardStorageSettings is null ? ShardDataPath : Path.Combine(DataPath, node, "shards");

    internal void AddNode(IResourceBuilder<ProjectResource> node) => _nodes.Add(node);
}
