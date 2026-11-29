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
    /// The one directory every shard node roots its shards under (<c>MelangeDb:Cluster:ShardDataPath</c>).
    /// Shared on purpose: a shard's next owner opens the same directory.
    /// </summary>
    public string ShardDataPath => Path.Combine(DataPath, "shards");

    /// <summary>The hub, once <see cref="MelangeClusterBuilderExtensions.AddHub{TProject}"/> has added it.</summary>
    public ProjectResource? Hub => HubBuilder?.Resource;

    /// <summary>The database every node's <c>MelangeDb:Postgres:ConnectionString</c> points at, if any.</summary>
    public IResourceWithConnectionString? Postgres => PostgresBuilder?.Resource;

    /// <summary>The hub and shard nodes, in the order they were added.</summary>
    public IReadOnlyList<ProjectResource> Nodes => [.. _nodes.Select(static n => n.Resource)];

    internal IResourceBuilder<ParameterResource> SecretParameter { get; }

    internal IResourceBuilder<ProjectResource>? HubBuilder { get; set; }

    internal IResourceBuilder<IResourceWithConnectionString>? PostgresBuilder { get; set; }

    internal IReadOnlyList<IResourceBuilder<ProjectResource>> NodeBuilders => _nodes;

    internal void AddNode(IResourceBuilder<ProjectResource> node) => _nodes.Add(node);
}
