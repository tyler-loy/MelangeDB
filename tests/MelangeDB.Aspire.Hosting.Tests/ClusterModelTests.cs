using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Testing;
using Xunit;
using Keys = Aspire.Hosting.MelangeClusterBuilderExtensions.ConfigKeys;

namespace MelangeDB.Aspire.Hosting.Tests;

/// <summary>
/// The application model each method builds, read from its annotations: nothing is started, so
/// endpoint references stay unresolved and are compared as the expressions they are.
/// </summary>
public class ClusterModelTests
{
    [Fact]
    public async Task The_hub_gets_its_role_name_secret_and_a_node_link_endpoint_bound_to_the_listen_port()
    {
        var builder = ModelReader.Builder();
        var cluster = builder.AddMelangeCluster("world");
        var hub = cluster.AddHub<FakeNode>("hub");

        var env = await ModelReader.EnvironmentOf(hub.Resource);
        Assert.Equal("Hub", env[Keys.Role]);
        Assert.Equal("hub", env[Keys.NodeName]);
        Assert.Same(cluster.Resource.Secret, env[Keys.Secret]);
        Assert.True(cluster.Resource.Secret.Secret);
        Assert.False(env.ContainsKey(Keys.HubAddress));
        Assert.False(env.ContainsKey(Keys.ShardDataPath));

        var link = Assert.Single(hub.Resource.Annotations.OfType<EndpointAnnotation>(), static e => e.Name == "node-link");
        Assert.Equal("tcp", link.UriScheme);
        var listenPort = Assert.IsAssignableFrom<IManifestExpressionProvider>(env[Keys.NodeListenPort]);
        Assert.Equal("{hub.bindings.node-link.targetPort}", listenPort.ValueExpression);
        Assert.Contains(hub.Resource.Annotations.OfType<EndpointAnnotation>(), static e => e.Name == "http" && e.UriScheme == "http");
        Assert.Same(cluster.Resource.Hub, hub.Resource);
    }

    [Fact]
    public async Task Shard_nodes_are_separate_resources_with_unique_names_and_the_hubs_node_link_address()
    {
        var builder = ModelReader.Builder();
        var cluster = builder.AddMelangeCluster("world");
        cluster.AddHub<FakeNode>("hub");
        var shards = cluster.AddShardNodes<FakeNode>("shard", count: 3);

        Assert.Equal(["shard-a", "shard-b", "shard-c"], shards.Select(static s => s.Resource.Name));
        var names = new List<object>();
        foreach (var shard in shards)
        {
            var env = await ModelReader.EnvironmentOf(shard.Resource);
            Assert.Equal("Shard", env[Keys.Role]);
            names.Add(env[Keys.NodeName]);
            Assert.Same(cluster.Resource.Secret, env[Keys.Secret]);

            var hubAddress = Assert.IsType<ReferenceExpression>(env[Keys.HubAddress]);
            Assert.Equal("{hub.bindings.node-link.host}:{hub.bindings.node-link.port}", hubAddress.ValueExpression);

            var publicAddress = Assert.IsType<EndpointReference>(env[Keys.PublicAddress]);
            Assert.Same(shard.Resource, publicAddress.Resource);
            Assert.Equal("http", publicAddress.EndpointName);
        }

        Assert.Equal(["shard-a", "shard-b", "shard-c"], names);
    }

    [Fact]
    public async Task Every_shard_node_shares_one_shard_data_path_and_every_node_keeps_its_own_data()
    {
        var builder = ModelReader.Builder();
        var cluster = builder.AddMelangeCluster("world", "custom-data");
        var hub = cluster.AddHub<FakeNode>("hub");
        var shards = cluster.AddShardNodes<FakeNode>("shard", count: 2);

        Assert.Equal(Path.GetFullPath("custom-data", builder.AppHostDirectory), cluster.Resource.DataPath);
        var shardPaths = new HashSet<object>();
        var ownPaths = new HashSet<object>();
        foreach (var node in shards.Select(static s => s.Resource).Prepend(hub.Resource))
        {
            var env = await ModelReader.EnvironmentOf(node);
            Assert.True(ownPaths.Add(env[Keys.CommitLogPath]), $"{node.Name} shares a commit log path");
            Assert.True(ownPaths.Add(env[Keys.HotStorePath]), $"{node.Name} shares a hot store path");
            Assert.True(ownPaths.Add(env[Keys.DeadLetterPath]), $"{node.Name} shares a dead-letter path");
            if (node != hub.Resource)
                shardPaths.Add(env[Keys.ShardDataPath]);
        }

        Assert.Equal([cluster.Resource.ShardDataPath], shardPaths);
        Assert.StartsWith(cluster.Resource.DataPath, cluster.Resource.ShardDataPath, StringComparison.Ordinal);
    }

    [Fact]
    public void Shard_nodes_wait_for_the_hub_and_every_node_is_health_checked_and_nested_under_the_cluster()
    {
        var builder = ModelReader.Builder();
        var cluster = builder.AddMelangeCluster("world");
        var hub = cluster.AddHub<FakeNode>("hub");
        var shards = cluster.AddShardNodes<FakeNode>("shard", count: 2);

        Assert.Empty(hub.Resource.Annotations.OfType<WaitAnnotation>());
        foreach (var shard in shards)
        {
            var wait = Assert.Single(shard.Resource.Annotations.OfType<WaitAnnotation>());
            Assert.Same(hub.Resource, wait.Resource);
            Assert.Equal(WaitType.WaitUntilHealthy, wait.WaitType);
        }

        foreach (var node in shards.Select(static s => s.Resource).Prepend(hub.Resource))
        {
            Assert.NotEmpty(node.Annotations.OfType<HealthCheckAnnotation>());
            Assert.Contains(
                node.Annotations.OfType<ResourceRelationshipAnnotation>(),
                r => r.Type == "Parent" && r.Resource == cluster.Resource);
        }

        Assert.Equal([hub.Resource, .. shards.Select(static s => s.Resource)], cluster.Resource.Nodes);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task With_postgres_points_every_node_at_the_database_whether_nodes_come_before_or_after(bool postgresFirst)
    {
        var builder = ModelReader.Builder();
        var database = builder.AddConnectionString("melange");
        var cluster = builder.AddMelangeCluster("world");
        if (postgresFirst)
            cluster.WithPostgres(database);
        var hub = cluster.AddHub<FakeNode>("hub");
        var shards = cluster.AddShardNodes<FakeNode>("shard", count: 2);
        if (!postgresFirst)
            cluster.WithPostgres(database);

        Assert.Same(database.Resource, cluster.Resource.Postgres);
        foreach (var node in shards.Select(static s => s.Resource).Prepend(hub.Resource))
        {
            var env = await ModelReader.EnvironmentOf(node);
            var connection = Assert.IsAssignableFrom<IManifestExpressionProvider>(env[Keys.PostgresConnectionString]);
            Assert.Equal("{melange.connectionString}", connection.ValueExpression);
            Assert.Contains(node.Annotations.OfType<WaitAnnotation>(), w => w.Resource == database.Resource);
        }
    }

    [Fact]
    public async Task Without_postgres_no_node_gets_a_connection_string()
    {
        var builder = ModelReader.Builder();
        var cluster = builder.AddMelangeCluster("world");
        var hub = cluster.AddHub<FakeNode>("hub");
        var shard = cluster.AddShardNode<FakeNode>("shard-a");

        Assert.False((await ModelReader.EnvironmentOf(hub.Resource)).ContainsKey(Keys.PostgresConnectionString));
        Assert.False((await ModelReader.EnvironmentOf(shard.Resource)).ContainsKey(Keys.PostgresConnectionString));
    }

    [Fact]
    public async Task A_later_with_environment_overrides_what_the_integration_set()
    {
        var builder = ModelReader.Builder();
        var cluster = builder.AddMelangeCluster("world");
        cluster.AddHub<FakeNode>("hub");
        var shard = cluster.AddShardNode<FakeNode>("shard-a")
            .WithEnvironment(Keys.ShardDataPath, "/mnt/shared/shards");

        Assert.Equal("/mnt/shared/shards", (await ModelReader.EnvironmentOf(shard.Resource))[Keys.ShardDataPath]);
    }

    [Fact]
    public void The_cluster_secret_is_a_generated_secret_parameter_nested_under_the_cluster()
    {
        var builder = ModelReader.Builder();
        var cluster = builder.AddMelangeCluster("world");

        var secret = Assert.Single(builder.Resources.OfType<ParameterResource>());
        Assert.Same(cluster.Resource.Secret, secret);
        Assert.Equal("world-secret", secret.Name);
        Assert.True(secret.Secret);
        Assert.IsType<GenerateParameterDefault>(secret.Default);
        Assert.Contains(secret.Annotations.OfType<ResourceRelationshipAnnotation>(), r => r.Type == "Parent" && r.Resource == cluster.Resource);
    }

    [Fact]
    public void A_shard_node_needs_a_hub_and_a_cluster_has_one_hub()
    {
        var builder = ModelReader.Builder();
        var cluster = builder.AddMelangeCluster("world");

        var noHub = Assert.Throws<InvalidOperationException>(() => cluster.AddShardNodes<FakeNode>("shard", count: 1));
        Assert.Contains("AddHub", noHub.Message, StringComparison.Ordinal);

        cluster.AddHub<FakeNode>("hub");
        var second = Assert.Throws<InvalidOperationException>(() => cluster.AddHub<FakeNode>("hub-2"));
        Assert.Contains("exactly one", second.Message, StringComparison.Ordinal);
        Assert.Throws<ArgumentOutOfRangeException>(() => cluster.AddShardNodes<FakeNode>("shard", count: 0));
    }

    [Fact]
    public void Publish_mode_refuses_shard_nodes_and_points_at_shared_storage()
    {
        var builder = ModelReader.Builder("--operation", "publish", "--publisher", "manifest", "--output-path", Path.GetTempPath());
        Assert.True(builder.ExecutionContext.IsPublishMode);
        var cluster = builder.AddMelangeCluster("world");
        cluster.AddHub<FakeNode>("hub");

        var refusal = Assert.Throws<InvalidOperationException>(() => cluster.AddShardNodes<FakeNode>("shard", count: 2));
        Assert.Contains("ShardDataPath", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("storage that every shard node can read and write", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("run mode only", refusal.Message, StringComparison.Ordinal);

        // Shard storage in Azure removes the shared directory, and the message says what is still missing.
        Assert.Contains("WithAzureBlobShardStorage", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("decision 5", refusal.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Publish_mode_writes_no_local_paths_for_a_hub()
    {
        var builder = ModelReader.Builder("--operation", "publish", "--publisher", "manifest", "--output-path", Path.GetTempPath());
        var hub = builder.AddMelangeCluster("world").AddHub<FakeNode>("hub");

        var env = await ModelReader.EnvironmentOf(hub.Resource, DistributedApplicationOperation.Publish);
        Assert.Equal("Hub", env[Keys.Role]);
        Assert.False(env.ContainsKey(Keys.CommitLogPath));
        Assert.False(env.ContainsKey(Keys.HotStorePath));
    }

    [Theory]
    [InlineData(0, "a")]
    [InlineData(1, "b")]
    [InlineData(25, "z")]
    [InlineData(26, "aa")]
    [InlineData(27, "ab")]
    [InlineData(701, "zz")]
    [InlineData(702, "aaa")]
    public void Shard_node_suffixes_run_a_to_z_then_aa(int index, string expected) =>
        Assert.Equal(expected, MelangeClusterBuilderExtensions.Suffix(index));

    [Fact]
    public async Task The_sample_apphost_models_postgres_a_hub_and_two_shard_nodes()
    {
        var builder = await DistributedApplicationTestingBuilder.CreateAsync<Projects.MelangeDB_Sample_AppHost>(
            TestContext.Current.CancellationToken);

        var cluster = Assert.Single(builder.Resources.OfType<MelangeClusterResource>());
        Assert.Equal("world", cluster.Name);
        Assert.Equal(["hub", "shard-a", "shard-b"], cluster.Nodes.Select(static n => n.Name));
        Assert.Equal("melange", cluster.Postgres?.Name);
        foreach (var node in cluster.Nodes)
        {
            var env = await ModelReader.EnvironmentOf(node);
            Assert.Equal(node == cluster.Hub ? "Hub" : "Shard", env[Keys.Role]);
            Assert.Equal(node.Name, env[Keys.NodeName]);
        }
    }
}
