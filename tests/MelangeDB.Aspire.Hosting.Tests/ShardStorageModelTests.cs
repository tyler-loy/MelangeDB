using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Azure;
using Aspire.Hosting.Testing;
using Xunit;
using Keys = Aspire.Hosting.MelangeClusterBuilderExtensions.ConfigKeys;

namespace MelangeDB.Aspire.Hosting.Tests;

/// <summary>
/// <c>WithAzureBlobShardStorage</c> and <c>WithAzureFilesShardStorage</c>: what each node's
/// environment holds, how a storage resource's connection string becomes the account settings, and
/// what is refused. Nothing is started.
/// </summary>
public class ShardStorageModelTests
{
    private const string EmulatorConnectionString =
        "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;" +
        "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;" +
        "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;";

    public static TheoryData<string, bool> KindsAndOrders => new()
    {
        { "AzureBlob", true },
        { "AzureBlob", false },
        { "AzureFiles", true },
        { "AzureFiles", false },
    };

    [Theory]
    [MemberData(nameof(KindsAndOrders))]
    public async Task Every_node_gets_the_storage_whether_nodes_come_before_or_after(string kind, bool storageFirst)
    {
        var builder = ModelReader.Builder();
        var storage = builder.AddConnectionString("shard-account");
        var cluster = builder.AddMelangeCluster("world");
        if (storageFirst)
            WithStorage(cluster, kind, storage, place: "world-shards", prefix: "eu");
        var hub = cluster.AddHub<FakeNode>("hub");
        var shards = cluster.AddShardNodes<FakeNode>("shard", count: 2);
        if (!storageFirst)
            WithStorage(cluster, kind, storage, place: "world-shards", prefix: "eu");

        Assert.Same(storage.Resource, cluster.Resource.ShardStorage);
        Assert.Equal(kind, cluster.Resource.ShardStorageKind);
        var placeKey = kind == "AzureBlob" ? Keys.AzureBlobContainer : Keys.AzureFilesShare;
        foreach (var node in shards.Select(static s => s.Resource).Prepend(hub.Resource))
        {
            var env = await ModelReader.EnvironmentOf(node);
            Assert.Equal(kind, env[Keys.ShardStorage]);
            foreach (var setting in new[] { "ServiceUri", "ConnectionString" })
            {
                var value = Assert.IsType<ShardStorageValue>(env[$"MelangeDb__Cluster__{kind}__{setting}"]);
                Assert.Equal(setting, value.Setting);
                Assert.Equal([storage.Resource], value.References);
            }

            if (kind == "AzureBlob")
                Assert.Equal("Container", Assert.IsType<ShardStorageValue>(env[placeKey]).Setting);
            else
                Assert.Equal("world-shards", env[placeKey]);
            Assert.Equal("eu", env[$"MelangeDb__Cluster__{kind}__Prefix"]);

            // Only the chosen driver's section is set.
            var other = kind == "AzureBlob" ? "AzureFiles" : "AzureBlob";
            Assert.DoesNotContain(env.Keys, k => k.StartsWith($"MelangeDb__Cluster__{other}__", StringComparison.Ordinal));
            Assert.Contains(node.Annotations.OfType<WaitAnnotation>(), w => w.Resource == storage.Resource);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Each_shard_node_gets_a_shard_data_path_of_its_own_and_the_hub_none(bool storageFirst)
    {
        var builder = ModelReader.Builder();
        var storage = builder.AddConnectionString("blobs");
        var cluster = builder.AddMelangeCluster("world");
        if (storageFirst)
            cluster.WithAzureBlobShardStorage(storage);
        var hub = cluster.AddHub<FakeNode>("hub");
        var shards = cluster.AddShardNodes<FakeNode>("shard", count: 3);
        if (!storageFirst)
            cluster.WithAzureBlobShardStorage(storage);

        Assert.False((await ModelReader.EnvironmentOf(hub.Resource)).ContainsKey(Keys.ShardDataPath));
        var paths = new HashSet<object>();
        foreach (var shard in shards)
        {
            var path = (await ModelReader.EnvironmentOf(shard.Resource))[Keys.ShardDataPath];
            Assert.Equal(Path.Combine(cluster.Resource.DataPath, shard.Resource.Name, "shards"), path);
            Assert.Equal(cluster.Resource.ShardDataPathOf(shard.Resource.Name), path);
            Assert.True(paths.Add(path), $"{shard.Resource.Name} shares its shard data path");
            Assert.NotEqual(cluster.Resource.ShardDataPath, path);
        }
    }

    [Fact]
    public async Task Without_shard_storage_no_node_gets_storage_keys_and_shard_nodes_share_one_path()
    {
        var builder = ModelReader.Builder();
        var cluster = builder.AddMelangeCluster("world");
        var hub = cluster.AddHub<FakeNode>("hub");
        var shards = cluster.AddShardNodes<FakeNode>("shard", count: 2);

        Assert.Null(cluster.Resource.ShardStorage);
        Assert.Equal("FileSystem", cluster.Resource.ShardStorageKind);
        foreach (var node in shards.Select(static s => s.Resource).Prepend(hub.Resource))
        {
            var env = await ModelReader.EnvironmentOf(node);
            Assert.DoesNotContain(env.Keys, static k => k.Contains("ShardStorage", StringComparison.Ordinal) || k.Contains("__Azure", StringComparison.Ordinal));
            if (node != hub.Resource)
                Assert.Equal(cluster.Resource.ShardDataPath, env[Keys.ShardDataPath]);
        }
    }

    [Fact]
    public async Task Defaults_are_the_drivers_container_or_share_and_no_prefix()
    {
        var builder = ModelReader.Builder();
        builder.Configuration["ConnectionStrings:files"] = "https://acct.file.core.windows.net";
        builder.Configuration["ConnectionStrings:blobs"] = EmulatorConnectionString;
        var files = builder.AddMelangeCluster("files-world").WithAzureFilesShardStorage(builder.AddConnectionString("files"));
        var blobs = builder.AddMelangeCluster("blob-world").WithAzureBlobShardStorage(builder.AddConnectionString("blobs"));

        var filesEnv = await ModelReader.EnvironmentOf(files.AddHub<FakeNode>("files-hub").Resource);
        Assert.Equal("melange-shards", filesEnv[Keys.AzureFilesShare]);
        Assert.False(filesEnv.ContainsKey(Keys.AzureFilesPrefix));
        Assert.Equal("https://acct.file.core.windows.net", await Resolve(filesEnv[Keys.AzureFilesServiceUri]));
        Assert.Equal("", await Resolve(filesEnv[Keys.AzureFilesConnectionString]));

        var blobEnv = await ModelReader.EnvironmentOf(blobs.AddHub<FakeNode>("blob-hub").Resource);
        Assert.Equal("melange-shards", await Resolve(blobEnv[Keys.AzureBlobContainer]));
        Assert.False(blobEnv.ContainsKey(Keys.AzureBlobPrefix));
        Assert.Equal(EmulatorConnectionString, await Resolve(blobEnv[Keys.AzureBlobConnectionString]));
        Assert.Equal("", await Resolve(blobEnv[Keys.AzureBlobServiceUri]));
    }

    /// <summary>
    /// The three forms Aspire's Azure Storage resources produce (checked against 13.6.5 in the test
    /// below), and a plain connection string, each read into the account settings.
    /// </summary>
    [Theory]
    [InlineData(EmulatorConnectionString, null, EmulatorConnectionString, null)]
    [InlineData("https://acct.blob.core.windows.net/", "https://acct.blob.core.windows.net/", null, null)]
    [InlineData(EmulatorConnectionString + ";ContainerName=world", null, EmulatorConnectionString, "world")]
    [InlineData("Endpoint=https://acct.blob.core.windows.net/;ContainerName=world", "https://acct.blob.core.windows.net/", null, "world")]
    [InlineData(
        "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=a2V5;EndpointSuffix=core.windows.net",
        null,
        "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=a2V5;EndpointSuffix=core.windows.net",
        null)]
    [InlineData("  https://acct.file.core.windows.net  ", "https://acct.file.core.windows.net", null, null)]
    public void A_connection_string_becomes_an_endpoint_or_a_connection_string(
        string value, string? serviceUri, string? connectionString, string? container)
    {
        var account = ShardStorageAccount.Parse(value);
        Assert.Equal(serviceUri, account.ServiceUri);
        Assert.Equal(container, account.ContainerName);
        if (connectionString is null)
        {
            Assert.Null(account.ConnectionString);
        }
        else
        {
            // Rebuilt without ContainerName; the segments are what count, not a trailing semicolon.
            Assert.Equal(Segments(connectionString), Segments(account.ConnectionString!));
            Assert.DoesNotContain("ContainerName", account.ConnectionString, StringComparison.OrdinalIgnoreCase);
        }

        static string[] Segments(string text) => text.Split(';', StringSplitOptions.RemoveEmptyEntries);
    }

    [Fact]
    public async Task A_container_named_by_the_connection_string_is_the_container_and_must_agree_with_the_argument()
    {
        var builder = ModelReader.Builder();
        builder.Configuration["ConnectionStrings:container"] = "Endpoint=https://acct.blob.core.windows.net/;ContainerName=world";
        var storage = builder.AddConnectionString("container");

        var named = builder.AddMelangeCluster("named").WithAzureBlobShardStorage(storage);
        var env = await ModelReader.EnvironmentOf(named.AddHub<FakeNode>("named-hub").Resource);
        Assert.Equal("world", await Resolve(env[Keys.AzureBlobContainer]));
        Assert.Equal("https://acct.blob.core.windows.net/", await Resolve(env[Keys.AzureBlobServiceUri]));
        Assert.Equal("", await Resolve(env[Keys.AzureBlobConnectionString]));

        var agreeing = builder.AddMelangeCluster("agreeing").WithAzureBlobShardStorage(storage, container: "world");
        env = await ModelReader.EnvironmentOf(agreeing.AddHub<FakeNode>("agreeing-hub").Resource);
        Assert.Equal("world", await Resolve(env[Keys.AzureBlobContainer]));

        var disagreeing = builder.AddMelangeCluster("disagreeing").WithAzureBlobShardStorage(storage, container: "other");
        env = await ModelReader.EnvironmentOf(disagreeing.AddHub<FakeNode>("disagreeing-hub").Resource);
        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(async () => await Resolve(env[Keys.AzureBlobContainer]));
        Assert.Contains("'world'", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("'other'", refusal.Message, StringComparison.Ordinal);

        var files = builder.AddMelangeCluster("files").WithAzureFilesShardStorage(storage);
        env = await ModelReader.EnvironmentOf(files.AddHub<FakeNode>("files-hub").Resource);
        refusal = await Assert.ThrowsAsync<InvalidOperationException>(async () => await Resolve(env[Keys.AzureFilesServiceUri]));
        Assert.Contains("file share", refusal.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Pins what Aspire 13.6.5's Azure Storage resources write, which the parsing above relies on: an
    /// emulator's account-key string, a provisioned account's bare blob endpoint, and a container's
    /// <c>ContainerName=</c> suffix (on <c>Endpoint=</c> when provisioned). An Aspire upgrade that
    /// changes a form fails here first.
    /// </summary>
    [Fact]
    public void Aspires_azure_storage_resources_write_the_forms_the_parsing_expects()
    {
        var builder = ModelReader.Builder();
        var emulated = builder.AddAzureStorage("emulated").RunAsEmulator();
        var provisioned = builder.AddAzureStorage("provisioned");

        var emulatedBlobs = emulated.AddBlobs("emulated-blobs").Resource.ConnectionStringExpression;
        Assert.StartsWith("DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=", emulatedBlobs.ValueExpression, StringComparison.Ordinal);
        Assert.Contains(";BlobEndpoint={emulated.bindings.blob.scheme}://", emulatedBlobs.ValueExpression, StringComparison.Ordinal);
        Assert.EndsWith(";ContainerName=world", emulated.AddBlobContainer("emulated-container", "world").Resource.ConnectionStringExpression.ValueExpression, StringComparison.Ordinal);

        Assert.Equal("{provisioned.outputs.blobEndpoint}", provisioned.AddBlobs("provisioned-blobs").Resource.ConnectionStringExpression.ValueExpression);
        Assert.Equal(
            "Endpoint={provisioned.outputs.blobEndpoint};ContainerName=world",
            provisioned.AddBlobContainer("provisioned-container", "world").Resource.ConnectionStringExpression.ValueExpression);
    }

    [Fact]
    public async Task An_emulated_blob_service_is_waited_for_and_referenced_by_every_node()
    {
        var builder = ModelReader.Builder();
        var blobs = builder.AddAzureStorage("storage").RunAsEmulator().AddBlobs("blobs");
        var cluster = builder.AddMelangeCluster("world").WithAzureBlobShardStorage(blobs);
        var hub = cluster.AddHub<FakeNode>("hub");
        var shard = cluster.AddShardNode<FakeNode>("shard-a");

        Assert.IsType<AzureBlobStorageResource>(cluster.Resource.ShardStorage);
        foreach (var node in new IResource[] { hub.Resource, shard.Resource })
        {
            var wait = Assert.Single(node.Annotations.OfType<WaitAnnotation>(), w => w.Resource == blobs.Resource);
            Assert.Equal(WaitType.WaitUntilHealthy, wait.WaitType);
            var env = await ModelReader.EnvironmentOf(node);
            Assert.Equal("AzureBlob", env[Keys.ShardStorage]);
            Assert.Equal([blobs.Resource], Assert.IsType<ShardStorageValue>(env[Keys.AzureBlobConnectionString]).References);
        }
    }

    [Fact]
    public void A_cluster_has_one_shard_storage()
    {
        var builder = ModelReader.Builder();
        var storage = builder.AddConnectionString("storage");
        var cluster = builder.AddMelangeCluster("world").WithAzureBlobShardStorage(storage);

        var again = Assert.Throws<InvalidOperationException>(() => cluster.WithAzureBlobShardStorage(storage));
        Assert.Contains("one shard storage", again.Message, StringComparison.Ordinal);
        var other = Assert.Throws<InvalidOperationException>(() => cluster.WithAzureFilesShardStorage(storage));
        Assert.Contains("already keeps its shards in AzureBlob", other.Message, StringComparison.Ordinal);
        Assert.Throws<ArgumentException>(() => builder.AddMelangeCluster("blank").WithAzureFilesShardStorage(storage, share: " "));
    }

    [Fact]
    public async Task A_later_with_environment_overrides_the_storage_keys_whenever_the_storage_was_set()
    {
        var builder = ModelReader.Builder();
        var storage = builder.AddConnectionString("storage");
        var cluster = builder.AddMelangeCluster("world");
        cluster.AddHub<FakeNode>("hub");
        var shard = cluster.AddShardNode<FakeNode>("shard-a")
            .WithEnvironment(Keys.AzureBlobPrefix, "mine")
            .WithEnvironment(Keys.ShardDataPath, "/mnt/working");
        cluster.WithAzureBlobShardStorage(storage, prefix: "theirs");

        var env = await ModelReader.EnvironmentOf(shard.Resource);
        Assert.Equal("mine", env[Keys.AzureBlobPrefix]);
        Assert.Equal("/mnt/working", env[Keys.ShardDataPath]);
        Assert.Equal("AzureBlob", env[Keys.ShardStorage]);
    }

    [Theory]
    [InlineData("AzureBlob")]
    [InlineData("AzureFiles")]
    public void Publish_mode_refuses_shard_storage_and_says_what_is_missing(string kind)
    {
        var builder = ModelReader.Builder("--operation", "publish", "--publisher", "manifest", "--output-path", Path.GetTempPath());
        var cluster = builder.AddMelangeCluster("world");
        cluster.AddHub<FakeNode>("hub");

        var refusal = Assert.Throws<InvalidOperationException>(() => WithStorage(cluster, kind, builder.AddConnectionString("storage")));
        Assert.Contains($"cannot be published with {kind} shard storage", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("node-link port", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("decision 5", refusal.Message, StringComparison.Ordinal);
        Assert.Null(cluster.Resource.ShardStorage);
    }

    [Fact]
    public async Task The_sample_apphost_keeps_its_shards_on_disk_by_default_and_in_azurite_on_request()
    {
        await using (var onDisk = await DistributedApplicationTestingBuilder.CreateAsync<Projects.MelangeDB_Sample_AppHost>(
            TestContext.Current.CancellationToken))
        {
            var cluster = Assert.Single(onDisk.Resources.OfType<MelangeClusterResource>());
            Assert.Null(cluster.ShardStorage);
            Assert.Empty(onDisk.Resources.OfType<AzureStorageResource>());
        }

        await using var inBlobs = await DistributedApplicationTestingBuilder.CreateAsync<Projects.MelangeDB_Sample_AppHost>(
            ["--Sample:ShardStorage=AzureBlob"], TestContext.Current.CancellationToken);
        var blobCluster = Assert.Single(inBlobs.Resources.OfType<MelangeClusterResource>());
        Assert.Equal("AzureBlob", blobCluster.ShardStorageKind);
        Assert.True(Assert.Single(inBlobs.Resources.OfType<AzureStorageResource>()).IsEmulator);
        foreach (var node in blobCluster.Nodes)
        {
            var env = await ModelReader.EnvironmentOf(node);
            Assert.Equal("AzureBlob", env[Keys.ShardStorage]);
            if (node != blobCluster.Hub)
                Assert.Equal(blobCluster.ShardDataPathOf(node.Name), env[Keys.ShardDataPath]);
        }
    }

    [Fact]
    public async Task The_sample_apphost_refuses_a_shard_storage_it_does_not_run()
    {
        var refusal = await Assert.ThrowsAnyAsync<Exception>(async () =>
        {
            await using var app = await DistributedApplicationTestingBuilder.CreateAsync<Projects.MelangeDB_Sample_AppHost>(
                ["--Sample:ShardStorage=AzureTables"], TestContext.Current.CancellationToken);
        });
        Assert.Contains("Sample:ShardStorage is 'AzureTables'", refusal.ToString(), StringComparison.Ordinal);
    }

    private static IResourceBuilder<MelangeClusterResource> WithStorage(
        IResourceBuilder<MelangeClusterResource> cluster, string kind, IResourceBuilder<IResourceWithConnectionString> storage,
        string? place = null, string? prefix = null) =>
        kind == "AzureBlob"
            ? cluster.WithAzureBlobShardStorage(storage, place, prefix)
            : cluster.WithAzureFilesShardStorage(storage, place, prefix);

    private static ValueTask<string?> Resolve(object value) =>
        Assert.IsType<ShardStorageValue>(value).GetValueAsync(TestContext.Current.CancellationToken);
}
