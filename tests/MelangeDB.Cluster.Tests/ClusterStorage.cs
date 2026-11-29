using System.Security.Cryptography;
using System.Text;
using MelangeDB.Core;
using MelangeDB.Storage.AzureBlob;
using Testcontainers.Azurite;
using Xunit;

[assembly: AssemblyFixture(typeof(MelangeDB.Cluster.Tests.AzuriteForClusters))]

namespace MelangeDB.Cluster.Tests;

/// <summary>Where a test cluster keeps its shards when not in the fixture's shared directory.</summary>
internal interface IClusterStorage
{
    /// <summary>Whether the shards are somewhere other than a directory every node shares.</summary>
    Task PrepareAsync();

    /// <summary>One node's settings, for a cluster whose data is under <paramref name="root"/>.</summary>
    void Configure(string root, string nodeName, IDictionary<string, string?> settings);

    void Register(MelangeDbBuilder melange);
}

/// <summary>
/// One Azurite for every cluster test that wants it, started on first use. When Docker is
/// unavailable those tests skip with the reason.
/// </summary>
public sealed class AzuriteForClusters : IAsyncLifetime
{
    private static readonly Lock Gate = new();
    private static Task<(AzuriteContainer? Container, string? Unavailable)>? _start;

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        if (_start is { } started && (await started).Container is { } container)
            await container.DisposeAsync();
    }

    /// <summary>The connection string, or a skip when Azurite cannot run here.</summary>
    internal static async Task<string> ConnectionStringAsync()
    {
        Task<(AzuriteContainer? Container, string? Unavailable)> start;
        lock (Gate)
        {
            start = _start ??= StartAsync();
        }

        var (container, unavailable) = await start;
        Assert.SkipWhen(unavailable is not null, $"Docker/Azurite unavailable: {unavailable}");
        return container!.GetConnectionString();
    }

    private static async Task<(AzuriteContainer?, string?)> StartAsync()
    {
        try
        {
            var container = new AzuriteBuilder("mcr.microsoft.com/azure-storage/azurite:3.38.0").Build();
            await container.StartAsync();
            return (container, null);
        }
        catch (Exception exception)
        {
            return (null, exception.Message);
        }
    }
}

/// <summary>
/// Shards on Azure Blob storage, against Azurite (road-to-0.6 phase 39): every node a working
/// directory of its own, and one blob container for each cluster data root, so that a second
/// cluster over the same root finds the first one's shards.
/// </summary>
internal sealed class AzureClusterStorage : IClusterStorage
{
    private string _connectionString = "";

    public async Task PrepareAsync() => _connectionString = await AzuriteForClusters.ConnectionStringAsync();

    public static string ContainerFor(string root) =>
        "c" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(root)))[..24];

    public void Configure(string root, string nodeName, IDictionary<string, string?> settings)
    {
        settings["MelangeDb:Cluster:ShardStorage"] = "AzureBlob";
        settings["MelangeDb:Cluster:AzureBlob:ConnectionString"] = _connectionString;
        settings["MelangeDb:Cluster:AzureBlob:Container"] = ContainerFor(root);
        settings["MelangeDb:Cluster:AzureBlob:MinAppendIntervalMs"] = "0";
        settings["MelangeDb:Cluster:ShardDataPath"] = Path.Combine(root, "work", nodeName);
    }

    public void Register(MelangeDbBuilder melange) => melange.UseAzureBlobShardStorage();
}

/// <summary>
/// The cluster tests with their shards on Azure Blob storage run one at a time, and after everything
/// else: they put a cluster and an emulator on the machine at once, and other cluster tests measure
/// load and wait on timeouts.
/// </summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class AzureClusterCollection
{
    public const string Name = "azure-cluster";
}
