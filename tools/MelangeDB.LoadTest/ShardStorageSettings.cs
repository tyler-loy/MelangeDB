using Azure.Identity;
using Azure.Storage.Blobs;
using MelangeDB.Core;

namespace MelangeDB.LoadTest;

/// <summary>
/// <c>failover</c> with its shards in Azure Blob storage (road-to-0.6 phase 39): the account named by
/// <c>--azure-blob</c>, a container of the run's own, and the numbers read back from it.
/// </summary>
internal static class ShardStorageSettings
{
    private const string FromEnvironment = "env:";

    public static string Describe(string account)
    {
        var emulator = account.StartsWith(FromEnvironment, StringComparison.Ordinal)
            && ConnectionString(account) is var connection
            && (connection.Contains("devstoreaccount1", StringComparison.OrdinalIgnoreCase)
                || connection.Contains("UseDevelopmentStorage", StringComparison.OrdinalIgnoreCase));
        return emulator
            ? "Azure Blob storage on an EMULATOR. These figures say nothing about Azure: an emulator's latency, " +
              "throughput and download speed are this machine's"
            : "Azure Blob storage";
    }

    public static void Apply(Dictionary<string, string?> settings, LoadTestOptions options, string account, string workingDirectory)
    {
        settings["MelangeDb:Cluster:ShardStorage"] = nameof(ShardStorageKind.AzureBlob);
        settings["MelangeDb:Cluster:ShardDataPath"] = workingDirectory;
        settings["MelangeDb:Cluster:AzureBlob:Container"] = options.AzureContainer;
        var key = account.StartsWith(FromEnvironment, StringComparison.Ordinal) ? "ConnectionString" : "ServiceUri";
        settings[$"MelangeDb:Cluster:AzureBlob:{key}"] = key == "ServiceUri" ? account : ConnectionString(account);
        if (options.AzureMinAppendMs is { } interval)
            settings["MelangeDb:Cluster:AzureBlob:MinAppendIntervalMs"] = interval.ToString(System.Globalization.CultureInfo.InvariantCulture);
    }

    public static void Apply(ClusterOptions cluster, LoadTestOptions options, string account)
    {
        cluster.ShardStorage = ShardStorageKind.AzureBlob;
        cluster.AzureBlob.Container = options.AzureContainer;
        if (account.StartsWith(FromEnvironment, StringComparison.Ordinal))
            cluster.AzureBlob.ConnectionString = ConnectionString(account);
        else
            cluster.AzureBlob.ServiceUri = account;
    }

    /// <summary>The bytes the account holds for the shard: its snapshot, its log and its small files.</summary>
    public static async Task<long> StoredBytesAsync(LoadTestOptions options, string account, ulong shard)
    {
        var bytes = 0L;
        await foreach (var blob in Container(options, account).GetBlobsAsync(
            Azure.Storage.Blobs.Models.BlobTraits.None, Azure.Storage.Blobs.Models.BlobStates.None, $"shard-{shard}/", default))
        {
            bytes += blob.Properties.ContentLength ?? 0;
        }

        return bytes;
    }

    public static async Task DeleteContainerAsync(LoadTestOptions options, string account, TextWriter output)
    {
        try
        {
            await Container(options, account).DeleteIfExistsAsync().ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is Azure.RequestFailedException or IOException)
        {
            output.WriteLine($"The container {options.AzureContainer} could not be removed: {exception.Message}");
        }
    }

    private static BlobContainerClient Container(LoadTestOptions options, string account) =>
        (account.StartsWith(FromEnvironment, StringComparison.Ordinal)
            ? new BlobServiceClient(ConnectionString(account))
            : new BlobServiceClient(new Uri(account), new DefaultAzureCredential()))
        .GetBlobContainerClient(options.AzureContainer);

    private static string ConnectionString(string account)
    {
        var variable = account[FromEnvironment.Length..];
        return Environment.GetEnvironmentVariable(variable) is { Length: > 0 } value
            ? value
            : throw new InvalidOperationException($"--azure-blob {account}: the environment variable {variable} is not set.");
    }
}
