using Azure.Storage.Blobs;
using MelangeDB.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MelangeDB.Storage.AzureBlob;

/// <summary>Registers the Azure Blob shard storage.</summary>
public static class AzureBlobMelangeDbBuilderExtensions
{
    /// <summary>
    /// Beta. Registers Azure Blob shard storage. A cluster node uses it when
    /// <c>Cluster:ShardStorage</c> is <c>AzureBlob</c>; with <c>FileSystem</c>, the default, the
    /// registration changes nothing. Register it on every node of the cluster.
    /// </summary>
    /// <param name="builder">The MelangeDB builder.</param>
    /// <param name="configureClient">Adjusts the Azure SDK's client options, such as its transport.</param>
    public static MelangeDbBuilder UseAzureBlobShardStorage(this MelangeDbBuilder builder, Action<BlobClientOptions>? configureClient = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddSingleton<IShardStorage>(provider => new AzureBlobShardStorage(
            provider.GetRequiredService<IOptionsMonitor<MelangeDbOptions>>().CurrentValue.Cluster,
            provider.GetService<ILoggerFactory>(),
            configureClient));
        return builder;
    }
}
