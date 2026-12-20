using Azure.Storage.Files.Shares;
using MelangeDB.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MelangeDB.Storage.AzureBlob;

/// <summary>Registers the Azure Files shard storage.</summary>
public static class AzureFilesMelangeDbBuilderExtensions
{
    /// <summary>
    /// Beta. Registers Azure Files shard storage, reached through the Files REST API (no mounted
    /// share). A cluster node uses it when <c>Cluster:ShardStorage</c> is <c>AzureFiles</c>; with
    /// <c>FileSystem</c>, the default, the registration changes nothing. Register it on every node of
    /// the cluster. Register one shard storage per node, the one the setting names: like
    /// <c>UseAzureBlobShardStorage()</c>, the first registered is the only one.
    /// </summary>
    /// <param name="builder">The MelangeDB builder.</param>
    /// <param name="configureClient">Adjusts the Azure SDK's client options, such as its transport.</param>
    public static MelangeDbBuilder UseAzureFilesShardStorage(this MelangeDbBuilder builder, Action<ShareClientOptions>? configureClient = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddSingleton<IShardStorage>(provider => new AzureFilesShardStorage(
            provider.GetRequiredService<IOptionsMonitor<MelangeDbOptions>>().CurrentValue.Cluster,
            provider.GetService<ILoggerFactory>(),
            configureClient));
        return builder;
    }
}
