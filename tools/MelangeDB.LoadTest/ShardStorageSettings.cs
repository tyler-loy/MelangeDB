using System.Globalization;
using Azure;
using Azure.Identity;
using Azure.Storage.Blobs;
using Azure.Storage.Files.Shares;
using Azure.Storage.Files.Shares.Models;
using Azure.Storage.Files.Shares.Specialized;
using MelangeDB.Core;
using MelangeDB.Storage.Azure;

namespace MelangeDB.LoadTest;

/// <summary>
/// A run with its shards in Azure storage: Azure Blob (<c>--azure-blob</c>, road-to-0.6 phase 39) or an
/// Azure Files share (<c>--azure-files</c>, phase 40). Each run works in a place of its own, a container
/// or a directory of the share, reads its numbers back from it, and removes it.
/// </summary>
internal static class ShardStorageSettings
{
    private const string FromEnvironment = "env:";

    /// <summary>Whether the run keeps its shards in Azure storage rather than the shared directory.</summary>
    public static bool Enabled(LoadTestOptions options) => options.AzureBlob is not null || options.AzureFiles is not null;

    public static string Describe(LoadTestOptions options)
    {
        if (options.AzureFiles is { } files)
        {
            return $"Azure Files, share '{ShareName(options)}' ({(files.StartsWith(FromEnvironment, StringComparison.Ordinal) ? "a connection string" : "DefaultAzureCredential, backup intent")}), " +
                $"MinAppendIntervalMs {options.AzureMinAppendMs ?? new AzureFilesShardStorageOptions().MinAppendIntervalMs}, " +
                $"SegmentBytes {options.AzureFilesSegmentBytes ?? new AzureFilesShardStorageOptions().SegmentBytes}";
        }

        var account = options.AzureBlob!;
        var emulator = account.StartsWith(FromEnvironment, StringComparison.Ordinal)
            && ConnectionString("--azure-blob", account) is var connection
            && (connection.Contains("devstoreaccount1", StringComparison.OrdinalIgnoreCase)
                || connection.Contains("UseDevelopmentStorage", StringComparison.OrdinalIgnoreCase));
        var interval = $"MinAppendIntervalMs {options.AzureMinAppendMs ?? new AzureBlobShardStorageOptions().MinAppendIntervalMs}";
        return emulator
            ? $"Azure Blob storage on an EMULATOR, {interval}. These figures say nothing about Azure: an emulator's latency, " +
              "throughput and download speed are this machine's"
            : $"Azure Blob storage, {interval}";
    }

    /// <summary>The run's place: its container, or its directory in the share.</summary>
    public static string Where(LoadTestOptions options) => options.AzureFiles is not null
        ? $"directory '{options.AzurePrefix}' of share '{ShareName(options)}'"
        : $"container '{options.AzureContainer}'";

    /// <summary>Gives the run a new place of its own, so that it never reads another run's shards.</summary>
    public static void NewPlace(LoadTestOptions options, string purpose)
    {
        var name = $"melange-{purpose}-{Guid.NewGuid():N}";
        if (options.AzureFiles is not null)
            options.AzurePrefix = name;
        else
            options.AzureContainer = name;
    }

    /// <summary>
    /// Gives the run a place of its own unless <c>--azure-container</c> or <c>--azure-prefix</c> named
    /// one. Returns whether it did: whoever made the place removes it at the end, and one named is kept.
    /// </summary>
    public static bool NewPlaceUnlessNamed(LoadTestOptions options, string purpose)
    {
        if (!Enabled(options) || (options.AzureFiles is not null ? options.AzurePrefix : options.AzureContainer).Length > 0)
            return false;
        NewPlace(options, purpose);
        return true;
    }

    /// <summary>A node's settings: the storage, its place, and a working directory of the node's own.</summary>
    public static void Apply(Dictionary<string, string?> settings, LoadTestOptions options, string workingDirectory)
    {
        var cluster = new ClusterOptions();
        Apply(cluster, options);
        settings["MelangeDb:Cluster:ShardStorage"] = cluster.ShardStorage.ToString();
        settings["MelangeDb:Cluster:ShardDataPath"] = workingDirectory;
        if (cluster.ShardStorage == ShardStorageKind.AzureFiles)
        {
            var files = cluster.AzureFiles;
            settings["MelangeDb:Cluster:AzureFiles:ServiceUri"] = files.ServiceUri;
            settings["MelangeDb:Cluster:AzureFiles:ConnectionString"] = files.ConnectionString;
            settings["MelangeDb:Cluster:AzureFiles:Share"] = files.Share;
            settings["MelangeDb:Cluster:AzureFiles:Prefix"] = files.Prefix;
            settings["MelangeDb:Cluster:AzureFiles:MinAppendIntervalMs"] = files.MinAppendIntervalMs.ToString(CultureInfo.InvariantCulture);
            settings["MelangeDb:Cluster:AzureFiles:SegmentBytes"] = files.SegmentBytes.ToString(CultureInfo.InvariantCulture);
        }
        else
        {
            var blobs = cluster.AzureBlob;
            settings["MelangeDb:Cluster:AzureBlob:ServiceUri"] = blobs.ServiceUri;
            settings["MelangeDb:Cluster:AzureBlob:ConnectionString"] = blobs.ConnectionString;
            settings["MelangeDb:Cluster:AzureBlob:Container"] = blobs.Container;
            settings["MelangeDb:Cluster:AzureBlob:MinAppendIntervalMs"] = blobs.MinAppendIntervalMs.ToString(CultureInfo.InvariantCulture);
        }
    }

    public static void Apply(ClusterOptions cluster, LoadTestOptions options)
    {
        if (options.AzureFiles is { } account)
        {
            cluster.ShardStorage = ShardStorageKind.AzureFiles;
            var files = cluster.AzureFiles;
            files.Share = ShareName(options);
            files.Prefix = options.AzurePrefix;
            if (account.StartsWith(FromEnvironment, StringComparison.Ordinal))
                files.ConnectionString = ConnectionString("--azure-files", account);
            else
                files.ServiceUri = account;
            if (options.AzureMinAppendMs is { } interval)
                files.MinAppendIntervalMs = interval;
            if (options.AzureFilesSegmentBytes is { } segment)
                files.SegmentBytes = segment;
            return;
        }

        cluster.ShardStorage = ShardStorageKind.AzureBlob;
        var blobs = cluster.AzureBlob;
        blobs.Container = options.AzureContainer;
        if (options.AzureBlob!.StartsWith(FromEnvironment, StringComparison.Ordinal))
            blobs.ConnectionString = ConnectionString("--azure-blob", options.AzureBlob);
        else
            blobs.ServiceUri = options.AzureBlob;
        if (options.AzureMinAppendMs is { } blobInterval)
            blobs.MinAppendIntervalMs = blobInterval;
    }

    /// <summary>Registers the storage the run names, as a host does.</summary>
    public static void Register(MelangeDbBuilder melange, LoadTestOptions options)
    {
        if (options.AzureFiles is not null)
            melange.UseAzureFilesShardStorage();
        else if (options.AzureBlob is not null)
            melange.UseAzureBlobShardStorage();
    }

    /// <summary>The storage over <paramref name="cluster"/>'s settings, outside any host, made the public way.</summary>
    public static IShardStorage Create(ClusterOptions cluster) => cluster.ShardStorage == ShardStorageKind.AzureFiles
        ? new AzureFilesShardStorage(cluster)
        : new AzureBlobShardStorage(cluster);

    /// <summary>
    /// The bytes the storage holds for the shard: its snapshot, its log and its small files. On a share
    /// that is every file's size, which the share counts against its capacity whether written or not,
    /// so a log segment counts at <c>Cluster:AzureFiles:SegmentBytes</c> from its creation.
    /// </summary>
    public static async Task<long> StoredBytesAsync(LoadTestOptions options, ulong shard)
    {
        var name = $"shard-{shard.ToString(CultureInfo.InvariantCulture)}";
        if (options.AzureFiles is not null)
            return await FileBytesAsync(ShareDirectory(options,name)).ConfigureAwait(false);

        var bytes = 0L;
        await foreach (var blob in Container(options).GetBlobsAsync(
            Azure.Storage.Blobs.Models.BlobTraits.None, Azure.Storage.Blobs.Models.BlobStates.None, name + "/", default))
        {
            bytes += blob.Properties.ContentLength ?? 0;
        }

        return bytes;
    }

    /// <summary>Removes the run's place: its container, or its directory with everything in it, leased or not.</summary>
    public static async Task RemovePlaceAsync(LoadTestOptions options, TextWriter output)
    {
        try
        {
            if (options.AzureFiles is null)
            {
                await Container(options).DeleteIfExistsAsync().ConfigureAwait(false);
            }
            else if (options.AzurePrefix.Trim('/').Length > 0)
            {
                // Never the share's root.
                await DeleteTreeAsync(ShareDirectory(options,"")).ConfigureAwait(false);
            }
        }
        catch (Exception exception) when (exception is RequestFailedException or IOException or InvalidOperationException or AuthenticationFailedException)
        {
            output.WriteLine($"The {Where(options)} could not be removed: {exception.Message}");
        }
    }

    private static string ShareName(LoadTestOptions options) => options.AzureShare ?? new AzureFilesShardStorageOptions().Share;

    private static BlobContainerClient Container(LoadTestOptions options) =>
        (options.AzureBlob!.StartsWith(FromEnvironment, StringComparison.Ordinal)
            ? new BlobServiceClient(ConnectionString("--azure-blob", options.AzureBlob))
            : new BlobServiceClient(new Uri(options.AzureBlob), new DefaultAzureCredential()))
        .GetBlobContainerClient(options.AzureContainer);

    /// <summary>A directory under the run's prefix, reached as the driver reaches the share: with an identity, the backup intent.</summary>
    private static ShareDirectoryClient ShareDirectory(LoadTestOptions options, string path)
    {
        var account = options.AzureFiles!;
        var share = ShareName(options);
        ShareClient client;
        if (account.StartsWith(FromEnvironment, StringComparison.Ordinal))
        {
            client = new ShareClient(ConnectionString("--azure-files", account), share);
        }
        else
        {
            // The Files REST API takes an identity only for a request that says it is for backup.
            var clientOptions = new ShareClientOptions { ShareTokenIntent = ShareTokenIntent.Backup };
            client = new ShareClient(new Uri($"{account.TrimEnd('/')}/{Uri.EscapeDataString(share)}"), new DefaultAzureCredential(), clientOptions);
        }

        var full = string.Join('/', new[] { options.AzurePrefix.Trim('/'), path }.Where(static p => p.Length > 0));
        return full.Length == 0 ? client.GetRootDirectoryClient() : client.GetDirectoryClient(full);
    }

    private static async Task<long> FileBytesAsync(ShareDirectoryClient directory)
    {
        var bytes = 0L;
        try
        {
            await foreach (var item in directory.GetFilesAndDirectoriesAsync().ConfigureAwait(false))
            {
                bytes += item.IsDirectory
                    ? await FileBytesAsync(directory.GetSubdirectoryClient(item.Name)).ConfigureAwait(false)
                    : item.FileSize ?? 0;
            }
        }
        catch (RequestFailedException missing) when (missing.Status == 404)
        {
        }

        return bytes;
    }

    private static async Task DeleteTreeAsync(ShareDirectoryClient directory)
    {
        var files = new List<ShareFileClient>();
        var children = new List<ShareDirectoryClient>();
        try
        {
            await foreach (var item in directory.GetFilesAndDirectoriesAsync().ConfigureAwait(false))
            {
                if (item.IsDirectory)
                    children.Add(directory.GetSubdirectoryClient(item.Name));
                else
                    files.Add(directory.GetFileClient(item.Name));
            }
        }
        catch (RequestFailedException missing) when (missing.Status == 404)
        {
            return;
        }

        await Parallel.ForEachAsync(files, new ParallelOptions { MaxDegreeOfParallelism = 8 }, DeleteFileAsync).ConfigureAwait(false);
        foreach (var child in children)
            await DeleteTreeAsync(child).ConfigureAwait(false);
        await directory.DeleteIfExistsAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes a file. One a node leased (every segment, manifest and snapshot is) needs its lease: a
    /// lease of this run's own, taken after breaking whatever lease it has, works whoever held it.
    /// </summary>
    private static async ValueTask DeleteFileAsync(ShareFileClient file, CancellationToken ct)
    {
        try
        {
            await file.DeleteIfExistsAsync(cancellationToken: ct).ConfigureAwait(false);
        }
        catch (RequestFailedException leased) when (leased.Status == 412)
        {
            await file.GetShareLeaseClient().BreakAsync(ct).ConfigureAwait(false);
            var lease = file.GetShareLeaseClient(Guid.NewGuid().ToString("D"));
            await lease.AcquireAsync(cancellationToken: ct).ConfigureAwait(false);
            await file.DeleteIfExistsAsync(new ShareFileRequestConditions { LeaseId = lease.LeaseId }, ct).ConfigureAwait(false);
        }
    }

    private static string ConnectionString(string flag, string account)
    {
        var variable = account[FromEnvironment.Length..];
        return Environment.GetEnvironmentVariable(variable) is { Length: > 0 } value
            ? value
            : throw new InvalidOperationException($"{flag} {account}: the environment variable {variable} is not set.");
    }
}
