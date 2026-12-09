using Azure;
using Azure.Identity;
using Azure.Storage.Blobs;
using Azure.Storage.Files.Shares;
using Azure.Storage.Files.Shares.Models;
using Azure.Storage.Files.Shares.Specialized;

namespace MelangeDB.StorageThreads;

/// <summary>
/// What a run on a real account wrote, removed when it ends: the run's own blob container, or its
/// own directory in the share. The share itself is the account's and is never touched.
/// </summary>
internal static class Cleanup
{
    public static BlobContainerClient Container(Settings settings, string container) =>
        (settings.BlobConnectionString is { } connection
            ? new BlobServiceClient(connection)
            : new BlobServiceClient(new Uri(settings.BlobUri!), new DefaultAzureCredential())).GetBlobContainerClient(container);

    /// <summary>The run's directory, reached as the driver reaches the share: with an identity, the backup intent.</summary>
    public static ShareDirectoryClient ShareDirectory(Settings settings, string prefix)
    {
        var client = settings.FilesConnectionString is { } connection
            ? new ShareClient(connection, settings.Share)
            : new ShareClient(
                new Uri($"{settings.FilesUri!.TrimEnd('/')}/{Uri.EscapeDataString(settings.Share)}"),
                new DefaultAzureCredential(),
                new ShareClientOptions { ShareTokenIntent = ShareTokenIntent.Backup });
        return client.GetDirectoryClient(prefix);
    }

    /// <summary>Deletes a directory and everything under it, breaking any lease a node left on a file.</summary>
    public static async Task DeleteTreeAsync(ShareDirectoryClient directory)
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
}
