using Microsoft.Extensions.Logging.Abstractions;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// Removes what a test left in a real share: every file under a directory, leased or not, then the
/// directories. Only for a real share, which outlives the run; the in-memory one goes with the test.
/// A cleanup that fails leaves litter and never fails the test.
/// </summary>
internal static class ShareCleanup
{
    public static void DeleteTree(IShareFiles share, string directory)
    {
        directory = directory.Trim('/');
        if (directory.Length == 0)
            return; // Never the share's root.
        try
        {
            var files = new ShardShare(share, TimeSpan.FromSeconds(10), NullLogger.Instance);
            var lease = Guid.NewGuid().ToString("D");
            var (paths, directories) = files.ListTree(directory);

            // Deleting under a lease taken for the purpose works for a file leased by anyone, or by nobody.
            Parallel.ForEach(paths, new ParallelOptions { MaxDegreeOfParallelism = 8 }, path => files.DeleteLeased(path, lease));
            foreach (var child in directories)
                files.TryDeleteDirectory(child);
            files.TryDeleteDirectory(directory);
        }
        catch (Exception)
        {
            // Litter; the share is kept for testing.
        }
    }
}
