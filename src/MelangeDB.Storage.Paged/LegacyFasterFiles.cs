using Microsoft.Extensions.Logging;

namespace MelangeDB.Storage.Paged;

/// <summary>
/// The files 0.5's FASTER engine kept in <c>HotStore:Path</c>: <c>main.hlog.N</c> and
/// <c>blob.hlog.N</c>, one per hybrid-log segment. FASTER deleted them on close, so they survive only
/// a 0.5 process that was killed, and only where its device did not delete on close by itself (on
/// Linux; Windows removes them when the handle goes).
/// <para>
/// They are swept when the paged store opens, before the engine does. Like every file in that
/// directory they are a stale projection by the store's own contract (each space opens empty and is
/// rebuilt from the commit log), and 0.5 swept exactly these names on every start too, so deleting
/// them is no new risk. Leaving them would keep up to the size of a 0.5 hybrid log on disk for good,
/// because nothing from 0.6 on ever opens or deletes them, and that disk is the headroom compaction's
/// <c>HotStore:Compaction:MinFreeDiskBytes</c> guards. They are never read: MelangeLog's segments are
/// <c>main.mlog.N</c> and <c>blob.mlog.N</c>, and it opens only files it wrote in the same run.
/// </para>
/// <para>
/// A file that cannot be deleted fails the start, as it did under 0.5: the one process that would
/// hold one open is a 0.5 store still running on the same directory, which is a misconfiguration
/// this store must not run beside. Removed in 0.7 with the rest of the FASTER names.
/// </para>
/// </summary>
internal static class LegacyFasterFiles
{
    /// <summary>The name prefixes 0.5's <c>FasterPagedKvFactory</c> wrote and swept, main space then blob space.</summary>
    internal static readonly string[] Prefixes = ["main.hlog", "blob.hlog"];

    /// <summary>
    /// Deletes every file in <paramref name="directory"/> (not below it) whose name starts with one of
    /// <see cref="Prefixes"/>, logging EventId 1521 once with the count and bytes when there were any.
    /// </summary>
    public static void Sweep(string directory, ILogger logger)
    {
        if (!Directory.Exists(directory))
            return;

        var count = 0;
        long bytes = 0;
        foreach (var prefix in Prefixes)
        {
            foreach (var file in Directory.EnumerateFiles(directory, prefix + "*"))
            {
                // The search pattern's wildcard is looser than a prefix on some platforms (8.3 names).
                if (!Path.GetFileName(file).StartsWith(prefix, StringComparison.Ordinal))
                    continue;
                var length = new FileInfo(file).Length;
                File.Delete(file);
                count++;
                bytes += length;
            }
        }

        if (count > 0)
            Removed(logger, count, bytes, Path.GetFullPath(directory), null);
    }

    private static readonly Action<ILogger, int, long, string, Exception?> Removed =
        LoggerMessage.Define<int, long, string>(
            LogLevel.Information,
            new EventId(1521, "LegacyFasterFilesRemoved"),
            "Removed {Count} file(s), {Bytes} bytes, that the FASTER engine (removed in 0.6) left in {Path}. " +
            "They were a stale projection of the commit log, which the store is rebuilt from.");
}
