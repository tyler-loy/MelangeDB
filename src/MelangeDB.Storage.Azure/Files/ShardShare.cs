using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using Azure;
using Microsoft.Extensions.Logging;
using Microsoft.Win32.SafeHandles;

namespace MelangeDB.Storage.Azure;

/// <summary>What <see cref="ShardShare.TakeLease"/> came to.</summary>
internal enum LeaseTaken
{
    /// <summary>This incarnation holds the file's lease; whoever held it before is refused from here on.</summary>
    Taken,

    /// <summary>The file does not exist.</summary>
    Missing,

    /// <summary>Someone else kept taking it back: another takeover is running.</summary>
    Contended,
}

/// <summary>
/// The share, reached one way: every request is retried on a transient failure until a deadline, and
/// the driver's two rules for writing are kept here.
/// <list type="bullet">
/// <item><b>No file is created over another.</b> Creating a file that exists empties it, leased or
/// not unless its lease refuses, so every file is created under a temporary name of its own and
/// renamed into place without replacing anything (<see cref="CreateExclusive"/>).</item>
/// <item><b>Nothing that has a lease is changed without it.</b> After a lease is broken the service
/// accepts a write that carries no lease ID, so a write that carried none could land after a
/// takeover. Every write, resize and delete of a leased file carries the writer's lease ID; files
/// that are never leased (temporaries, saved files' versions, the identity and reservations) are
/// written only before they get their name, and never change after.</item>
/// </list>
/// </summary>
internal sealed partial class ShardShare
{
    /// <summary>The most one write range carries, and the size of each ranged read.</summary>
    public const int RangeBytes = 4 << 20;

    /// <summary>Ranged reads in flight at once for one download.</summary>
    public const int Concurrency = 8;

    /// <summary>The marker in a temporary name; listings leave such files out.</summary>
    public const string TemporaryMarker = ".tmp-";

    private const uint MaxRecordBytes = 256 * 1024 * 1024;
    private const long MaxWindow = 64L << 20;
    private readonly ConcurrentDictionary<string, bool> _directories = new(StringComparer.Ordinal);
    private readonly ILogger _logger;

    /// <param name="workers">The storage's threads, for ranged reads' helpers; a set of its own when null.</param>
    public ShardShare(IShareFiles files, TimeSpan deadline, ILogger logger, StorageWorkers? workers = null)
    {
        Files = files;
        _logger = logger;
        Requests = new StorageRequests("Azure Files", deadline, logger);
        Workers = workers ?? new StorageWorkers("Azure Files");
    }

    public IShareFiles Files { get; }

    /// <summary>The storage's own threads, which every store and mirror on this share does its background work on.</summary>
    public StorageWorkers Workers { get; }

    /// <summary>The size of each ranged read: <see cref="RangeBytes"/>; tests shrink it, so that a small file is read in many ranges.</summary>
    internal int ReadRangeBytes { get; set; } = RangeBytes;

    public StorageRequests Requests { get; }

    public TimeSpan Deadline => Requests.Deadline;

    /// <summary>
    /// A refusal's message: <paramref name="what"/>, then what the service said. A full share is named
    /// as such, because what fixes it is the share's provisioned size, not another node.
    /// </summary>
    public string Refused(string what, Exception refusal) => StorageRequests.IsShareFull(refusal)
        ? $"{what}: the share '{Files.ShareName}' is full; raise its provisioned size (403 {StorageRequests.ShareFull})."
        : $"{what}{StorageRequests.Describe(refusal)}.";

    /// <summary>Refused because the lease named is not the file's any more (or never was): someone else took the file.</summary>
    public static bool IsLeaseLost(RequestFailedException failed) => failed.Status == 412;

    public T Run<T>(string operation, Func<CancellationToken, T> request) => Requests.Run(operation, request);

    public void Run(string operation, Action<CancellationToken> request) => Requests.Run(operation, ct =>
    {
        request(ct);
        return true;
    });

    public static string Parent(string path)
    {
        var slash = path.LastIndexOf('/');
        return slash < 0 ? "" : path[..slash];
    }

    /// <summary>Creates a directory and its parents, each at most once per process unless it is found gone.</summary>
    public void EnsureDirectory(string path)
    {
        path = path.Trim('/');
        if (path.Length == 0 || _directories.ContainsKey(path))
            return;
        var at = 0;
        while (at >= 0)
        {
            at = path.IndexOf('/', at + 1);
            var level = at < 0 ? path : path[..at];
            if (_directories.ContainsKey(level))
                continue;
            try
            {
                Run($"create the directory '{level}'", ct => Files.CreateDirectory(level, ct));
            }
            catch (RequestFailedException failed) when (failed.Status == 409)
            {
                // There already, or made by this call's own earlier try.
            }

            _directories[level] = true;
        }
    }

    private void ForgetDirectories(string path)
    {
        foreach (var known in _directories.Keys)
        {
            if (known == path || known.StartsWith(path + "/", StringComparison.Ordinal) || path.StartsWith(known + "/", StringComparison.Ordinal))
                _directories.TryRemove(known, out _);
        }
    }

    /// <summary>
    /// Creates <paramref name="path"/> with <paramref name="size"/> bytes, the first of which are
    /// <paramref name="content"/>, only if nothing has that name: the file is made under a temporary
    /// name, filled, and renamed without replacing. False when the name is taken. A rename whose answer
    /// was lost is recognised by its temporary name being gone, which nobody else knows.
    /// </summary>
    public bool CreateExclusive(string path, long size, ReadOnlyMemory<byte> content = default)
    {
        var parent = Parent(path);
        EnsureDirectory(parent);
        var temps = new List<string>();
        try
        {
            string temp;
            for (var pass = 0; ; pass++)
            {
                try
                {
                    // A new temporary name on each try: a create whose answer was lost must not be
                    // repeated over the file it made.
                    temp = Run($"create '{path}'", ct =>
                    {
                        var name = $"{path}{TemporaryMarker}{Guid.NewGuid():N}";
                        lock (temps)
                            temps.Add(name);
                        Files.CreateFile(name, size, ct);
                        return name;
                    });
                    break;
                }
                catch (RequestFailedException failed) when (failed.Status == 404 && pass == 0)
                {
                    ForgetDirectories(parent); // Removed since this process made it.
                    EnsureDirectory(parent);
                }
            }

            for (var offset = 0; offset < content.Length; offset += RangeBytes)
            {
                var piece = content.Slice(offset, Math.Min(RangeBytes, content.Length - offset));
                var at = offset;
                Run($"write '{temp}'", ct => Files.Write(temp, at, piece, leaseId: null, ct));
            }

            var attempts = 0;
            try
            {
                Run($"create '{path}'", ct =>
                {
                    attempts++;
                    Files.Rename(temp, path, ct);
                });
            }
            catch (RequestFailedException failed) when (failed.Status == 409)
            {
                // Taken, unless it was this call's own rename whose answer was lost.
                if (TryGetSize(temp) is not null)
                    return false;
            }
            catch (RequestFailedException failed) when (failed.Status == 404 && attempts > 1)
            {
                // The temporary name is gone: an earlier try renamed it.
            }

            lock (temps)
                temps.Remove(temp);
            return true;
        }
        finally
        {
            foreach (var abandoned in temps)
                DeleteUnleased(abandoned);
        }
    }

    /// <summary>
    /// Takes the file's lease for <paramref name="leaseId"/>: acquires it, or, while another lease is
    /// held, breaks it and acquires. From here every write under any other lease ID is refused. A lease
    /// this incarnation already holds, because an acquire's answer was lost, is found to be its own by a
    /// change only the holder may make, which changes nothing: setting the file's size to what it is.
    /// </summary>
    public LeaseTaken TakeLease(string path, string leaseId)
    {
        for (var round = 0; round < 5; round++)
        {
            var tries = 0;
            try
            {
                Run($"lease '{path}'", ct =>
                {
                    tries++;
                    Files.AcquireLease(path, leaseId, ct);
                });
                return LeaseTaken.Taken;
            }
            catch (RequestFailedException failed) when (failed.Status == 404)
            {
                return LeaseTaken.Missing;
            }
            catch (RequestFailedException failed) when (failed.Status == 409)
            {
                if (tries > 1 && HoldsLease(path, leaseId))
                    return LeaseTaken.Taken; // An earlier try arrived.

                try
                {
                    Run($"break the lease on '{path}'", ct => Files.BreakLease(path, ct));
                }
                catch (RequestFailedException broken) when (broken.Status == 404)
                {
                    return LeaseTaken.Missing;
                }
                catch (RequestFailedException broken) when (broken.Status == 409)
                {
                    // Released meanwhile: there is nothing to break.
                }
            }
        }

        return LeaseTaken.Contended;
    }

    /// <summary>Whether the file's lease is <paramref name="leaseId"/>: whether the holder's no-op, its size set to what it is, is accepted.</summary>
    private bool HoldsLease(string path, string leaseId)
    {
        try
        {
            var size = Run($"read '{path}'", ct => Files.GetSize(path, ct));
            Run($"check the lease on '{path}'", ct => Files.Resize(path, size, leaseId, ct));
            return true;
        }
        catch (RequestFailedException failed) when (IsLeaseLost(failed) || failed.Status == 404)
        {
            return false;
        }
    }

    /// <summary>Gives the lease back, if this incarnation still holds it. Only saves the next taker a break.</summary>
    public void TryReleaseLease(string path, string leaseId)
    {
        try
        {
            Run($"release the lease on '{path}'", ct => Files.ReleaseLease(path, leaseId, ct));
        }
        catch (Exception exception) when (exception is RequestFailedException or IOException)
        {
            LogCleanupFailed(_logger, path, exception.Message);
        }
    }

    /// <summary>The file's content, or null when it does not exist.</summary>
    public byte[]? TryReadAll(string path)
    {
        try
        {
            return Run($"read '{path}'", ct => Files.ReadAll(path, ct));
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
            return null;
        }
    }

    /// <summary>The file's size, or null when it does not exist.</summary>
    public long? TryGetSize(string path)
    {
        try
        {
            return Run($"read '{path}'", ct => Files.GetSize(path, ct));
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
            return null;
        }
    }

    /// <summary>The manifest's newest whole version, its sequence and slot; null when there is no manifest.</summary>
    /// <param name="stable">
    /// Whether this caller holds the manifest's lease, so nothing writes it meanwhile: then a manifest
    /// with no whole slot is damage. Without the lease a slot may be read while it is written, and the
    /// read is tried again.
    /// </param>
    public StoredManifest? TryReadManifest(string path, bool stable)
    {
        for (var attempt = 1; ; attempt++)
        {
            StoredManifest? best = null;
            for (var slot = 0; slot < 2; slot++)
            {
                byte[] bytes;
                try
                {
                    var at = ManifestSlots.Offset(slot);
                    bytes = Run($"read '{path}'", ct => Files.Read(path, at, ManifestSlots.ReadWindow, ct));
                    if (ManifestSlots.Length(bytes) is { } length && length > bytes.Length)
                        bytes = Run($"read '{path}'", ct => Files.Read(path, at, length, ct));
                }
                catch (RequestFailedException failed) when (failed.Status == 404)
                {
                    return null;
                }

                if (ManifestSlots.Decode(bytes) is { } version && (best is null || version.Sequence > best.Sequence))
                    best = new StoredManifest(ShardManifest.Parse(version.Content, path), version.Sequence, slot);
            }

            if (best is not null)
                return best;
            if (stable || attempt >= 5)
                throw new InvalidDataException($"'{path}' holds no whole version of the shard's manifest in either slot; it is damaged.");
            Thread.Sleep(20 * attempt); // A read that met a write: the next one will not.
        }
    }

    /// <summary>Writes one manifest slot under the lease. Throws the service's 412 when the lease is lost.</summary>
    public void WriteManifest(string path, int slot, byte[] encoded, string leaseId) =>
        Run($"write '{path}'", ct => Files.Write(path, ManifestSlots.Offset(slot), encoded, leaseId, ct));

    /// <summary>
    /// Writes bytes <c>[from, to)</c> of a file to a new local file, fetching up to
    /// <see cref="Concurrency"/> ranges at once (<see cref="Fetch"/>). False when the file does not exist.
    /// </summary>
    public bool TryDownload(string path, long from, long to, string localPath)
    {
        try
        {
            Requests.RunBulk($"download '{path}'", ct =>
            {
                using var file = File.OpenHandle(localPath, FileMode.Create, FileAccess.Write, FileShare.None);
                Fetch(path, from, from, to, file, ct);
                return true;
            });
            return true;
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
            return false;
        }
    }

    /// <summary>
    /// Reads a log segment, a file of a fixed <paramref name="size"/>, from <paramref name="from"/> (a
    /// frame boundary) to the end of what was written: the first frame header that is all zero, or
    /// the end of the file. Reads grow from <paramref name="window"/> bytes, so that a segment with
    /// little in it costs little. The local file holds what was read from <paramref name="from"/> on,
    /// which may run past the end into zeros; <see cref="Core.ShardLogMaterializer"/> with a zero tail
    /// takes it from there and judges what is damage. Returns the end of the frames found, measured by
    /// their lengths alone, or null when the segment does not exist.
    /// </summary>
    public long? TryReadSegment(string path, long from, long size, string localPath, long window)
    {
        try
        {
            return Requests.RunBulk($"download '{path}'", ct =>
            {
                using var file = File.OpenHandle(localPath, FileMode.Create, FileAccess.ReadWrite, FileShare.None);
                var downloaded = from;
                var scan = from;
                var step = window;
                Span<byte> header = stackalloc byte[8];

                void FetchTo(long target)
                {
                    var to = Math.Min(size, Math.Max(target, downloaded + step));
                    Fetch(path, from, downloaded, to, file, ct);
                    downloaded = to;
                    step = Math.Min(step * 2, MaxWindow);
                }

                while (true)
                {
                    if (scan + header.Length > size)
                    {
                        // The rest is shorter than a frame header: the materializer judges it.
                        if (downloaded < size)
                            FetchTo(size);
                        return scan;
                    }

                    if (downloaded < scan + header.Length)
                        FetchTo(scan + header.Length);
                    RandomAccess.Read(file, header, scan - from);
                    if (header.IndexOfAnyExcept((byte)0) < 0)
                        return scan;
                    var length = BinaryPrimitives.ReadUInt32LittleEndian(header);
                    if (length > MaxRecordBytes)
                        return scan; // Damage, which the materializer reports.
                    var next = scan + header.Length + length;
                    if (next > size)
                    {
                        if (downloaded < size)
                            FetchTo(size);
                        return scan; // A frame past the end of the file: damage, likewise.
                    }

                    if (downloaded < next)
                        FetchTo(Math.Min(size, next + header.Length));
                    scan = next;
                }
            });
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
            return null;
        }
    }

    /// <summary>
    /// Bytes <c>[from, to)</c> of the file into <paramref name="file"/> at their offset from
    /// <paramref name="origin"/>, ranges side by side: on the calling thread and the storage's own,
    /// never the thread pool's.
    /// </summary>
    private void Fetch(string path, long origin, long from, long to, SafeFileHandle file, CancellationToken ct)
    {
        var length = to - from;
        if (length <= 0)
            return;
        var rangeBytes = ReadRangeBytes;
        var ranges = (int)((length + rangeBytes - 1) / rangeBytes);
        if (ranges == 1)
        {
            RandomAccess.Write(file, Files.Read(path, from, (int)length, ct), from - origin);
            return;
        }

        try
        {
            Workers.ForEach(ranges, Concurrency, index =>
            {
                ct.ThrowIfCancellationRequested();
                var offset = from + ((long)index * rangeBytes);
                var count = (int)Math.Min(rangeBytes, to - offset);
                RandomAccess.Write(file, Files.Read(path, offset, count, ct), offset - origin);
            });
        }
        catch (AggregateException failed)
        {
            // As one request would fail: a missing file or a refusal must reach the callers that look for them.
            ExceptionDispatchInfo.Capture(
                failed.InnerExceptions.FirstOrDefault(static e => !StorageRequests.IsTransient(e)) ?? failed.InnerExceptions[0]).Throw();
        }
    }

    /// <summary>
    /// Deletes a file that is or may be leased: under <paramref name="leaseId"/>, taking the lease first
    /// when another holds it. Litter if it fails: nothing names it any more.
    /// </summary>
    public void DeleteLeased(string path, string leaseId)
    {
        try
        {
            try
            {
                Run($"delete '{path}'", ct => Files.Delete(path, leaseId, ct));
                return;
            }
            catch (RequestFailedException failed) when (failed.Status == 404)
            {
                return;
            }
            catch (RequestFailedException failed) when (IsLeaseLost(failed))
            {
                // Another's lease, or none.
            }

            if (TakeLease(path, leaseId) != LeaseTaken.Taken)
                return;
            Run($"delete '{path}'", ct => Files.Delete(path, leaseId, ct));
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
        }
        catch (Exception exception) when (exception is RequestFailedException or IOException)
        {
            LogCleanupFailed(_logger, path, exception.Message);
        }
    }

    /// <summary>Deletes a file that is never leased: a temporary, or a saved file's version. Litter if it fails.</summary>
    public void DeleteUnleased(string path)
    {
        try
        {
            Run($"delete '{path}'", ct => Files.Delete(path, leaseId: null, ct));
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
        }
        catch (Exception exception) when (exception is RequestFailedException or IOException)
        {
            LogCleanupFailed(_logger, path, exception.Message);
        }
    }

    /// <summary>Deletes a directory if it is empty. Litter if not.</summary>
    public void TryDeleteDirectory(string path)
    {
        try
        {
            Run($"delete the directory '{path}'", ct => Files.DeleteDirectory(path, ct));
            _directories.TryRemove(path, out _);
        }
        catch (Exception exception) when (exception is RequestFailedException or IOException)
        {
            LogCleanupFailed(_logger, path, exception.Message);
        }
    }

    /// <summary>A directory's entries, or null when it does not exist.</summary>
    public IReadOnlyList<ShareEntry>? TryList(string directory)
    {
        try
        {
            return Requests.RunBulk($"list '{directory}'", ct => Files.List(directory, ct));
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
            return null;
        }
    }

    /// <summary>
    /// Every file under a directory, by its path, recursively, temporaries included; and every
    /// directory, deepest first. Empty when it does not exist.
    /// </summary>
    public (List<string> Files, List<string> Directories) ListTree(string directory)
    {
        var files = new List<string>();
        var directories = new List<string>();
        var pending = new Stack<string>();
        pending.Push(directory.TrimEnd('/'));
        while (pending.TryPop(out var current))
        {
            if (TryList(current) is not { } entries)
                continue;
            foreach (var entry in entries)
            {
                var path = current.Length == 0 ? entry.Name : $"{current}/{entry.Name}";
                if (entry.IsDirectory)
                {
                    directories.Add(path);
                    pending.Push(path);
                }
                else
                {
                    files.Add(path);
                }
            }
        }

        directories.Reverse();
        return (files, directories);
    }

    [LoggerMessage(EventId = 1905, EventName = "ShardStorageCleanupFailed", Level = LogLevel.Debug,
        Message = "The file '{Name}' in Azure Files, which nothing names any more, could not be removed and is left behind: {Reason}")]
    private static partial void LogCleanupFailed(ILogger logger, string name, string reason);
}

/// <summary>A manifest as read: its content, the sequence of its version, and the slot holding it.</summary>
internal sealed record StoredManifest(ShardManifest Manifest, long Sequence, int Slot);
