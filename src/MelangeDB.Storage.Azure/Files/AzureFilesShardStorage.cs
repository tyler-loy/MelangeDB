using System.Diagnostics;
using System.Globalization;
using System.Runtime.ExceptionServices;
using System.Text;
using Azure.Identity;
using Azure.Storage.Files.Shares;
using Azure.Storage.Files.Shares.Models;
using MelangeDB.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace MelangeDB.Storage.Azure;

/// <summary>
/// Beta. Cluster shard storage on Azure Files, reached through its REST API only, never mounted
/// (<c>Cluster:ShardStorage = AzureFiles</c>, road-to-0.6 phase 40). The share is each shard's system
/// of record; the node's <c>Cluster:ShardDataPath</c> holds a working copy, materialized again on
/// every open.
/// <para>
/// <b>The fence is the lease.</b> Every file the driver writes is leased by the incarnation writing
/// it, and nothing that has a lease is written, resized or deleted without its ID. Opening a shard
/// under a term: read the manifest, refusing a higher term; take the manifest's lease (break and
/// acquire); read it again, which nothing can change now, refusing a higher term; claim it, so a
/// lower takeover stands down; take the lease of every segment and growing file it names that is
/// not sealed; only then read them; and write the new manifest under the lease. A former owner's
/// next write, under its own lease, is refused, and every write it was told had succeeded happened
/// before the lease was taken, so the new owner reads it. Files are created only under a temporary
/// name and renamed without replacing, because creating over a file empties it.
/// </para>
/// <para>The <see cref="IShardStorage"/> interface is unstable before 1.0.</para>
/// </summary>
public sealed partial class AzureFilesShardStorage : IShardStorage
{
    internal const string ManifestName = "manifest";
    private const string IdentityName = "cluster.id";
    private const string StorageName = "Azure Files shard storage";

    /// <summary>How many manifests are read at once when every shard's is wanted.</summary>
    private const int ManifestReaders = 16;

    private readonly ShardShare _share;
    private readonly string _prefix;
    private readonly TimeSpan _minAppendInterval;
    private readonly ILoggerFactory _loggers;
    private readonly ILogger _logger;
    private volatile bool _shareReady;

    /// <param name="cluster">The node's cluster options: <c>Cluster:AzureFiles:*</c> and <c>Cluster:FailureTimeoutMs</c>, the deadline past which a write fails.</param>
    /// <param name="loggerFactory">The host's logger factory, if any.</param>
    /// <param name="configureClient">Adjusts the Azure SDK's client options, such as its transport. The driver does its own retrying, so the SDK's is off unless this turns it on.</param>
    /// <exception cref="InvalidOperationException">The settings name no account, or two, or no share.</exception>
    public AzureFilesShardStorage(ClusterOptions cluster, ILoggerFactory? loggerFactory = null, Action<ShareClientOptions>? configureClient = null)
        : this(cluster, loggerFactory, CreateShare(cluster, configureClient))
    {
    }

    /// <summary>Over a share reached through <paramref name="share"/>: the seam the tests put an in-memory share behind.</summary>
    internal AzureFilesShardStorage(ClusterOptions cluster, ILoggerFactory? loggerFactory, IShareFiles share)
    {
        ArgumentNullException.ThrowIfNull(cluster);
        ArgumentNullException.ThrowIfNull(share);
        var settings = cluster.AzureFiles;
        Validate(settings);
        Tuning.MaxSegmentBytes = settings.SegmentBytes;
        _loggers = loggerFactory ?? NullLoggerFactory.Instance;
        _logger = _loggers.CreateLogger<AzureFilesShardStorage>();
        _share = new ShardShare(
            share, TimeSpan.FromMilliseconds(Math.Max(1, cluster.FailureTimeoutMs)), _logger, new StorageWorkers("Azure Files", settings.IoThreads));
        var prefix = settings.Prefix.Trim('/');
        _prefix = prefix.Length == 0 ? "" : prefix + "/";
        _minAppendInterval = TimeSpan.FromMilliseconds(settings.MinAppendIntervalMs);
    }

    /// <summary>The smallest and largest <c>Cluster:AzureFiles:SegmentBytes</c>.</summary>
    internal const long MinSegmentBytes = 1L << 20, MaxSegmentBytes = 1L << 30;

    private static void Validate(AzureFilesShardStorageOptions settings)
    {
        if (settings.MinAppendIntervalMs < 0)
            throw new InvalidOperationException("Cluster:AzureFiles:MinAppendIntervalMs is negative.");
        if (settings.IoThreads is < 0 or > StorageWorkers.MaxConfigurableThreads)
        {
            throw new InvalidOperationException(
                $"Cluster:AzureFiles:IoThreads is {settings.IoThreads}; it must be from 0 (automatic) to {StorageWorkers.MaxConfigurableThreads}.");
        }

        if (settings.SegmentBytes is < MinSegmentBytes or > MaxSegmentBytes)
        {
            throw new InvalidOperationException(
                $"Cluster:AzureFiles:SegmentBytes is {settings.SegmentBytes}; it must be from {MinSegmentBytes} (1 MiB) to {MaxSegmentBytes} (1 GiB).");
        }
    }

    private static ShareFilesClient CreateShare(ClusterOptions cluster, Action<ShareClientOptions>? configureClient)
    {
        ArgumentNullException.ThrowIfNull(cluster);
        var settings = cluster.AzureFiles;
        Validate(settings);
        var hasUri = !string.IsNullOrWhiteSpace(settings.ServiceUri);
        if (hasUri == !string.IsNullOrWhiteSpace(settings.ConnectionString))
        {
            throw new InvalidOperationException(
                "Cluster:ShardStorage is AzureFiles: set exactly one of Cluster:AzureFiles:ServiceUri (the account's file endpoint, with " +
                "DefaultAzureCredential) and Cluster:AzureFiles:ConnectionString.");
        }

        if (string.IsNullOrWhiteSpace(settings.Share))
            throw new InvalidOperationException("Cluster:AzureFiles:Share is empty.");

        var options = new ShareClientOptions();
        options.Retry.MaxRetries = 0;
        if (hasUri)
        {
            // The Files REST API takes an identity only for a request that says it is for backup,
            // which a role such as Storage File Data Privileged Contributor allows.
            options.ShareTokenIntent = ShareTokenIntent.Backup;
        }

        configureClient?.Invoke(options);
        var share = hasUri
            ? new ShareClient(new Uri($"{settings.ServiceUri.TrimEnd('/')}/{Uri.EscapeDataString(settings.Share)}"), new DefaultAzureCredential(), options)
            : new ShareClient(settings.ConnectionString, settings.Share, options);
        return new ShareFilesClient(share);
    }

    public ShardStorageKind Kind => ShardStorageKind.AzureFiles;

    internal AzureFilesTuning Tuning { get; } = new();

    /// <summary>Test hook: runs after each step of a takeover, named.</summary>
    internal Action<string>? TakeoverStep { get; set; }

    /// <summary>Test hook: runs after each step of a delete, named.</summary>
    internal Action<string>? DeleteStep { get; set; }

    /// <summary>Test hook: runs after each step of a read, named.</summary>
    internal Action<string>? ReadStep { get; set; }

    private int _damagedReads;

    /// <summary>Test hook: reads of a shard that did not parse and were made again, which only a range read while it was written should cause.</summary>
    internal int DamagedReads => Volatile.Read(ref _damagedReads);

    internal ShardShare Share => _share;

    /// <summary>The storage's own threads, shared by every store and mirror it opens.</summary>
    internal StorageWorkers Workers => _share.Workers;

    internal string Prefix => _prefix;

    internal string ShardRoot(ulong shard) => $"{_prefix}shard-{shard.ToString(CultureInfo.InvariantCulture)}/";

    /// <summary>The lease ID an incarnation writes under: its own name, as the GUID the service wants.</summary>
    internal static string LeaseIdOf(string owner) => Guid.ParseExact(owner, "N").ToString("D");

    /// <summary>A version of a saved file in an incarnation's state directory.</summary>
    internal static string StateFileName(string stateRoot, string file, long version) => $"{stateRoot}{file}~{version:D20}";

    public IShardStore Open(ShardStoreRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        var log = request.Options.CommitLog;
        if (log.FsyncPolicy == FsyncPolicy.OsBuffered || !log.GroupCommit)
        {
            throw new InvalidOperationException(
                "Cluster:ShardStorage = AzureFiles needs CommitLog:FsyncPolicy OnCommit or Interval and CommitLog:GroupCommit true.");
        }

        try
        {
            return Take(request);
        }
        catch (Exception exception) when (StorageRequests.IsRefusal(exception))
        {
            throw new ShardStorageUnavailableException(_share.Refused($"Azure Files refused this node while it opened shard {request.Shard}", exception), exception);
        }
    }

    private AzureFilesShardStore Take(ShardStoreRequest request)
    {
        EnsureShare();
        var started = Stopwatch.GetTimestamp();
        var shardRoot = WorkingCopies.Root(request.Options.Cluster.ShardDataPath, request.Shard);
        var mirror = request.Mirror as AzureFilesShardMirror;
        if (mirror is not null && (mirror.Shard != request.Shard || mirror.Storage != this))
            mirror = null;

        var directory = Path.Combine(shardRoot, Guid.NewGuid().ToString("N"));
        for (var attempt = 1; attempt <= 100; attempt++)
        {
            if (TryTakeOver(request, mirror?.Directory ?? directory, Guid.NewGuid().ToString("N"), ref mirror) is { } opened)
            {
                LogOpened(
                    _logger, request.Shard, request.Term, opened.HeadLsn, opened.Manifest.Segments.Count,
                    Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                return new AzureFilesShardStore(opened);
            }

            // Another takeover is taking the leases back: let one of them finish.
            Thread.Sleep(Random.Shared.Next(5, 20 + Math.Min(attempt, 20) * 5));
        }

        throw new ShardStorageUnavailableException(
            $"Shard {request.Shard} could not be taken under term {request.Term}: it kept changing while it was read.");
    }

    /// <summary>The term a manifest shows to a takeover: its owner's, or a claim's above it.</summary>
    private static long TermShown(ShardManifest manifest) => Math.Max(manifest.Term, manifest.Taking?.Term ?? 0);

    private static void RefuseLowerTerm(ShardManifest manifest, ShardStoreRequest request)
    {
        var shown = TermShown(manifest);
        if (shown <= request.Term)
            return;
        throw new StaleTermException(
            manifest.Deleted && manifest.Term == shown
                ? $"Shard {request.Shard} in Azure Files was deleted at ownership term {manifest.Term}, and this owner holds " +
                  $"term {request.Term}. A shard key that is visited again starts once its term is above that."
                : $"Shard {request.Shard} in Azure Files is at ownership term {shown}, and this owner holds term {request.Term}: " +
                  "another node has owned the shard since, or is taking it.",
            shown,
            request.Term);
    }

    /// <summary>
    /// One attempt to take the shard, as an incarnation of its own; null when something changed under
    /// it, to be tried again from the manifest. The order is the fence.
    /// </summary>
    private AzureFilesShardStore.Opened? TryTakeOver(
        ShardStoreRequest request, string directory, string owner, ref AzureFilesShardMirror? mirror)
    {
        var root = ShardRoot(request.Shard);
        var manifestPath = root + ManifestName;
        var lease = LeaseIdOf(owner);

        // 1. Read the manifest, and refuse a higher term before touching anything.
        var first = _share.TryReadManifest(manifestPath, stable: false);
        if (first is null)
        {
            // A new shard: an empty manifest, created only if absent, which is then taken as any is.
            CreateEmptyManifest(root);
            first = _share.TryReadManifest(manifestPath, stable: false);
            if (first is null)
                return null;
        }

        RefuseLowerTerm(first.Manifest, request);
        TakeoverStep?.Invoke("read");

        // 2. Take the manifest's lease: from here no former owner changes it.
        if (_share.TakeLease(manifestPath, lease) != LeaseTaken.Taken)
            return null;

        // 3. Read it again, which nothing changes now, and claim it, so a lower takeover stands down.
        var held = _share.TryReadManifest(manifestPath, stable: true);
        if (held is null)
            return null;
        try
        {
            RefuseLowerTerm(held.Manifest, request);
        }
        catch (StaleTermException)
        {
            _share.TryReleaseLease(manifestPath, lease);
            throw;
        }

        var slot = held.Slot;
        var sequence = held.Sequence;
        if (!TryWriteManifest(manifestPath, held.Manifest with { Taking = new(request.Term, owner) }, lease, ref slot, ref sequence))
            return null;
        var current = held.Manifest.Deleted ? new ShardManifest { Term = request.Term, Owner = "" } : held.Manifest;
        TakeoverStep?.Invoke("leased");

        // 4. Take the lease of everything a former owner may still write. From here its writes are
        // refused, and each length is final.
        foreach (var segment in current.Segments)
        {
            if (!segment.Sealed && _share.TakeLease(segment.Name, lease) != LeaseTaken.Taken)
                return null;
        }

        foreach (var appended in current.Appended)
        {
            if (_share.TakeLease(appended.Name, lease) == LeaseTaken.Contended)
                return null;
        }

        TakeoverStep?.Invoke("sealed");

        // 5. Only then read them.
        var segments = new List<ShardManifest.Segment>(current.Segments.Count + 1);
        ulong head;
        if (mirror?.Promote(current, request.Term) is { } kept)
        {
            if (!kept.Complete)
                return null;
            WorkingCopies.Prepare(request.Options.Cluster.ShardDataPath, request.Shard, StorageName, directory);
            segments.AddRange(kept.Segments);
            head = kept.HeadLsn;
        }
        else
        {
            if (mirror is not null)
            {
                mirror = null;
                directory = Path.Combine(WorkingCopies.Root(request.Options.Cluster.ShardDataPath, request.Shard), owner);
            }

            WorkingCopies.Prepare(request.Options.Cluster.ShardDataPath, request.Shard, StorageName, directory, request.Mirror?.Directory);
            if (Directory.Exists(directory))
                Directory.Delete(directory, recursive: true);
            var logDirectory = Path.Combine(directory, "log");
            Directory.CreateDirectory(logDirectory);
            foreach (var (file, content) in current.Files)
                WorkingCopies.WriteLocal(directory, file, Convert.FromBase64String(content));
            if (current.Snapshot is { } snapshot && !TryDownloadWhole(snapshot.Name, Path.Combine(logDirectory, "melange.snapshot")))
                return null;

            using var materializer = new ShardLogMaterializer(logDirectory, request.Term, current.BaseLsn);
            var temp = Path.Combine(logDirectory, "segment.download");
            foreach (var segment in current.Segments)
            {
                if (SegmentSize(segment) is not { } size || _share.TryReadSegment(segment.Name, 0, size, temp, Tuning.ReadWindowBytes) is null)
                    return null;
                ulong? last;
                using (var stream = new FileStream(temp, FileMode.Open, FileAccess.Read))
                    last = materializer.AddSegment(segment.Term, stream, zeroTail: true);
                File.Delete(temp);
                if (last is not null)
                    segments.Add(segment with { Sealed = true, LastLsn = last });
            }

            materializer.Complete(current.Snapshot?.Lsn ?? 0);
            head = materializer.HeadLsn;
        }

        if (ReadState(current.State) is not { } state)
            return null;
        var files = state.Files;
        foreach (var (file, content) in ReadAppended(current))
            WorkingCopies.WriteLocal(directory, file, content);
        TakeoverStep?.Invoke("materialized");

        // The often-written files go into a directory of this incarnation's own before the manifest
        // points there, so a former owner's later writes are never read.
        var stateRoot = $"{root}state/{request.Term:D20}-{owner}/";
        var versions = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (file, content) in files)
        {
            WorkingCopies.WriteLocal(directory, file, content);
            var name = StateFileName(stateRoot, file, 1);
            if (!_share.CreateExclusive(name, content.Length, content))
                return null;
            versions[file] = name;
        }

        TakeoverStep?.Invoke("state-copied");

        var liveSize = Tuning.MaxSegmentBytes;
        var live = new WritableFile(AzureFilesShardStore.SegmentName(root, request.Term, 1, owner), 1, liveSize);
        if (!_share.CreateExclusive(live.Name, liveSize) || _share.TakeLease(live.Name, lease) != LeaseTaken.Taken)
            return null;
        TakeoverStep?.Invoke("segment-created");

        // 6. The new manifest, under the lease.
        var next = current with
        {
            Term = request.Term,
            Owner = owner,
            Deleted = false,
            Taking = null,
            Segments = [.. segments, new(live.Name, request.Term, Sealed: false, LastLsn: null) { Size = liveSize }],
            State = stateRoot,
        };
        if (!TryWriteManifest(manifestPath, next, lease, ref slot, ref sequence))
        {
            _share.DeleteLeased(live.Name, lease);
            foreach (var name in versions.Values)
                _share.DeleteUnleased(name);
            return null;
        }

        TakeoverStep?.Invoke("committed");
        foreach (var name in state.Names)
            _share.DeleteUnleased(name);
        if (current.State.Length > 0)
            RemoveDirectories(current.State);
        foreach (var segment in current.Segments.Where(s => next.Segments.All(kept => kept.Name != s.Name)))
            _share.DeleteLeased(segment.Name, lease);

        return new AzureFilesShardStore.Opened(
            _share,
            root,
            request.Shard,
            request.Term,
            owner,
            directory,
            request.Options.CommitLog,
            _minAppendInterval,
            Tuning,
            _logger,
            next,
            sequence,
            slot,
            live,
            head,
            versions,
            files);
    }

    /// <summary>A manifest naming nothing, at term 0, created only if there is none: what a new shard is taken from.</summary>
    private void CreateEmptyManifest(string root)
    {
        _share.EnsureDirectory(root.TrimEnd('/'));
        _share.CreateExclusive(
            root + ManifestName, ManifestSlots.FileBytes, ManifestSlots.Encode(1, new ShardManifest { Term = 0, Owner = "" }.Serialize()));
    }

    /// <summary>Writes the slot that does not hold the newest version, under the lease. False when the lease is lost.</summary>
    private bool TryWriteManifest(string path, ShardManifest manifest, string lease, ref int slot, ref long sequence)
    {
        try
        {
            _share.WriteManifest(path, 1 - slot, ManifestSlots.Encode(sequence + 1, manifest.Serialize()), lease);
        }
        catch (global::Azure.RequestFailedException failed) when (ShardShare.IsLeaseLost(failed) || failed.Status == 404)
        {
            return false;
        }

        slot = 1 - slot;
        sequence++;
        return true;
    }

    private long? SegmentSize(ShardManifest.Segment segment) => segment.Size ?? _share.TryGetSize(segment.Name);

    private bool TryDownloadWhole(string name, string localPath) =>
        _share.TryGetSize(name) is { } size && _share.TryDownload(name, 0, size, localPath);

    /// <summary>The saved files in a state directory: the newest version of each, and every version's name. Null when one went while it was read.</summary>
    private (Dictionary<string, byte[]> Files, List<string> Names)? ReadState(string stateRoot)
    {
        var files = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        if (stateRoot.Length == 0)
            return (files, []);
        var listed = _share.ListTree(stateRoot.TrimEnd('/')).Files;
        var newest = new Dictionary<string, (long Version, string Name)>(StringComparer.Ordinal);
        foreach (var name in listed)
        {
            if (name.Contains(ShardShare.TemporaryMarker, StringComparison.Ordinal))
                continue;
            var relative = name[stateRoot.Length..];
            var tilde = relative.LastIndexOf('~');
            if (tilde < 0 || !long.TryParse(relative.AsSpan(tilde + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var version))
                continue;
            var file = relative[..tilde];
            if (!newest.TryGetValue(file, out var known) || known.Version < version)
                newest[file] = (version, name);
        }

        foreach (var (file, (_, name)) in newest)
        {
            if (_share.TryReadAll(name) is not { } content)
                return null; // Replaced by a newer version meanwhile.
            files[file] = content;
        }

        return (files, listed);
    }

    /// <summary>The files that only grow, whole, in the order written. A write that failed left zeros at a part's end, which are dropped.</summary>
    private List<(string File, byte[] Content)> ReadAppended(ShardManifest manifest)
    {
        var result = new List<(string, byte[])>();
        foreach (var group in manifest.Appended.GroupBy(static a => a.File, StringComparer.Ordinal))
        {
            using var whole = new MemoryStream();
            foreach (var appended in group)
            {
                if (_share.TryReadAll(appended.Name) is { } part)
                    whole.Write(part.AsSpan(0, part.AsSpan().LastIndexOfAnyExcept((byte)0) + 1));
            }

            result.Add((group.Key, whole.ToArray()));
        }

        return result;
    }

    /// <summary>Removes a state directory and what is under it that is empty. Litter if anything is left.</summary>
    private void RemoveDirectories(string directory)
    {
        var (_, directories) = _share.ListTree(directory.TrimEnd('/'));
        foreach (var child in directories)
            _share.TryDeleteDirectory(child);
        _share.TryDeleteDirectory(directory.TrimEnd('/'));
    }

    /// <summary>
    /// A random value kept in <c>{Prefix}/cluster.id</c>, created if missing: whoever reads the same
    /// one is looking at the same share and prefix, however each spells the account.
    /// </summary>
    /// <para>
    /// Refused while a <see cref="Push"/> into the share has not finished: a node does not register
    /// before it has read the identity, so no cluster runs on a share that holds only some of the shards
    /// it was meant to.
    /// </para>
    /// <exception cref="ShardStorageUnavailableException">The storage refused the request, or a push into it has not finished.</exception>
    public string? ReadIdentity()
    {
        try
        {
            EnsureShare();
            if (ReadPushMarker() is { } pending)
                throw new ShardStorageUnavailableException(PushUnfinished(pending));
            return ReadOrCreateIdentity();
        }
        catch (Exception exception) when (StorageRequests.IsRefusal(exception))
        {
            throw new ShardStorageUnavailableException(_share.Refused("Azure Files refused this node while it read the storage's identity", exception), exception);
        }
    }

    private string ReadOrCreateIdentity()
    {
        var name = _prefix + IdentityName;
        while (true)
        {
            // Written whole before it had its name, so it is never read half made.
            if (_share.TryReadAll(name) is { } stored)
                return Encoding.ASCII.GetString(stored);
            var created = Guid.NewGuid().ToString("N");
            var bytes = Encoding.ASCII.GetBytes(created);
            if (_share.CreateExclusive(name, bytes.Length, bytes))
                return created;
        }
    }

    public IReadOnlyList<ulong> ListShards()
    {
        EnsureShare();
        return [.. ListShardDirectories().Where(shard => TryReadManifest(shard) is { Manifest.Deleted: false })];
    }

    private StoredManifest? TryReadManifest(ulong shard) => _share.TryReadManifest(ShardRoot(shard) + ManifestName, stable: false);

    /// <summary>Every shard that has a directory, in ascending order, whether or not it has a manifest.</summary>
    private List<ulong> ListShardDirectories()
    {
        var shards = new List<ulong>();
        foreach (var entry in _share.TryList(_prefix.TrimEnd('/')) ?? [])
        {
            if (entry.IsDirectory && entry.Name.StartsWith("shard-", StringComparison.Ordinal)
                && ulong.TryParse(entry.Name.AsSpan("shard-".Length), NumberStyles.None, CultureInfo.InvariantCulture, out var shard))
            {
                shards.Add(shard);
            }
        }

        shards.Sort();
        return shards;
    }

    public IReadOnlyList<StoredShardFile> ReadPublishedFiles(string relativePath)
    {
        ArgumentException.ThrowIfNullOrEmpty(relativePath);
        EnsureShare();
        var shards = ListShardDirectories();
        var contents = new byte[]?[shards.Count];
        try
        {
            _share.Workers.ForEach(shards.Count, ManifestReaders, i =>
            {
                if (TryReadManifest(shards[i]) is { } read && read.Manifest.Files.TryGetValue(relativePath, out var content))
                    contents[i] = Convert.FromBase64String(content);
            });
        }
        catch (AggregateException aggregate)
        {
            ExceptionDispatchInfo.Throw(aggregate.InnerExceptions[0]);
        }

        var files = new List<StoredShardFile>(shards.Count);
        for (var i = 0; i < shards.Count; i++)
        {
            if (contents[i] is { } content)
                files.Add(new StoredShardFile(shards[i], content));
        }

        return files;
    }

    public ulong? ReserveOriginator(ulong shard, ushort originator)
    {
        EnsureShare();

        // One file per originator, created only if absent, holding the shard that took it. It is
        // never changed and never deleted, a reaped shard's included.
        var name = $"{_prefix}originator/{originator.ToString("D5", CultureInfo.InvariantCulture)}";
        var content = Encoding.ASCII.GetBytes(shard.ToString(CultureInfo.InvariantCulture));
        while (true)
        {
            if (_share.CreateExclusive(name, content.Length, content))
                return null;
            if (_share.TryReadAll(name) is not { } held)
                continue;
            if (!ulong.TryParse(Encoding.ASCII.GetString(held), NumberStyles.None, CultureInfo.InvariantCulture, out var holder))
                throw new InvalidDataException($"'{name}' does not hold a shard number.");
            return holder == shard ? null : holder;
        }
    }

    public IShardCopy? Read(ulong shard, string scratchDirectory)
    {
        ArgumentException.ThrowIfNullOrEmpty(scratchDirectory);
        EnsureShare();
        var directory = Path.Combine(scratchDirectory, $"read-{shard.ToString(CultureInfo.InvariantCulture)}-{Guid.NewGuid():N}");
        return ReadInto(shard, directory) is null ? null : new ScratchShardCopy(directory);
    }

    /// <summary>Reads the shard into <paramref name="directory"/>, laid out as a shard's directory. Null when there is no such shard.</summary>
    internal (long Term, ulong HeadLsn)? ReadInto(ulong shard, string directory)
    {
        var damaged = 0;
        for (var attempt = 1; attempt <= 100; attempt++)
        {
            try
            {
                switch (TryCopy(shard, directory, out var read))
                {
                    case Copied.Yes:
                        return read;
                    case Copied.NoSuchShard:
                        ScratchShardCopy.Remove(directory);
                        return null;
                    default:
                        ScratchShardCopy.Remove(directory);
                        break;
                }
            }
            catch (InvalidDataException) when (++damaged < 3)
            {
                // Read while a range was being written, perhaps: what is whole is whole the next time.
                Interlocked.Increment(ref _damagedReads);
                ScratchShardCopy.Remove(directory);
            }
        }

        throw new ShardStorageUnavailableException($"Shard {shard} could not be read: it kept changing while it was.");
    }

    private enum Copied
    {
        Yes,
        NoSuchShard,
        Changed,
    }

    /// <summary>
    /// One read of the shard without fencing anything. Two orderings keep it whole while its owner
    /// writes: the saved files before the log (none is stored ahead of the log it names), and the
    /// segments read last first (the owner writes to a segment only once it has finished with the one
    /// before it, so a segment that holds anything proves the earlier ones complete by the time they
    /// are read).
    /// </summary>
    private Copied TryCopy(ulong shard, string directory, out (long Term, ulong HeadLsn) read)
    {
        read = default;
        if (TryReadManifest(shard) is not { Manifest: { Deleted: false } manifest })
            return Copied.NoSuchShard;
        ReadStep?.Invoke("read");

        var logDirectory = Path.Combine(directory, "log");
        Directory.CreateDirectory(logDirectory);
        foreach (var (file, content) in manifest.Files)
            WorkingCopies.WriteLocal(directory, file, Convert.FromBase64String(content));
        if (ReadState(manifest.State) is not { } state)
            return Copied.Changed;
        foreach (var (file, content) in state.Files)
            WorkingCopies.WriteLocal(directory, file, content);
        foreach (var (file, content) in ReadAppended(manifest))
            WorkingCopies.WriteLocal(directory, file, content);

        if (manifest.Snapshot is { } snapshot && !TryDownloadWhole(snapshot.Name, Path.Combine(logDirectory, "melange.snapshot")))
            return Copied.Changed;
        ReadStep?.Invoke("snapshot");

        var temps = new string[manifest.Segments.Count];
        for (var i = manifest.Segments.Count - 1; i >= 0; i--)
        {
            var segment = manifest.Segments[i];
            temps[i] = Path.Combine(logDirectory, $"segment-{i}.download");
            if (SegmentSize(segment) is not { } size || _share.TryReadSegment(segment.Name, 0, size, temps[i], Tuning.ReadWindowBytes) is null)
                return Copied.Changed;
            ReadStep?.Invoke("measured");
        }

        using var materializer = new ShardLogMaterializer(logDirectory, manifest.Term, manifest.BaseLsn);
        for (var i = 0; i < manifest.Segments.Count; i++)
        {
            using (var stream = new FileStream(temps[i], FileMode.Open, FileAccess.Read))
                materializer.AddSegment(manifest.Segments[i].Term, stream, zeroTail: true);
            File.Delete(temps[i]);
            ReadStep?.Invoke("downloaded");
        }

        materializer.Complete(manifest.Snapshot?.Lsn ?? 0);
        read = (manifest.Term, materializer.HeadLsn);
        return Copied.Yes;
    }

    public IShardMirror? Follow(ulong shard, string shardDataPath)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardDataPath);
        var directory = Path.Combine(WorkingCopies.Root(shardDataPath, shard), "replica-" + Guid.NewGuid().ToString("N"));
        WorkingCopies.Prepare(shardDataPath, shard, StorageName, directory);
        return new AzureFilesShardMirror(this, _share, shard, ShardRoot(shard) + ManifestName, directory);
    }

    /// <summary>Makes sure the share is there, on SMB, before first use.</summary>
    internal void Prepare() => EnsureShare();

    public bool Delete(ulong shard, long term)
    {
        EnsureShare();
        var root = ShardRoot(shard);
        var manifestPath = root + ManifestName;
        var deleter = Guid.NewGuid().ToString("N");
        var lease = LeaseIdOf(deleter);
        long deletedAt;
        for (var attempt = 1; ; attempt++)
        {
            if (attempt > 100)
                throw new ShardStorageUnavailableException($"Shard {shard} could not be deleted: it kept changing.");
            var read = TryReadManifest(shard);
            if (read is null)
            {
                // Nothing there: a tombstone all the same, so that no late owner of this term creates it.
                CreateEmptyManifest(root);
                continue;
            }

            if (read.Manifest.Deleted)
            {
                deletedAt = read.Manifest.Term; // Deleted before: finish removing what was left.
                break;
            }

            if (TermShown(read.Manifest) > term)
                return false; // A later owner has it, or is taking it.

            // Fence first, as a takeover does: the manifest's lease, then everything a former owner
            // may write. Then the tombstone, under the lease.
            if (_share.TakeLease(manifestPath, lease) != LeaseTaken.Taken)
                continue;
            var held = _share.TryReadManifest(manifestPath, stable: true);
            if (held is null)
                continue;
            if (held.Manifest.Deleted || TermShown(held.Manifest) > term)
            {
                _share.TryReleaseLease(manifestPath, lease);
                if (!held.Manifest.Deleted)
                    return false;
                deletedAt = held.Manifest.Term;
                break;
            }

            var fenced = true;
            foreach (var segment in held.Manifest.Segments.Where(static s => !s.Sealed))
                fenced &= _share.TakeLease(segment.Name, lease) != LeaseTaken.Contended;
            foreach (var appended in held.Manifest.Appended)
                fenced &= _share.TakeLease(appended.Name, lease) != LeaseTaken.Contended;
            if (!fenced)
                continue;

            DeleteStep?.Invoke("sealed");
            var tombstone = new ShardManifest { Term = term + 1, Owner = deleter, Deleted = true };
            var slot = held.Slot;
            var sequence = held.Sequence;
            if (TryWriteManifest(manifestPath, tombstone, lease, ref slot, ref sequence))
            {
                deletedAt = tombstone.Term;
                break;
            }
        }

        DeleteStep?.Invoke("deleted");

        // Only what an owner from before the tombstone wrote: names carry the term, and a shard
        // created again under this key, which may be happening now, writes under a later one.
        var (files, directories) = _share.ListTree(root.TrimEnd('/'));
        foreach (var name in files)
        {
            if (WorkingCopies.TermOf(name.AsSpan(root.Length)) is not { } written || written >= deletedAt)
                continue;
            if (IsNeverLeased(name[root.Length..]))
                _share.DeleteUnleased(name);
            else
                _share.DeleteLeased(name, lease);
        }

        foreach (var child in directories)
        {
            if (WorkingCopies.TermOf(child.AsSpan(root.Length)) is { } written && written < deletedAt)
                _share.TryDeleteDirectory(child);
        }

        return true;
    }

    /// <summary>Whether a stored name is a file that never has a lease: a temporary, or a saved file's version.</summary>
    private static bool IsNeverLeased(string relativeName) =>
        relativeName.Contains(ShardShare.TemporaryMarker, StringComparison.Ordinal) || relativeName.StartsWith("state/", StringComparison.Ordinal);

    /// <summary>Checks once that the share exists and speaks SMB, and makes the prefix's directory.</summary>
    private void EnsureShare()
    {
        if (_shareReady)
            return;
        ShareProtocols? protocol;
        try
        {
            protocol = _share.Run($"read the share '{_share.Files.ShareName}'", ct => _share.Files.GetProtocol(ct));
        }
        catch (global::Azure.RequestFailedException failed) when (failed.Status == 404)
        {
            throw new InvalidOperationException(
                $"The Azure Files share '{_share.Files.ShareName}' (Cluster:AzureFiles:Share) does not exist. The driver never creates " +
                "a share: provision it, with the size and IOPS the cluster needs, and start again.",
                failed);
        }

        if (protocol == ShareProtocols.Nfs)
        {
            throw new InvalidOperationException(
                $"The Azure Files share '{_share.Files.ShareName}' uses the NFS protocol, which has no REST access. Use a share on the SMB " +
                "protocol: the driver reaches it through the REST API only, never mounted.");
        }

        _share.EnsureDirectory(_prefix.TrimEnd('/'));
        _shareReady = true;
    }

    [LoggerMessage(EventId = 1903, EventName = "ShardStorageOpened", Level = LogLevel.Information,
        Message = "Shard {Shard} was taken from Azure Files under term {Term} at LSN {Head}, {Segments} segment(s), in {Milliseconds:F0}ms.")]
    private static partial void LogOpened(ILogger logger, ulong shard, long term, ulong head, int segments, double milliseconds);
}
