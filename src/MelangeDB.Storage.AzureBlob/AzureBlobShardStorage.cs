using System.Diagnostics;
using System.Globalization;
using System.Runtime.ExceptionServices;
using System.Text;
using Azure;
using Azure.Identity;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using MelangeDB.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace MelangeDB.Storage.AzureBlob;

/// <summary>
/// Beta. Cluster shard storage on Azure Blob Storage (<c>Cluster:ShardStorage = AzureBlob</c>,
/// road-to-0.6 phase 39). The storage account is each shard's system of record; the node's
/// <c>Cluster:ShardDataPath</c> holds a working copy, materialized again on every open.
/// <para>
/// <b>The fence.</b> Opening a shard under a term seals every log segment the manifest names, after
/// which the service refuses a former owner's appends and the length it read is final; then it
/// replaces the manifest conditionally, after which the former owner cannot change it either. Every
/// append the former owner was told had succeeded happened before the seal, so the new owner reads
/// it. Every blob is created with <c>If-None-Match: *</c>, because creating over a sealed blob would
/// empty and unseal it.
/// </para>
/// <para>The <see cref="IShardStorage"/> interface is unstable before 1.0.</para>
/// </summary>
public sealed partial class AzureBlobShardStorage : IShardStorage
{
    /// <summary>Marks a directory as this driver's working copy, the only kind it will empty.</summary>
    internal const string WorkingCopyMarker = ShardStoreRequest.WorkingCopyMarker;

    private const string ManifestName = "manifest.json";
    private readonly ShardBlobs _blobs;
    private readonly string _prefix;
    private readonly TimeSpan _minAppendInterval;
    private readonly ILoggerFactory _loggers;
    private readonly ILogger _logger;
    private volatile bool _containerReady;

    /// <param name="cluster">The node's cluster options: <c>Cluster:AzureBlob:*</c> and <c>Cluster:FailureTimeoutMs</c>, the deadline past which a write fails.</param>
    /// <param name="loggerFactory">The host's logger factory, if any.</param>
    /// <param name="configureClient">Adjusts the Azure SDK's client options, such as its transport. The driver does its own retrying, so the SDK's is off unless this turns it on.</param>
    /// <exception cref="InvalidOperationException">The settings name no account, or two.</exception>
    public AzureBlobShardStorage(ClusterOptions cluster, ILoggerFactory? loggerFactory = null, Action<BlobClientOptions>? configureClient = null)
    {
        ArgumentNullException.ThrowIfNull(cluster);
        var settings = cluster.AzureBlob;
        var hasUri = !string.IsNullOrWhiteSpace(settings.ServiceUri);
        if (hasUri == !string.IsNullOrWhiteSpace(settings.ConnectionString))
        {
            throw new InvalidOperationException(
                "Cluster:ShardStorage is AzureBlob: set exactly one of Cluster:AzureBlob:ServiceUri (the account, with " +
                "DefaultAzureCredential) and Cluster:AzureBlob:ConnectionString.");
        }

        if (string.IsNullOrWhiteSpace(settings.Container))
            throw new InvalidOperationException("Cluster:AzureBlob:Container is empty.");
        if (settings.MinAppendIntervalMs < 0)
            throw new InvalidOperationException("Cluster:AzureBlob:MinAppendIntervalMs is negative.");

        var options = new BlobClientOptions();
        options.Retry.MaxRetries = 0;
        configureClient?.Invoke(options);
        var service = hasUri
            ? new BlobServiceClient(new Uri(settings.ServiceUri), new DefaultAzureCredential(), options)
            : new BlobServiceClient(settings.ConnectionString, options);

        _loggers = loggerFactory ?? NullLoggerFactory.Instance;
        _logger = _loggers.CreateLogger<AzureBlobShardStorage>();
        _blobs = new ShardBlobs(
            service.GetBlobContainerClient(settings.Container),
            TimeSpan.FromMilliseconds(Math.Max(1, cluster.FailureTimeoutMs)),
            _logger);
        var prefix = settings.Prefix.Trim('/');
        _prefix = prefix.Length == 0 ? "" : prefix + "/";
        _minAppendInterval = TimeSpan.FromMilliseconds(settings.MinAppendIntervalMs);
    }

    public ShardStorageKind Kind => ShardStorageKind.AzureBlob;

    internal AzureBlobTuning Tuning { get; } = new();

    /// <summary>Test hook: runs after each step of a takeover, named.</summary>
    internal Action<string>? TakeoverStep { get; set; }

    /// <summary>Test hook: runs after each step of a delete, named.</summary>
    internal Action<string>? DeleteStep { get; set; }

    internal BlobContainerClient Container => _blobs.Container;

    internal string ShardRoot(ulong shard) => $"{_prefix}shard-{shard.ToString(CultureInfo.InvariantCulture)}/";

    public IShardStore Open(ShardStoreRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        var log = request.Options.CommitLog;
        if (log.FsyncPolicy == FsyncPolicy.OsBuffered || !log.GroupCommit)
        {
            // Before anything is fenced: the log would refuse after the shard was taken.
            throw new InvalidOperationException(
                "Cluster:ShardStorage = AzureBlob needs CommitLog:FsyncPolicy OnCommit or Interval and CommitLog:GroupCommit true.");
        }

        try
        {
            return Take(request);
        }
        catch (Exception exception) when (ShardBlobs.IsRefusal(exception))
        {
            // A credential or a permission this node lacks, as far as the cluster is concerned the
            // same as not reaching the account: another node may.
            throw new ShardStorageUnavailableException(
                $"Azure Blob storage refused this node while it opened shard {request.Shard}.", exception);
        }
    }

    private AzureBlobShardStore Take(ShardStoreRequest request)
    {
        EnsureContainer();
        var started = Stopwatch.GetTimestamp();
        var shardRoot = WorkingRoot(request.Options.Cluster.ShardDataPath, request.Shard);
        var mirror = request.Mirror as AzureBlobShardMirror;
        if (mirror is not null && (mirror.Shard != request.Shard || mirror.Storage != this))
            mirror = null;

        // Every open has a directory of its own: a former owner of this shard in this process, or
        // one that is fenced and still running, writes its files by path, and must never reach a
        // newer one's. A replica's copy is used instead while the open can carry on from it.
        var directory = Path.Combine(shardRoot, Guid.NewGuid().ToString("N"));
        for (var attempt = 1; attempt <= 100; attempt++)
        {
            // Each attempt is an incarnation of its own, so what an abandoned one wrote is never in
            // the way of the next.
            if (TryTakeOver(request, mirror?.Directory ?? directory, Guid.NewGuid().ToString("N"), ref mirror) is { } opened)
            {
                LogOpened(
                    _logger, request.Shard, request.Term, opened.HeadLsn, opened.Manifest.Segments.Count,
                    Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                return new AzureBlobShardStore(opened);
            }
        }

        throw new ShardStorageUnavailableException(
            $"Shard {request.Shard} could not be taken under term {request.Term}: it kept changing while it was read.");
    }

    /// <summary>
    /// One attempt to take the shard; null when something changed under it, to be tried again from
    /// the manifest. The order is the fence: read the manifest, seal what it names, read what is
    /// sealed, and replace the manifest only if it is still the one read.
    /// </summary>
    private AzureBlobShardStore.Opened? TryTakeOver(
        ShardStoreRequest request, string directory, string owner, ref AzureBlobShardMirror? mirror)
    {
        var root = ShardRoot(request.Shard);
        var manifestName = root + ManifestName;
        var read = _blobs.TryRead(manifestName);
        var current = read is { } found
            ? ShardManifest.Parse(found.Content, manifestName)
            : new ShardManifest { Term = request.Term, Owner = "" };
        ETag? etag = read?.ETag;
        if (current.Term > request.Term)
        {
            throw new StaleTermException(
                current.Deleted
                    ? $"Shard {request.Shard} in Azure Blob storage was deleted at ownership term {current.Term}, and this owner " +
                      $"holds term {request.Term}. A shard key that is visited again starts once its term is above that."
                    : $"Shard {request.Shard} in Azure Blob storage is at ownership term {current.Term}, and this owner holds " +
                      $"term {request.Term}: another node has owned the shard since.",
                current.Term,
                request.Term);
        }

        // A deleted shard's manifest names nothing: from here this is a new shard.
        if (current.Deleted)
            current = new ShardManifest { Term = request.Term, Owner = "" };
        TakeoverStep?.Invoke("read");

        // From here no append to anything listed is accepted, and each length is final.
        foreach (var segment in current.Segments)
        {
            if (!segment.Sealed && !_blobs.TrySeal(segment.Name))
                return null;
        }

        foreach (var appended in current.Appended)
            _blobs.TrySeal(appended.Name);
        TakeoverStep?.Invoke("sealed");

        var segments = new List<ShardManifest.Segment>(current.Segments.Count + 1);
        ulong head;
        if (mirror?.Promote(current, request.Term) is { } kept)
        {
            if (!kept.Complete)
                return null; // Something it needed went while it fetched it: read the manifest again.
            PrepareWorkingRoot(request.Options.Cluster.ShardDataPath, request.Shard, directory);
            segments.AddRange(kept.Segments);
            head = kept.HeadLsn;
        }
        else
        {
            // No copy, or one that cannot be carried on from: fetch the shard whole. The copy
            // stays as it is: its follower may still be read before the caller disposes it.
            if (mirror is not null)
            {
                mirror = null;
                directory = Path.Combine(WorkingRoot(request.Options.Cluster.ShardDataPath, request.Shard), owner);
            }

            // Not the copy's directory, whatever an earlier attempt of this open used.

            PrepareWorkingRoot(request.Options.Cluster.ShardDataPath, request.Shard, directory, request.Mirror?.Directory);
            if (Directory.Exists(directory))
                Directory.Delete(directory, recursive: true); // An earlier attempt's.
            var logDirectory = Path.Combine(directory, "log");
            Directory.CreateDirectory(logDirectory);
            foreach (var (file, content) in current.Files)
                WriteLocal(directory, file, Convert.FromBase64String(content));
            if (current.Snapshot is { } snapshot && !_blobs.TryDownload(snapshot.Name, Path.Combine(logDirectory, "melange.snapshot")))
                return null;

            using var materializer = new ShardLogMaterializer(logDirectory, request.Term, current.BaseLsn);
            var temp = Path.Combine(logDirectory, "segment.download");
            foreach (var segment in current.Segments)
            {
                if (!_blobs.TryDownload(segment.Name, temp))
                    return null;
                ulong? last;
                using (var stream = new FileStream(temp, FileMode.Open, FileAccess.Read))
                    last = materializer.AddSegment(segment.Term, stream);
                File.Delete(temp);

                // An empty sealed segment will never hold anything: forget it.
                if (last is not null)
                    segments.Add(segment with { Sealed = true, LastLsn = last });
            }

            materializer.Complete(current.Snapshot?.Lsn ?? 0);
            head = materializer.HeadLsn;
        }

        var files = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        var previousState = current.State.Length == 0 ? [] : _blobs.List(current.State);
        foreach (var name in previousState)
        {
            if (_blobs.TryRead(name) is not { } state)
                return null;
            files[name[current.State.Length..]] = state.Content;
        }

        foreach (var group in current.Appended.GroupBy(static a => a.File, StringComparer.Ordinal))
        {
            using var whole = new MemoryStream();
            foreach (var appended in group)
            {
                if (_blobs.TryRead(appended.Name) is { } part)
                    whole.Write(part.Content);
            }

            WriteLocal(directory, group.Key, whole.ToArray());
        }

        TakeoverStep?.Invoke("materialized");

        // The often-written files go into a prefix of this incarnation's own before the manifest
        // points there, so a former owner's later writes are never read.
        var stateRoot = $"{root}state/{request.Term:D20}-{owner}/";
        var tags = new Dictionary<string, ETag>(StringComparer.Ordinal);
        foreach (var (file, content) in files)
        {
            WriteLocal(directory, file, content);
            if (_blobs.TryWrite(stateRoot + file, content, null) is not { } tag)
                return null;
            tags[file] = tag;
        }

        TakeoverStep?.Invoke("state-copied");

        var live = new WritableBlob(AzureBlobShardStore.SegmentName(root, request.Term, 1, owner), 1);
        _blobs.CreateOwnAppendBlob(live.Name);
        TakeoverStep?.Invoke("segment-created");

        var next = current with
        {
            Term = request.Term,
            Owner = owner,
            Segments = [.. segments, new(live.Name, request.Term, Sealed: false, LastLsn: null)],
            State = stateRoot,
        };
        if (_blobs.TryWrite(manifestName, next.Serialize(), etag) is not { } written)
        {
            // Someone changed the manifest since it was read: read it again, and seal what it names.
            _blobs.TryDelete(live.Name);
            foreach (var file in tags.Keys)
                _blobs.TryDelete(stateRoot + file);
            return null;
        }

        TakeoverStep?.Invoke("committed");
        foreach (var name in previousState)
            _blobs.TryDelete(name);
        foreach (var segment in current.Segments.Where(s => next.Segments.All(kept => kept.Name != s.Name)))
            _blobs.TryDelete(segment.Name);

        return new AzureBlobShardStore.Opened(
            _blobs,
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
            written,
            live,
            head,
            tags,
            files);
    }

    /// <summary>
    /// A random value kept in <c>{Prefix}/cluster.id</c>, created if missing: whoever reads the same
    /// one is looking at the same account, container and prefix, however each spells the account.
    /// <para>
    /// Refused while a <see cref="Push"/> into the storage has not finished: a node does not register
    /// before it has read the identity, so no cluster runs on a storage that holds only some of the
    /// shards it was meant to.
    /// </para>
    /// </summary>
    /// <exception cref="ShardStorageUnavailableException">The storage refused the request, or a push into it has not finished.</exception>
    public string? ReadIdentity()
    {
        try
        {
            EnsureContainer();
            if (ReadPushMarker() is { } pending)
                throw new ShardStorageUnavailableException(PushUnfinished(pending.Marker));
            return ReadOrCreateIdentity();
        }
        catch (Exception exception) when (ShardBlobs.IsRefusal(exception))
        {
            throw new ShardStorageUnavailableException("Azure Blob storage refused this node while it read the storage's identity.", exception);
        }
    }

    private string ReadOrCreateIdentity()
    {
        var name = _prefix + IdentityName;
        while (true)
        {
            if (_blobs.TryRead(name) is { } stored)
                return Encoding.ASCII.GetString(stored.Content);
            var created = Guid.NewGuid().ToString("N");
            if (_blobs.TryWrite(name, Encoding.ASCII.GetBytes(created), null) is not null)
                return created;
        }
    }

    private const string IdentityName = "cluster.id";

    public IReadOnlyList<ulong> ListShards()
    {
        EnsureContainer();
        return [.. ListShardPrefixes().Where(shard => TryReadManifest(shard) is { Manifest.Deleted: false })];
    }

    private (ShardManifest Manifest, ETag ETag)? TryReadManifest(ulong shard)
    {
        var name = ShardRoot(shard) + ManifestName;
        return _blobs.TryRead(name) is { } read ? (ShardManifest.Parse(read.Content, name), read.ETag) : null;
    }

    /// <summary>Every shard that has a blob under it, in ascending order, whether or not it still has a manifest.</summary>
    private List<ulong> ListShardPrefixes()
    {
        var prefixes = _blobs.RunBulk("list the shards", ct => _blobs.Container
            .GetBlobsByHierarchy(BlobTraits.None, BlobStates.None, "/", _prefix, ct)
            .Where(static item => item.IsPrefix)
            .Select(static item => item.Prefix)
            .ToList());
        var shards = new List<ulong>();
        foreach (var prefix in prefixes)
        {
            var name = prefix[_prefix.Length..].TrimEnd('/');
            if (name.StartsWith("shard-", StringComparison.Ordinal)
                && ulong.TryParse(name.AsSpan("shard-".Length), NumberStyles.None, CultureInfo.InvariantCulture, out var shard))
            {
                shards.Add(shard);
            }
        }

        shards.Sort();
        return shards;
    }

    /// <summary>How many manifests are read at once when every shard's is wanted.</summary>
    private const int ManifestReaders = 16;

    public IReadOnlyList<StoredShardFile> ReadPublishedFiles(string relativePath)
    {
        ArgumentException.ThrowIfNullOrEmpty(relativePath);
        EnsureContainer();
        var shards = ListShardPrefixes();
        var contents = new byte[]?[shards.Count];

        // One request a shard, read side by side, because a node does this as it registers and as a
        // new shard first opens. A failure fails the whole read: a shard left out would read as a
        // shard that holds nothing.
        try
        {
            Parallel.For(0, shards.Count, new ParallelOptions { MaxDegreeOfParallelism = ManifestReaders }, i =>
            {
                var name = ShardRoot(shards[i]) + ManifestName;
                if (_blobs.TryRead(name) is { } read
                    && ShardManifest.Parse(read.Content, name).Files.TryGetValue(relativePath, out var content))
                {
                    contents[i] = Convert.FromBase64String(content);
                }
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
        EnsureContainer();

        // One blob per originator, created only if it does not exist, holding the shard that took
        // it. It is never replaced and never deleted, a reaped shard's included.
        var name = $"{_prefix}originator/{originator.ToString("D5", CultureInfo.InvariantCulture)}";
        var content = Encoding.ASCII.GetBytes(shard.ToString(CultureInfo.InvariantCulture));
        while (true)
        {
            if (_blobs.TryWrite(name, content, null) is not null)
                return null;
            if (_blobs.TryRead(name) is not { } held)
                continue;
            if (!ulong.TryParse(Encoding.ASCII.GetString(held.Content), NumberStyles.None, CultureInfo.InvariantCulture, out var holder))
                throw new InvalidDataException($"'{name}' does not hold a shard number.");
            return holder == shard ? null : holder;
        }
    }

    public IShardCopy? Read(ulong shard, string scratchDirectory)
    {
        ArgumentException.ThrowIfNullOrEmpty(scratchDirectory);
        EnsureContainer();
        var directory = Path.Combine(scratchDirectory, $"read-{shard.ToString(CultureInfo.InvariantCulture)}-{Guid.NewGuid():N}");
        return ReadInto(shard, directory) is null ? null : new ShardCopy(directory);
    }

    /// <summary>
    /// Reads the shard into <paramref name="directory"/>, which must not exist yet, laid out as a
    /// shard's directory. Null, with nothing left behind, when the storage holds no such shard.
    /// </summary>
    private (long Term, ulong HeadLsn)? ReadInto(ulong shard, string directory)
    {
        // Nothing is fenced, so the shard changes while it is read: a snapshot replaces another,
        // truncation removes segments, a new owner drops empty ones. Whatever is missing by the
        // time it is fetched means the manifest read is out of date: read it again.
        for (var attempt = 1; attempt <= 100; attempt++)
        {
            switch (TryCopy(shard, directory, out var read))
            {
                case Copied.Yes:
                    return read;
                case Copied.NoSuchShard:
                    ShardCopy.Remove(directory);
                    return null;
                default:
                    ShardCopy.Remove(directory);
                    break;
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

    /// <summary>Makes the container on first use.</summary>
    internal void Prepare() => EnsureContainer();

    /// <summary>Test hook: runs after each step of a read, named.</summary>
    internal Action<string>? ReadStep { get; set; }

    private Copied TryCopy(ulong shard, string directory, out (long Term, ulong HeadLsn) read)
    {
        read = default;
        if (TryReadManifest(shard) is not { Manifest: { Deleted: false } manifest })
            return Copied.NoSuchShard;
        ReadStep?.Invoke("read");

        var logDirectory = Path.Combine(directory, "log");
        Directory.CreateDirectory(logDirectory);
        foreach (var (file, content) in manifest.Files)
            WriteLocal(directory, file, Convert.FromBase64String(content));

        // The often-written files before the log: none was stored ahead of the log it refers to, so
        // the log read afterwards reaches whatever they name.
        if (manifest.State.Length > 0)
        {
            foreach (var name in _blobs.List(manifest.State))
            {
                if (_blobs.TryRead(name) is not { } state)
                    return Copied.Changed;
                WriteLocal(directory, name[manifest.State.Length..], state.Content);
            }
        }

        // The files that only grow, after the saved ones: a stored checkpoint never passes a dead
        // letter that is not stored, and these only gain lines after it was read.
        foreach (var group in manifest.Appended.GroupBy(static a => a.File, StringComparer.Ordinal))
        {
            using var whole = new MemoryStream();
            foreach (var appended in group)
            {
                if (_blobs.TryRead(appended.Name) is { } part)
                    whole.Write(part.Content);
            }

            WriteLocal(directory, group.Key, whole.ToArray());
        }

        if (manifest.Snapshot is { } snapshot && !_blobs.TryDownload(snapshot.Name, Path.Combine(logDirectory, "melange.snapshot")))
            return Copied.Changed;
        ReadStep?.Invoke("snapshot");

        // How much of each segment to take, the last first. The owner appends to a segment only
        // once it has finished with the one before it, so a segment that holds anything proves the
        // earlier ones are complete by the time they are measured: no gap can be left between them.
        var lengths = new long[manifest.Segments.Count];
        for (var i = manifest.Segments.Count - 1; i >= 0; i--)
        {
            if (_blobs.TryLength(manifest.Segments[i].Name) is not { } length)
                return Copied.Changed;
            lengths[i] = length;
            ReadStep?.Invoke("measured");
        }

        using var materializer = new ShardLogMaterializer(logDirectory, manifest.Term, manifest.BaseLsn);
        var temp = Path.Combine(logDirectory, "segment.download");
        for (var i = 0; i < manifest.Segments.Count; i++)
        {
            if (lengths[i] == 0)
                continue;
            var segment = manifest.Segments[i];
            if (!_blobs.TryDownloadRange(segment.Name, 0, lengths[i], temp))
                return Copied.Changed;
            using (var stream = new FileStream(temp, FileMode.Open, FileAccess.Read))
                materializer.AddSegment(segment.Term, stream);
            File.Delete(temp);
            ReadStep?.Invoke("downloaded");
        }

        materializer.Complete(manifest.Snapshot?.Lsn ?? 0);
        read = (manifest.Term, materializer.HeadLsn);
        return Copied.Yes;
    }

    /// <summary>A shard read into a scratch directory, removed with it.</summary>
    private sealed class ShardCopy(string directory) : IShardCopy
    {
        public string Directory => directory;

        public static void Remove(string directory)
        {
            try
            {
                if (System.IO.Directory.Exists(directory))
                    System.IO.Directory.Delete(directory, recursive: true);
            }
            catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
            {
                // Scratch left behind; nothing reads it again.
            }
        }

        public void Dispose() => Remove(directory);
    }

    public bool Delete(ulong shard, long term)
    {
        EnsureContainer();
        var root = ShardRoot(shard);
        var manifestName = root + ManifestName;
        long deletedAt;
        while (true)
        {
            var read = TryReadManifest(shard);
            if (read is { Manifest.Deleted: true } gone)
            {
                deletedAt = gone.Manifest.Term; // Deleted before: finish removing what was left.
                break;
            }

            if (read is { } live && live.Manifest.Term > term)
                return false; // A later owner has it, and its data.

            // Fence first: a former owner must not append to what is about to go. Then the manifest
            // becomes a tombstone, conditionally, so that a takeover which committed meanwhile is
            // seen, and one that has not committed finds the tombstone. The shard's originator
            // record goes with it (#335); its reservation stays.
            if (read is { } current)
            {
                foreach (var segment in current.Manifest.Segments)
                    _blobs.TrySeal(segment.Name);
                foreach (var appended in current.Manifest.Appended)
                    _blobs.TrySeal(appended.Name);
            }

            DeleteStep?.Invoke("sealed");
            var tombstone = new ShardManifest { Term = term + 1, Owner = Guid.NewGuid().ToString("N"), Deleted = true };
            if (_blobs.TryWrite(manifestName, tombstone.Serialize(), read?.ETag) is not null)
            {
                deletedAt = tombstone.Term;
                break;
            }
        }

        DeleteStep?.Invoke("deleted");

        // Only what an owner from before the tombstone wrote: names carry the term, and a shard
        // created again under this name, which may be happening now, writes under a later one.
        foreach (var name in _blobs.List(root))
        {
            if (TermOf(name.AsSpan(root.Length)) is { } written && written < deletedAt)
                _blobs.TryDelete(name);
        }

        return true;
    }

    /// <summary>The term in a shard blob's name (<c>log/{term}/…</c>, <c>state/{term}-…</c>), or null for a name without one.</summary>
    internal static long? TermOf(ReadOnlySpan<char> relativeName)
    {
        var slash = relativeName.IndexOf('/');
        return slash > 0
            && relativeName.Length >= slash + 21
            && long.TryParse(relativeName.Slice(slash + 1, 20), NumberStyles.None, CultureInfo.InvariantCulture, out var term)
                ? term
                : null;
    }

    private void EnsureContainer()
    {
        if (_containerReady)
            return;
        _blobs.Run($"create the container '{_blobs.Container.Name}'", ct => _blobs.Container.CreateIfNotExists(cancellationToken: ct));
        _containerReady = true;
    }

    /// <summary>The shard's local folder: the marker, and one directory for each open or copy of it.</summary>
    internal static string WorkingRoot(string shardDataPath, ulong shard) =>
        Path.Combine(shardDataPath, $"shard-{shard.ToString(CultureInfo.InvariantCulture)}");

    /// <summary>
    /// Makes the shard's local folder ready and removes what earlier opens left there: nothing local
    /// is trusted. Only a folder this driver made is touched, so that pointing
    /// <c>Cluster:ShardDataPath</c> at a filesystem cluster's shards refuses rather than deletes them.
    /// <para>
    /// What is still in use stays where the operating system says so, and is left to be removed by a
    /// later open. Where it does not (Linux removes open files), whoever held it keeps writing to
    /// paths under its own directory, which no later open reads.
    /// </para>
    /// </summary>
    internal static void PrepareWorkingRoot(string shardDataPath, ulong shard, params string?[] keep)
    {
        var root = WorkingRoot(shardDataPath, shard);
        var marker = Path.Combine(root, WorkingCopyMarker);
        if (Directory.Exists(root))
        {
            if (!File.Exists(marker) && Directory.EnumerateFiles(root, "*", SearchOption.AllDirectories).Any())
            {
                throw new InvalidOperationException(
                    $"'{root}' holds files and is not a working copy of Azure Blob shard storage (it has no " +
                    $"{WorkingCopyMarker}). It looks like a filesystem shard directory, and opening it would delete it. " +
                    "Point Cluster:ShardDataPath at a node-local directory of its own.");
            }
        }

        Directory.CreateDirectory(root);
        File.WriteAllText(marker, "Azure Blob shard storage's working copies. Each open of the shard makes one of its own, from the account.\n");
        var kept = keep.OfType<string>().Select(Path.GetFullPath).ToList();
        foreach (var child in Directory.EnumerateDirectories(root))
        {
            if (!kept.Contains(Path.GetFullPath(child), StringComparer.OrdinalIgnoreCase))
                TryRemove(child);
        }

        foreach (var file in Directory.EnumerateFiles(root))
        {
            if (Path.GetFileName(file) != WorkingCopyMarker)
                File.Delete(file);
        }
    }

    internal static void TryRemove(string directory)
    {
        try
        {
            if (Directory.Exists(directory))
                Directory.Delete(directory, recursive: true);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            // Still open by a former owner on this node; a later open removes it.
        }
    }

    public IShardMirror? Follow(ulong shard, string shardDataPath)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardDataPath);
        var directory = Path.Combine(WorkingRoot(shardDataPath, shard), "replica-" + Guid.NewGuid().ToString("N"));
        PrepareWorkingRoot(shardDataPath, shard, directory);
        return new AzureBlobShardMirror(this, _blobs, shard, ShardRoot(shard) + ManifestName, directory);
    }

    internal static void WriteLocal(string directory, string relativePath, byte[] content)
    {
        var path = Path.GetFullPath(Path.Combine(directory, relativePath));
        if (!path.StartsWith(Path.GetFullPath(directory) + Path.DirectorySeparatorChar, StringComparison.Ordinal))
            throw new InvalidDataException($"The shard storage names a file outside the shard: '{relativePath}'.");
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.WriteAllBytes(path, content);
    }

    [LoggerMessage(EventId = 1903, EventName = "ShardStorageOpened", Level = LogLevel.Information,
        Message = "Shard {Shard} was taken from Azure Blob storage under term {Term} at LSN {Head}, {Segments} segment(s), in {Milliseconds:F0}ms.")]
    private static partial void LogOpened(ILogger logger, ulong shard, long term, ulong head, int segments, double milliseconds);
}
