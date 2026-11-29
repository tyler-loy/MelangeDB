using System.Buffers;
using System.Globalization;
using System.Text.Json;
using Azure;
using MelangeDB.Core;

namespace MelangeDB.Storage.AzureBlob;

/// <summary>One shard <see cref="AzureBlobShardStorage.Push"/> or <see cref="AzureBlobShardStorage.Pull"/> moved. Beta.</summary>
/// <param name="Shard">The shard key.</param>
/// <param name="Term">The ownership term the shard was last opened under: the next owner opens it under this term or a later one.</param>
/// <param name="HeadLsn">The last LSN of its log.</param>
/// <param name="Originator">Its recorded AutoInc originator, or null when it records none.</param>
/// <param name="Bytes">What was transferred for it.</param>
/// <param name="AlreadyThere">For a push run again: the shard was already in the storage from the run that did not finish.</param>
public sealed record AzureBlobShardTransfer(ulong Shard, long Term, ulong HeadLsn, ushort? Originator, long Bytes, bool AlreadyThere = false);

/// <summary>What <see cref="AzureBlobShardStorage.Push"/> wrote. Beta.</summary>
/// <param name="Identity">The storage's identity (<c>{Prefix}/cluster.id</c>), which every node configured for it reads.</param>
/// <param name="Shards">The shards now in the storage, in ascending order.</param>
/// <param name="Skipped">Shard directories with no log, which were left out.</param>
public sealed record AzureBlobPushSummary(string Identity, IReadOnlyList<AzureBlobShardTransfer> Shards, IReadOnlyList<string> Skipped);

/// <summary>What <see cref="AzureBlobShardStorage.Pull"/> wrote. Beta.</summary>
/// <param name="Shards">The shards written, in ascending order.</param>
/// <param name="LeftOut">Shards deleted while the pull ran, which were left out.</param>
public sealed record AzureBlobPullSummary(IReadOnlyList<AzureBlobShardTransfer> Shards, IReadOnlyList<ulong> LeftOut);

public sealed partial class AzureBlobShardStorage
{
    /// <summary>
    /// Present from the start of a push to its end: a storage holding it holds only some of the shards it
    /// is meant to, and <see cref="ReadIdentity"/> refuses, so no node registers against it.
    /// </summary>
    private const string PushMarkerName = "push.json";

    internal sealed record PushMarker(string Push, List<ulong> Shards, DateTimeOffset Started);

    private (PushMarker Marker, ETag ETag)? ReadPushMarker()
    {
        var name = _prefix + PushMarkerName;
        if (_blobs.TryRead(name) is not { } read)
            return null;
        var marker = JsonSerializer.Deserialize<PushMarker>(read.Content)
            ?? throw new InvalidDataException($"'{name}' is empty.");
        return (marker, read.ETag);
    }

    private string Where =>
        _prefix.Length == 0 ? $"container '{_blobs.Container.Name}'" : $"container '{_blobs.Container.Name}' under prefix '{_prefix.TrimEnd('/')}'";

    private string PushUnfinished(PushMarker marker) =>
        $"A push of shard(s) {string.Join(", ", marker.Shards)} into the {Where}, started {marker.Started:u}, has not finished, so " +
        "the storage may hold only some of them. Run `melange shards push` again from the same directory to finish it.";

    /// <summary>
    /// Beta. Writes a stopped filesystem cluster's shards into this storage, which must hold no shard:
    /// how an existing cluster moves to Azure Blob storage, and how a restored backup gets there.
    /// <para>
    /// <paramref name="shardDataPath"/> is laid out as <c>Cluster:ShardDataPath</c> is: a <c>shard-{k}</c>
    /// directory per shard. Each shard opens afterwards on a node of this storage with every row, the
    /// same epoch and the same AutoInc originator, under its last term or a later one. Its originator is
    /// reserved, and the storage keeps the identity it has, or gets one.
    /// </para>
    /// <para>
    /// The storage is marked as holding an unfinished push until every shard is in. Meanwhile
    /// <see cref="ReadIdentity"/> refuses, so no node registers. A push that stopped part way is run
    /// again with the same directory: it keeps the shards that arrived whole, verified against the
    /// directory, and writes the rest. Nothing is ever created unconditionally.
    /// </para>
    /// </summary>
    /// <param name="shardDataPath">The directory holding the shard directories. Every engine on them must be stopped.</param>
    /// <param name="progress">Told of each shard as it is done.</param>
    /// <exception cref="DirectoryNotFoundException"><paramref name="shardDataPath"/> does not exist.</exception>
    /// <exception cref="InvalidOperationException">The storage already holds a shard, or a different unfinished push; or the directory holds no shard, or one in use.</exception>
    public AzureBlobPushSummary Push(string shardDataPath, Action<string>? progress = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardDataPath);
        var source = Path.GetFullPath(shardDataPath);
        if (!Directory.Exists(source))
            throw new DirectoryNotFoundException($"'{source}' does not exist.");
        var candidates = new FileSystemShardStorage(source).ListShards();
        var shards = new List<ulong>();
        var skipped = new List<string>();
        foreach (var shard in candidates)
        {
            // A node's working copy has no log of its own; the reader refuses it by its marker.
            var directory = ShardDirectory(source, shard);
            if (Directory.Exists(Path.Combine(directory, "log")) || File.Exists(Path.Combine(directory, WorkingCopyMarker)))
                shards.Add(shard);
            else
                skipped.Add(directory);
        }

        if (shards.Count == 0)
        {
            var hint = Directory.Exists(Path.Combine(source, "log"))
                ? " It looks like one shard's directory: name the directory that holds it."
                : "";
            throw new InvalidOperationException(
                $"'{source}' holds no shard directory with a log (shard-{{k}}/log). Name the directory Cluster:ShardDataPath names.{hint}");
        }

        // Every shard is read, and its lock taken, before anything is written: a running engine, or a
        // log that would not recover, refuses the push with the storage untouched.
        var sources = new List<ShardDirectoryReader>(shards.Count);
        try
        {
            foreach (var shard in shards)
                sources.Add(ShardDirectoryReader.Open(ShardDirectory(source, shard), Tuning.MaxSegmentBytes));
            return Push(source, shards, sources, skipped, progress);
        }
        finally
        {
            foreach (var reader in sources)
                reader.Dispose();
        }
    }

    private AzureBlobPushSummary Push(
        string source, List<ulong> shards, List<ShardDirectoryReader> sources, List<string> skipped, Action<string>? progress)
    {
        EnsureContainer();
        var markerName = _prefix + PushMarkerName;
        ETag markerTag;
        if (ReadPushMarker() is { } unfinished)
        {
            if (!unfinished.Marker.Shards.SequenceEqual(shards))
            {
                throw new InvalidOperationException(
                    $"The {Where} holds an unfinished push of shard(s) {string.Join(", ", unfinished.Marker.Shards)}, and '{source}' " +
                    $"holds shard(s) {string.Join(", ", shards)}. Run the push again from the directory it was started from, " +
                    "or empty the storage and push again.");
            }

            markerTag = unfinished.ETag;
            progress?.Invoke($"Finishing the push started {unfinished.Marker.Started:u}.");
        }
        else
        {
            var held = ListShardPrefixes();
            if (held.Count > 0)
            {
                throw new InvalidOperationException(
                    $"The {Where} already holds shard(s) {string.Join(", ", held)}. A push writes only into storage that holds no " +
                    "shard, so that nothing in it is overwritten or mixed with another cluster's: use another container or prefix, " +
                    "or empty this one.");
            }

            var marker = new PushMarker(Guid.NewGuid().ToString("N"), shards, DateTimeOffset.UtcNow);
            markerTag = _blobs.TryWrite(markerName, JsonSerializer.SerializeToUtf8Bytes(marker), null)
                ?? throw new InvalidOperationException($"Another push into the {Where} started at the same time.");
        }

        var identity = ReadOrCreateIdentity();
        var pushed = new List<AzureBlobShardTransfer>(shards.Count);
        for (var i = 0; i < shards.Count; i++)
        {
            var shard = shards[i];
            var done = PushShard(shard, sources[i]);
            pushed.Add(done);
            progress?.Invoke(done.AlreadyThere
                ? $"shard-{shard}: already pushed whole by the earlier run."
                : $"shard-{shard}: term {done.Term}, LSN {done.HeadLsn}, originator {done.Originator?.ToString(CultureInfo.InvariantCulture) ?? "none"}, {done.Bytes} bytes.");
        }

        // A node running against the storage meanwhile would have opened shards of its own here.
        var strangers = ListShardPrefixes().Except(shards).ToList();
        if (strangers.Count > 0)
        {
            throw new InvalidOperationException(
                $"Shard(s) {string.Join(", ", strangers)} appeared in the {Where} while the push ran: something is writing to it. " +
                "Stop every node that uses it; the push stays unfinished, and nodes are refused, until the storage is emptied and pushed again.");
        }

        if (!_blobs.TryDeleteIf(markerName, markerTag))
            throw new InvalidOperationException($"The unfinished-push marker in the {Where} changed while the push ran: another push is running.");
        return new AzureBlobPushSummary(identity, pushed, skipped);
    }

    private static string ShardDirectory(string shardDataPath, ulong shard) =>
        Path.Combine(shardDataPath, $"shard-{shard.ToString(CultureInfo.InvariantCulture)}");

    /// <summary>
    /// One shard: every blob first, under names of this attempt's own, then the originator's
    /// reservation, then the manifest, created only if absent. Until the manifest exists the shard is
    /// not in the storage, whatever else is.
    /// </summary>
    private AzureBlobShardTransfer PushShard(ulong shard, ShardDirectoryReader source)
    {
        var files = new SortedDictionary<string, string>(StringComparer.Ordinal);
        foreach (var file in source.Published)
            files[file] = Convert.ToBase64String(File.ReadAllBytes(Path.Combine(source.Directory, file)));

        var root = ShardRoot(shard);
        if (TryReadManifest(shard) is { } existing)
        {
            // From the run that did not finish, if it is this directory's shard as it is now.
            var stored = existing.Manifest;
            var storedHead = stored.Segments.Count > 0 ? stored.Segments[^1].LastLsn ?? 0 : stored.BaseLsn;
            if (!stored.Deleted && stored.Term == source.Term && storedHead == source.HeadLsn && stored.Files.SequenceEqual(files))
                return new AzureBlobShardTransfer(shard, source.Term, source.HeadLsn, source.Originator, 0, AlreadyThere: true);
            throw new InvalidOperationException(
                $"Shard {shard} is in the {Where} already, and it is not '{source.Directory}' as it is now (term {stored.Term} and LSN " +
                $"{storedHead} there, term {source.Term} and LSN {source.HeadLsn} here). Empty the storage and push again.");
        }

        // What an attempt that did not finish left: nothing names it.
        foreach (var name in _blobs.List(root))
            _blobs.TryDelete(name);

        var owner = Guid.NewGuid().ToString("N");
        var term = source.Term;
        var bytes = 0L;
        var segments = new List<ShardManifest.Segment>(source.Log.Count);
        foreach (var run in source.Log)
        {
            var name = AzureBlobShardStore.SegmentName(root, run.Term, segments.Count + 1, owner);
            bytes += UploadAppendBlob(name, run.Path, run.From, run.To);
            segments.Add(new ShardManifest.Segment(name, run.Term, Sealed: true, LastLsn: run.LastLsn));
        }

        ShardManifest.SnapshotEntry? snapshot = null;
        if (source.Snapshot is { } local)
        {
            var name = $"{root}snapshot/{term:D20}/{local.Lsn:D20}-{owner}";
            _blobs.UploadNew(name, local.Path);
            snapshot = new ShardManifest.SnapshotEntry(name, local.Lsn);
            bytes += new FileInfo(local.Path).Length;
        }

        var state = $"{root}state/{term:D20}-{owner}/";
        foreach (var file in source.Saved)
        {
            var content = File.ReadAllBytes(Path.Combine(source.Directory, file));
            _ = _blobs.TryWrite(state + file, content, null)
                ?? throw new IOException($"'{state + file}' exists, and nothing else writes under this push's names.");
            bytes += content.Length;
        }

        var appended = new List<ShardManifest.AppendEntry>(source.Appended.Count);
        foreach (var file in source.Appended)
        {
            var name = $"{root}deadletter/{term:D20}-{owner}-{appended.Count + 1:D6}";
            var path = Path.Combine(source.Directory, file);
            bytes += UploadAppendBlob(name, path, 0, new FileInfo(path).Length);
            appended.Add(new ShardManifest.AppendEntry(name, file));
        }

        // As a takeover that records an originator does (#335): from here no other shard is given it.
        if (source.Originator is { } originator && ReserveOriginator(shard, originator) is { } holder)
        {
            throw new InvalidOperationException(
                $"Shard {shard} records AutoInc originator {originator}, which the {Where} has reserved for shard {holder}. Two " +
                "shards under one originator would mint the same ids, so it is not pushed.");
        }

        var manifest = new ShardManifest
        {
            Term = term,
            Owner = owner,
            BaseLsn = source.BaseLsn,
            Segments = segments,
            Snapshot = snapshot,
            Files = files,
            State = state,
            Appended = appended,
        };
        if (_blobs.TryWrite(root + ManifestName, manifest.Serialize(), null) is null)
            throw new InvalidOperationException($"Shard {shard} appeared in the {Where} while it was pushed: something else is writing to it.");
        return new AzureBlobShardTransfer(shard, term, source.HeadLsn, source.Originator, bytes);
    }

    /// <summary>Bytes <c>[from, to)</c> of a file as a new, sealed append blob, each append at the position it expects.</summary>
    private long UploadAppendBlob(string name, string path, long from, long to)
    {
        _blobs.CreateOwnAppendBlob(name);
        var length = to - from;
        if (length > 0)
        {
            using var file = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read);
            var buffer = ArrayPool<byte>.Shared.Rent((int)Math.Min(length, Tuning.MaxAppendBytes));
            try
            {
                for (var offset = from; offset < to;)
                {
                    var count = (int)Math.Min(to - offset, Tuning.MaxAppendBytes);
                    var read = 0;
                    while (read < count)
                    {
                        var got = RandomAccess.Read(file, buffer.AsSpan(read, count - read), offset + read);
                        if (got <= 0)
                            throw new EndOfStreamException($"'{path}' ended at {offset + read}, before {to}.");
                        read += got;
                    }

                    _blobs.AppendAt(name, offset - from, buffer, count);
                    offset += count;
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }

        if (!_blobs.TrySeal(name))
            throw new IOException($"'{name}' went while it was written.");
        return length;
    }

    /// <summary>
    /// Beta. Writes every shard this storage holds into <paramref name="shardDataPath"/>, laid out as
    /// a filesystem cluster's <c>Cluster:ShardDataPath</c>, so that one boots from it. Each shard is
    /// read as the hub's backup reads it: nothing is opened or fenced, and a shard whose owner is
    /// writing it is copied as a whole prefix of its stored history. Deleted shards are left out.
    /// <para>
    /// The shards are written beside the target and moved into place once all are there, so a pull
    /// that fails part way leaves no directory that looks like a cluster's.
    /// </para>
    /// </summary>
    /// <param name="shardDataPath">A directory that does not exist, or is empty.</param>
    /// <param name="progress">Told of each shard as it is done.</param>
    /// <exception cref="InvalidOperationException">The directory is not empty, or a push into the storage has not finished.</exception>
    public AzureBlobPullSummary Pull(string shardDataPath, Action<string>? progress = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardDataPath);
        var target = Path.TrimEndingDirectorySeparator(Path.GetFullPath(shardDataPath));
        if (File.Exists(target) || (Directory.Exists(target) && Directory.EnumerateFileSystemEntries(target).Any()))
            throw new InvalidOperationException($"'{target}' is not an empty directory. A pull writes a whole ShardDataPath, into a new or empty one.");

        EnsureContainer();
        if (ReadPushMarker() is { } pending)
            throw new InvalidOperationException(PushUnfinished(pending.Marker));

        var staging = $"{target}.pulling-{Guid.NewGuid():N}";
        Directory.CreateDirectory(staging);
        try
        {
            var pulled = new List<AzureBlobShardTransfer>();
            var leftOut = new List<ulong>();
            foreach (var shard in ListShards())
            {
                var directory = ShardDirectory(staging, shard);
                if (ReadInto(shard, directory) is not { } read)
                {
                    leftOut.Add(shard);
                    progress?.Invoke($"shard-{shard}: deleted while the pull ran, and left out.");
                    continue;
                }

                var bytes = Directory.EnumerateFiles(directory, "*", SearchOption.AllDirectories).Sum(static f => new FileInfo(f).Length);
                var done = new AzureBlobShardTransfer(shard, read.Term, read.HeadLsn, OriginatorRecord.Read(Path.Combine(directory, "log")), bytes);
                pulled.Add(done);
                progress?.Invoke($"shard-{shard}: term {done.Term}, LSN {done.HeadLsn}, originator {done.Originator?.ToString(CultureInfo.InvariantCulture) ?? "none"}, {done.Bytes} bytes.");
            }

            if (Directory.Exists(target))
                Directory.Delete(target);
            Directory.Move(staging, target);
            return new AzureBlobPullSummary(pulled, leftOut);
        }
        catch
        {
            TryRemove(staging);
            throw;
        }
    }
}
