using System.Buffers;
using System.Globalization;
using System.Text.Json;
using Azure;
using MelangeDB.Core;

namespace MelangeDB.Storage.AzureBlob;

public sealed partial class AzureFilesShardStorage
{
    /// <summary>
    /// Present from the start of a push to its end: a share holding it holds only some of the shards it
    /// is meant to, and <see cref="ReadIdentity"/> refuses, so no node registers against it. Leased by the
    /// push, so that another push that takes it over is noticed when the first deletes it.
    /// </summary>
    private const string PushMarkerName = "push.json";

    private string Where => _prefix.Length == 0
        ? $"share '{_share.Files.ShareName}'"
        : $"share '{_share.Files.ShareName}' under prefix '{_prefix.TrimEnd('/')}'";

    private AzureBlobShardStorage.PushMarker? ReadPushMarker()
    {
        var name = _prefix + PushMarkerName;
        return _share.TryReadAll(name) is { } content
            ? JsonSerializer.Deserialize<AzureBlobShardStorage.PushMarker>(content) ?? throw new InvalidDataException($"'{name}' is empty.")
            : null;
    }

    private string PushUnfinished(AzureBlobShardStorage.PushMarker marker) =>
        $"A push of shard(s) {string.Join(", ", marker.Shards)} into the {Where}, started {marker.Started:u}, has not finished, so " +
        "the share may hold only some of them. Run `melange shards push` again from the same directory to finish it.";

    /// <summary>
    /// Beta. Writes a stopped filesystem cluster's shards into this share, which must hold no shard: how
    /// an existing cluster moves to Azure Files, and how a restored backup gets there. As
    /// <see cref="AzureBlobShardStorage.Push"/> does for blobs: every shard opens afterwards on a node of
    /// this storage with every row, the same epoch and the same AutoInc originator, under its last term
    /// or a later one; the originator is reserved; the share keeps the identity it has, or gets one; and
    /// a push that stopped part way is run again from the same directory. Nothing is created over a file.
    /// </summary>
    /// <param name="shardDataPath">The directory holding the shard directories. Every engine on them must be stopped.</param>
    /// <param name="progress">Told of each shard as it is done.</param>
    /// <exception cref="DirectoryNotFoundException"><paramref name="shardDataPath"/> does not exist.</exception>
    /// <exception cref="InvalidOperationException">The share already holds a shard, or a different unfinished push; or the directory holds no shard, or one in use.</exception>
    public AzureBlobPushSummary Push(string shardDataPath, Action<string>? progress = null)
    {
        using var sources = ShardSources.Open(shardDataPath, Tuning.MaxSegmentBytes);
        EnsureShare();
        var markerName = _prefix + PushMarkerName;
        var pusher = Guid.NewGuid().ToString("N");
        var lease = LeaseIdOf(pusher);
        var shards = sources.Shards;
        if (ReadPushMarker() is { } unfinished)
        {
            if (!unfinished.Shards.SequenceEqual(shards))
            {
                throw new InvalidOperationException(
                    $"The {Where} holds an unfinished push of shard(s) {string.Join(", ", unfinished.Shards)}, and '{sources.Directory}' " +
                    $"holds shard(s) {string.Join(", ", shards)}. Run the push again from the directory it was started from, " +
                    "or empty the storage and push again.");
            }

            progress?.Invoke($"Finishing the push started {unfinished.Started:u}.");
        }
        else
        {
            var held = ListShardDirectories();
            if (held.Count > 0)
            {
                throw new InvalidOperationException(
                    $"The {Where} already holds shard(s) {string.Join(", ", held)}. A push writes only into storage that holds no " +
                    "shard, so that nothing in it is overwritten or mixed with another cluster's: use another share or prefix, " +
                    "or empty this one.");
            }

            var marker = JsonSerializer.SerializeToUtf8Bytes(new AzureBlobShardStorage.PushMarker(pusher, shards, DateTimeOffset.UtcNow));
            if (!_share.CreateExclusive(markerName, marker.Length, marker))
                throw new InvalidOperationException($"Another push into the {Where} started at the same time.");
        }

        if (_share.TakeLease(markerName, lease) != LeaseTaken.Taken)
            throw new InvalidOperationException($"The unfinished-push marker in the {Where} is being taken by another push.");

        var identity = ReadOrCreateIdentity();
        var pushed = new List<AzureBlobShardTransfer>(shards.Count);
        for (var i = 0; i < shards.Count; i++)
        {
            var shard = shards[i];
            var done = PushShard(shard, sources.Readers[i]);
            pushed.Add(done);
            progress?.Invoke(done.AlreadyThere
                ? $"shard-{shard}: already pushed whole by the earlier run."
                : $"shard-{shard}: term {done.Term}, LSN {done.HeadLsn}, originator {done.Originator?.ToString(CultureInfo.InvariantCulture) ?? "none"}, {done.Bytes} bytes.");
        }

        var strangers = ListShardDirectories().Except(shards).ToList();
        if (strangers.Count > 0)
        {
            throw new InvalidOperationException(
                $"Shard(s) {string.Join(", ", strangers)} appeared in the {Where} while the push ran: something is writing to it. " +
                "Stop every node that uses it; the push stays unfinished, and nodes are refused, until the storage is emptied and pushed again.");
        }

        try
        {
            _share.Run($"delete '{markerName}'", ct => _share.Files.Delete(markerName, lease, ct));
        }
        catch (RequestFailedException failed) when (ShardShare.IsLeaseLost(failed))
        {
            throw new InvalidOperationException($"The unfinished-push marker in the {Where} was taken while the push ran: another push is running.", failed);
        }

        return new AzureBlobPushSummary(identity, pushed, sources.Skipped);
    }

    /// <summary>
    /// One shard: every file first, under names of this push's own, then the originator's reservation,
    /// then the manifest, created only if absent. Until the manifest exists the shard is not in the
    /// share, whatever else is.
    /// </summary>
    private AzureBlobShardTransfer PushShard(ulong shard, ShardDirectoryReader source)
    {
        var files = new SortedDictionary<string, string>(StringComparer.Ordinal);
        foreach (var file in source.Published)
            files[file] = Convert.ToBase64String(File.ReadAllBytes(Path.Combine(source.Directory, file)));

        var root = ShardRoot(shard);
        if (TryReadManifest(shard) is { } existing)
        {
            var stored = existing.Manifest;
            var storedHead = stored.Segments.Count > 0 ? stored.Segments[^1].LastLsn ?? 0 : stored.BaseLsn;
            if (!stored.Deleted && stored.Term == source.Term && storedHead == source.HeadLsn && stored.Files.SequenceEqual(files))
                return new AzureBlobShardTransfer(shard, source.Term, source.HeadLsn, source.Originator, 0, AlreadyThere: true);
            throw new InvalidOperationException(
                $"Shard {shard} is in the {Where} already, and it is not '{source.Directory}' as it is now (term {stored.Term} and LSN " +
                $"{storedHead} there, term {source.Term} and LSN {source.HeadLsn} here). Empty the storage and push again.");
        }

        var owner = Guid.NewGuid().ToString("N");
        var lease = LeaseIdOf(owner);

        // What an attempt that did not finish left: nothing names it.
        foreach (var name in _share.ListTree(root.TrimEnd('/')).Files)
        {
            if (IsNeverLeased(name[root.Length..]))
                _share.DeleteUnleased(name);
            else
                _share.DeleteLeased(name, lease);
        }

        var term = source.Term;
        var bytes = 0L;
        var segments = new List<ShardManifest.Segment>(source.Log.Count);
        foreach (var run in source.Log)
        {
            var name = AzureFilesShardStore.SegmentName(root, run.Term, segments.Count + 1, owner);
            var length = run.To - run.From;
            UploadNew(name, run.Path, run.From, length, lease);
            bytes += length;
            segments.Add(new ShardManifest.Segment(name, run.Term, Sealed: true, LastLsn: run.LastLsn) { Size = length });
        }

        ShardManifest.SnapshotEntry? snapshot = null;
        if (source.Snapshot is { } local)
        {
            var name = $"{root}snapshot/{term:D20}-{local.Lsn:D20}-{owner}";
            var length = new FileInfo(local.Path).Length;
            UploadNew(name, local.Path, 0, length, lease);
            snapshot = new ShardManifest.SnapshotEntry(name, local.Lsn);
            bytes += length;
        }

        var state = $"{root}state/{term:D20}-{owner}/";
        foreach (var file in source.Saved)
        {
            var content = File.ReadAllBytes(Path.Combine(source.Directory, file));
            if (!_share.CreateExclusive(StateFileName(state, file, 1), content.Length, content))
                throw new IOException($"'{StateFileName(state, file, 1)}' exists, and nothing else writes under this push's names.");
            bytes += content.Length;
        }

        var appended = new List<ShardManifest.AppendEntry>(source.Appended.Count);
        foreach (var file in source.Appended)
        {
            var name = $"{root}deadletter/{term:D20}-{owner}-{appended.Count + 1:D6}";
            var path = Path.Combine(source.Directory, file);
            var length = new FileInfo(path).Length;
            UploadNew(name, path, 0, length, lease);
            bytes += length;
            appended.Add(new ShardManifest.AppendEntry(name, file));
        }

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
        if (!_share.CreateExclusive(root + ManifestName, ManifestSlots.FileBytes, ManifestSlots.Encode(1, manifest.Serialize())))
            throw new InvalidOperationException($"Shard {shard} appeared in the {Where} while it was pushed: something else is writing to it.");
        return new AzureBlobShardTransfer(shard, term, source.HeadLsn, source.Originator, bytes);
    }

    /// <summary>Bytes <c>[from, from + length)</c> of a local file as a new file of exactly that size, leased by the push and written range by range.</summary>
    private void UploadNew(string name, string path, long from, long length, string lease)
    {
        if (!_share.CreateExclusive(name, length))
            throw new IOException($"'{name}' exists, and nothing else writes under this push's names.");
        if (_share.TakeLease(name, lease) != LeaseTaken.Taken)
            throw new IOException($"'{name}' went while it was written.");
        if (length == 0)
            return;
        using var file = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read);
        var buffer = ArrayPool<byte>.Shared.Rent((int)Math.Min(length, ShardShare.RangeBytes));
        try
        {
            for (var offset = 0L; offset < length;)
            {
                var count = (int)Math.Min(length - offset, ShardShare.RangeBytes);
                var read = 0;
                while (read < count)
                {
                    var got = RandomAccess.Read(file, buffer.AsSpan(read, count - read), from + offset + read);
                    if (got <= 0)
                        throw new EndOfStreamException($"'{path}' ended at {from + offset + read}, before {from + length}.");
                    read += got;
                }

                var data = new ReadOnlyMemory<byte>(buffer, 0, count);
                var at = offset;
                _share.Run($"write '{name}'", ct => _share.Files.Write(name, at, data, lease, ct));
                offset += count;
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>
    /// Beta. Writes every shard this share holds into <paramref name="shardDataPath"/>, laid out as a
    /// filesystem cluster's <c>Cluster:ShardDataPath</c>, as <see cref="AzureBlobShardStorage.Pull"/>
    /// does for blobs: each shard read as the hub's backup reads it, nothing opened or fenced, deleted
    /// shards left out, and the shards written beside the target and moved into place once all are there.
    /// </summary>
    /// <param name="shardDataPath">A directory that does not exist, or is empty.</param>
    /// <param name="progress">Told of each shard as it is done.</param>
    /// <exception cref="InvalidOperationException">The directory is not empty, or a push into the share has not finished.</exception>
    public AzureBlobPullSummary Pull(string shardDataPath, Action<string>? progress = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(shardDataPath);
        var target = Path.TrimEndingDirectorySeparator(Path.GetFullPath(shardDataPath));
        if (File.Exists(target) || (Directory.Exists(target) && Directory.EnumerateFileSystemEntries(target).Any()))
            throw new InvalidOperationException($"'{target}' is not an empty directory. A pull writes a whole ShardDataPath, into a new or empty one.");

        EnsureShare();
        if (ReadPushMarker() is { } pending)
            throw new InvalidOperationException(PushUnfinished(pending));

        var staging = $"{target}.pulling-{Guid.NewGuid():N}";
        Directory.CreateDirectory(staging);
        try
        {
            var pulled = new List<AzureBlobShardTransfer>();
            var leftOut = new List<ulong>();
            foreach (var shard in ListShards())
            {
                var directory = ShardSources.ShardDirectory(staging, shard);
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
            WorkingCopies.TryRemove(staging);
            throw;
        }
    }
}
