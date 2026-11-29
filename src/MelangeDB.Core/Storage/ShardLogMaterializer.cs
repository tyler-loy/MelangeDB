using System.Buffers.Binary;

namespace MelangeDB.Core;

/// <summary>
/// Writes a working copy's commit log from the segments a shard store holds, for a store whose system
/// of record is not the directory. <b>Unstable before 1.0.</b>
/// <para>
/// A stored segment is a run of the log's frames, with no file header: the bytes the owner's
/// <see cref="IShardLogShipper"/> was handed, in order. Each ownership term's segments become that
/// term's local log segment, so that the ordinary log reads them; the term being opened gets the
/// live file. Every record must follow the one before it. A frame cut short at the end of a segment
/// is a shipment that only partly arrived, which no caller was told had committed, and is left out;
/// anything else that does not read is damage, and fails.
/// </para>
/// </summary>
public sealed class ShardLogMaterializer : IDisposable
{
    private const int LsnOffset = sizeof(ushort);

    private readonly string _directory;
    private readonly long _term;
    private readonly ulong _baseLsn;
    private readonly List<LogSegments.Sealed> _sealed = [];
    private FileStream? _file;
    private long _fileTerm;
    private ulong _lastLsn;

    /// <param name="logDirectory">The working copy's <c>log/</c> directory, holding no log yet.</param>
    /// <param name="term">The term the shard is being opened under.</param>
    /// <param name="baseLsn">The highest LSN truncation has removed from the stored log.</param>
    public ShardLogMaterializer(string logDirectory, long term, ulong baseLsn)
    {
        ArgumentException.ThrowIfNullOrEmpty(logDirectory);
        _directory = logDirectory;
        _term = term;
        _baseLsn = baseLsn;
        Directory.CreateDirectory(logDirectory);
    }

    /// <summary>The last LSN of the log so far: the base until a record above it is added.</summary>
    public ulong HeadLsn => Math.Max(_baseLsn, _lastLsn);

    /// <summary>
    /// Adds the records of one stored segment written under <paramref name="term"/>. Segments are
    /// added in log order. Returns the segment's last LSN, or null when it holds no whole record.
    /// </summary>
    /// <exception cref="InvalidDataException">The segment is damaged, or leaves a gap in the log.</exception>
    public ulong? AddSegment(long term, Stream segment)
    {
        ArgumentNullException.ThrowIfNull(segment);
        if (term > _term || (_file is not null && term < _fileTerm))
            throw new InvalidDataException($"A log segment of term {term} is out of order: the shard is being opened under term {_term}.");

        ulong? last = null;
        var frame = new byte[FileCommitLog.FrameSize];
        var payload = Array.Empty<byte>();
        while (segment.ReadAtLeast(frame, frame.Length, throwOnEndOfStream: false) == frame.Length)
        {
            var length = BinaryPrimitives.ReadUInt32LittleEndian(frame);
            var crc = BinaryPrimitives.ReadUInt32LittleEndian(frame.AsSpan(4));
            if (length < LsnOffset + sizeof(ulong) || length > FileCommitLog.MaxRecordBytes)
                throw new InvalidDataException($"A stored log segment of term {term} holds a frame of {length} bytes after LSN {_lastLsn}; it is damaged.");
            if (payload.Length < length)
                payload = new byte[Math.Max((int)length, payload.Length * 2)];
            var body = payload.AsSpan(0, (int)length);
            if (segment.ReadAtLeast(body, body.Length, throwOnEndOfStream: false) < body.Length)
                break; // Cut short: the rest of this shipment never arrived.
            if (Crc32.Compute(body) != crc)
                throw new InvalidDataException($"A stored log segment of term {term} fails its CRC after LSN {_lastLsn}; it is damaged.");

            var lsn = BinaryPrimitives.ReadUInt64LittleEndian(body[LsnOffset..]);
            var follows = _lastLsn == 0 ? lsn <= _baseLsn + 1 : lsn == _lastLsn + 1;
            if (!follows)
            {
                throw new InvalidDataException(
                    $"The stored log jumps from LSN {(_lastLsn == 0 ? _baseLsn : _lastLsn)} to {lsn} in a segment of term {term}: " +
                    "committed history is missing.");
            }

            var file = FileFor(term);
            file.Write(frame);
            file.Write(body);
            _lastLsn = lsn;
            last = lsn;
        }

        if (last is { } cut && term < _term)
        {
            var entry = new LogSegments.Sealed(term, LogSegments.SegmentFileName(term), cut);
            if (_sealed.Count > 0 && _sealed[^1].Term == term)
                _sealed[^1] = entry;
            else
                _sealed.Add(entry);
        }

        return last;
    }

    /// <summary>Finishes the directory: the live segment, the segment manifest and the truncation base.</summary>
    /// <param name="snapshotLsn">The stored snapshot's LSN, or 0. The log must reach it.</param>
    /// <exception cref="InvalidDataException">The log ends before the snapshot: history the snapshot proves was durable is missing.</exception>
    public void Complete(ulong snapshotLsn)
    {
        if (HeadLsn < snapshotLsn)
        {
            throw new InvalidDataException(
                $"The stored log ends at LSN {HeadLsn}, but the stored snapshot at LSN {snapshotLsn} proves records up to it were stored.");
        }

        FileFor(_term).Dispose();
        _file = null;
        LogSegments.Save(_directory, new LogSegments.Manifest(_sealed, new LogSegments.Active(_term, LogSegments.SegmentFileName(_term))));
        if (_baseLsn > 0)
        {
            var bytes = new byte[sizeof(ulong)];
            BinaryPrimitives.WriteUInt64LittleEndian(bytes, _baseLsn);
            File.WriteAllBytes(Path.Combine(_directory, "melange.base"), bytes);
        }
    }

    private FileStream FileFor(long term)
    {
        if (_file is not null && _fileTerm == term)
            return _file;
        _file?.Dispose();
        _fileTerm = term;
        _file = new FileStream(Path.Combine(_directory, LogSegments.SegmentFileName(term)), FileMode.OpenOrCreate, FileAccess.Write, FileShare.None);
        if (_file.Length == 0)
        {
            Span<byte> header = stackalloc byte[FileCommitLog.HeaderSize];
            BinaryPrimitives.WriteUInt32LittleEndian(header, FileCommitLog.Magic);
            BinaryPrimitives.WriteUInt16LittleEndian(header[4..], FileCommitLog.FileFormatVersion);
            BinaryPrimitives.WriteUInt16LittleEndian(header[6..], 0);
            _file.Write(header);
        }
        else
        {
            _file.Seek(0, SeekOrigin.End);
        }

        return _file;
    }

    public void Dispose()
    {
        _file?.Dispose();
        _file = null;
    }
}
