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
/// <para>
/// It can also be fed a stored log as it grows, for a copy that follows a shard another node owns
/// (<see cref="Following"/>): add what is new, then <see cref="Publish"/>, which leaves a log a
/// follower can read. <see cref="OpenUnder"/> turns such a copy into the log of a new owner.
/// </para>
/// </summary>
public sealed class ShardLogMaterializer : IDisposable
{
    private const int LsnOffset = sizeof(ushort);

    private readonly string _directory;
    private long _term;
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

    /// <summary>A materializer for a copy that follows the stored log, opened under no term yet.</summary>
    /// <param name="logDirectory">The copy's <c>log/</c> directory, holding no log yet.</param>
    /// <param name="baseLsn">The highest LSN truncation has removed from the stored log.</param>
    public static ShardLogMaterializer Following(string logDirectory, ulong baseLsn) => new(logDirectory, long.MaxValue, baseLsn);

    /// <summary>The bytes of whole records added so far: how far into what it was given a caller has been read.</summary>
    public long FrameBytes { get; private set; }

    /// <summary>
    /// Closes the files and records the segments as they stand, so that the log can be read until
    /// more is added. The newest term's segment is the live one. For a following materializer.
    /// </summary>
    public void Publish()
    {
        var newest = _sealed.Count > 0 ? _sealed[^1].Term : 0;
        _file?.Dispose();
        _file = null;
        LogSegments.Save(
            _directory,
            new LogSegments.Manifest(
                [.. _sealed.Where(s => s.Term != newest)],
                new LogSegments.Active(newest, LogSegments.SegmentFileName(newest))));
        WriteBase();
    }

    /// <summary>
    /// The term the log is now being opened under, for a following materializer whose copy a new
    /// owner takes over. Add what the stored log holds beyond the copy, then <see cref="Complete"/>.
    /// </summary>
    /// <exception cref="InvalidDataException">The copy already holds records of that term or a later one.</exception>
    public void OpenUnder(long term)
    {
        if (_sealed.Count > 0 && _sealed[^1].Term >= term)
            throw new InvalidDataException($"The copy holds records of term {_sealed[^1].Term}; it cannot be opened under term {term}.");
        _file?.Dispose();
        _file = null;
        _term = term;
    }

    /// <summary>The last LSN of the log so far: the base until a record above it is added.</summary>
    public ulong HeadLsn => Math.Max(_baseLsn, _lastLsn);

    /// <summary>
    /// Adds the records of one stored segment written under <paramref name="term"/>. Segments are
    /// added in log order. Returns the segment's last LSN, or null when it holds no whole record.
    /// </summary>
    /// <exception cref="InvalidDataException">The segment is damaged, or leaves a gap in the log.</exception>
    public ulong? AddSegment(long term, Stream segment) => Add(term, segment, zeroTail: false);

    /// <summary>
    /// <see cref="AddSegment(long, Stream)"/> for a segment stored in a file of a fixed size, which the
    /// owner fills with frames from the start: the data ends at the first frame header that is all
    /// zero, or at the end of the stream on a frame boundary. What follows a zero header is not read.
    /// Anything else is damage, and fails: a frame that is cut short, a length out of range, a CRC
    /// that does not match, or a record that does not follow the one before it.
    /// </summary>
    /// <exception cref="InvalidDataException">The segment is damaged, or leaves a gap in the log.</exception>
    public ulong? AddSegment(long term, Stream segment, bool zeroTail) => Add(term, segment, zeroTail);

    private ulong? Add(long term, Stream segment, bool zeroTail)
    {
        ArgumentNullException.ThrowIfNull(segment);
        if (term > _term || (_file is not null && term < _fileTerm))
            throw new InvalidDataException($"A log segment of term {term} is out of order: the shard is being opened under term {_term}.");

        ulong? last = null;
        var frame = new byte[FileCommitLog.FrameSize];
        var payload = Array.Empty<byte>();
        int read;
        while ((read = segment.ReadAtLeast(frame, frame.Length, throwOnEndOfStream: false)) == frame.Length)
        {
            if (zeroTail && frame.AsSpan().IndexOfAnyExcept((byte)0) < 0)
                return Finish(term, last); // The end of what was written.
            var length = BinaryPrimitives.ReadUInt32LittleEndian(frame);
            var crc = BinaryPrimitives.ReadUInt32LittleEndian(frame.AsSpan(4));
            if (length < LsnOffset + sizeof(ulong) || length > FileCommitLog.MaxRecordBytes)
                throw new InvalidDataException($"A stored log segment of term {term} holds a frame of {length} bytes after LSN {_lastLsn}; it is damaged.");
            if (payload.Length < length)
                payload = new byte[Math.Max((int)length, payload.Length * 2)];
            var body = payload.AsSpan(0, (int)length);
            if (segment.ReadAtLeast(body, body.Length, throwOnEndOfStream: false) < body.Length)
            {
                if (zeroTail)
                    throw new InvalidDataException($"A stored log segment of term {term} ends inside a frame after LSN {_lastLsn}; it is damaged.");
                break; // Cut short: the rest of this shipment never arrived.
            }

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
            FrameBytes += frame.Length + body.Length;
            _lastLsn = lsn;
            last = lsn;
        }

        // A file of a fixed size ends on a frame boundary, or in zeros that are not yet a frame.
        if (zeroTail && read > 0 && frame.AsSpan(0, read).IndexOfAnyExcept((byte)0) >= 0)
            throw new InvalidDataException($"A stored log segment of term {term} ends inside a frame header after LSN {_lastLsn}; it is damaged.");
        return Finish(term, last);
    }

    private ulong? Finish(long term, ulong? last)
    {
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
        WriteBase();
    }

    private void WriteBase()
    {
        if (_baseLsn == 0)
            return;
        var bytes = new byte[sizeof(ulong)];
        BinaryPrimitives.WriteUInt64LittleEndian(bytes, _baseLsn);
        File.WriteAllBytes(Path.Combine(_directory, "melange.base"), bytes);
    }

    private FileStream FileFor(long term)
    {
        if (_file is not null && _fileTerm == term)
            return _file;
        _file?.Dispose();
        _fileTerm = term;
        // A follower of this copy may have the file open to read it.
        _file = new FileStream(
            Path.Combine(_directory, LogSegments.SegmentFileName(term)), FileMode.OpenOrCreate, FileAccess.Write,
            FileShare.ReadWrite | FileShare.Delete);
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
