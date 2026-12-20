using Azure;
using Azure.Storage.Files.Shares;
using Azure.Storage.Files.Shares.Models;
using Azure.Storage.Files.Shares.Specialized;

namespace MelangeDB.Storage.AzureBlob;

/// <summary>An entry of a directory in the share.</summary>
internal readonly record struct ShareEntry(string Name, bool IsDirectory);

/// <summary>
/// The parts of the Azure Files REST API the driver uses, one call each, with no retrying: the seam a
/// test puts an in-memory share behind. Paths are relative to the share's root, separated by
/// <c>/</c>. Failures are the service's <see cref="RequestFailedException"/>, with its status and
/// error code, whichever implementation throws them.
/// <para>
/// What the service does, as measured on a provisioned v2 SSD share (road-to-0.6 phase 40), and what
/// the driver relies on: a create over an existing file empties it; on a leased file every write,
/// create, resize and delete without the lease ID is refused (412 <c>LeaseIdMissing</c>); after a
/// break, a write with the old ID is refused (412 <c>LeaseLostWithFileOperation</c>) and a write with
/// none is accepted; after a new acquire the old ID is refused (412
/// <c>LeaseIdMismatchWithFileOperation</c>); a second acquire is refused (409
/// <c>LeaseAlreadyPresent</c>); a rename onto an existing name without replace is refused (409
/// <c>ResourceAlreadyExists</c>), as is creating a directory that exists; a write range takes no
/// ETag condition; reads take no lease; and writing the same bytes at the same offset again is
/// harmless.
/// </para>
/// </summary>
internal interface IShareFiles
{
    /// <summary>The share's name, for messages.</summary>
    string ShareName { get; }

    /// <summary>The share's protocol, or null when this credential cannot read the share's properties.</summary>
    /// <exception cref="RequestFailedException">404 <c>ShareNotFound</c>, among others.</exception>
    ShareProtocols? GetProtocol(CancellationToken ct);

    /// <summary>Creates a directory whose parent exists. 409 <c>ResourceAlreadyExists</c> when it exists.</summary>
    void CreateDirectory(string path, CancellationToken ct);

    /// <summary>Deletes an empty directory. 409 <c>DirectoryNotEmpty</c> when it is not.</summary>
    void DeleteDirectory(string path, CancellationToken ct);

    /// <summary>The entries of a directory, not recursively. 404 when it does not exist.</summary>
    IReadOnlyList<ShareEntry> List(string directory, CancellationToken ct);

    /// <summary>Creates a file of <paramref name="size"/> zero bytes, <b>replacing any file there</b>, leased or not unless the lease refuses it.</summary>
    void CreateFile(string path, long size, CancellationToken ct);

    /// <summary>Renames a file, never replacing one: 409 <c>ResourceAlreadyExists</c> when the destination exists, 404 when the source does not.</summary>
    void Rename(string source, string destination, CancellationToken ct);

    /// <summary>Writes bytes at an offset inside the file's size, under the lease if one is given.</summary>
    void Write(string path, long offset, ReadOnlyMemory<byte> data, string? leaseId, CancellationToken ct);

    /// <summary>Sets the file's size, under its lease.</summary>
    void Resize(string path, long size, string leaseId, CancellationToken ct);

    /// <summary>Bytes <c>[offset, offset + length)</c>, which must lie inside the file.</summary>
    byte[] Read(string path, long offset, int length, CancellationToken ct);

    /// <summary>The whole file.</summary>
    byte[] ReadAll(string path, CancellationToken ct);

    /// <summary>The file's size.</summary>
    long GetSize(string path, CancellationToken ct);

    /// <summary>Deletes a file, under its lease if one is given.</summary>
    void Delete(string path, string? leaseId, CancellationToken ct);

    /// <summary>Takes an infinite lease under the ID given. 409 <c>LeaseAlreadyPresent</c> while another is held.</summary>
    void AcquireLease(string path, string leaseId, CancellationToken ct);

    /// <summary>Breaks whatever lease the file has, at once; needs no lease ID.</summary>
    void BreakLease(string path, CancellationToken ct);

    /// <summary>Gives up the lease under the ID given.</summary>
    void ReleaseLease(string path, string leaseId, CancellationToken ct);
}

/// <summary>The seam over the Azure SDK's share client: one request per call.</summary>
internal sealed class ShareFilesClient(ShareClient share) : IShareFiles
{
    public string ShareName => share.Name;

    public ShareProtocols? GetProtocol(CancellationToken ct)
    {
        try
        {
            return share.GetProperties(ct).Value.Protocols;
        }
        catch (RequestFailedException failed) when (failed.Status == 403)
        {
            return null; // Share properties are not open to every credential that can use the files.
        }
    }

    public void CreateDirectory(string path, CancellationToken ct) => share.GetDirectoryClient(path).Create(options: null, ct);

    public void DeleteDirectory(string path, CancellationToken ct) => share.GetDirectoryClient(path).Delete(ct);

    public IReadOnlyList<ShareEntry> List(string directory, CancellationToken ct)
    {
        var client = directory.Length == 0 ? share.GetRootDirectoryClient() : share.GetDirectoryClient(directory);
        return [.. client.GetFilesAndDirectories(options: null, ct).Select(static item => new ShareEntry(item.Name, item.IsDirectory))];
    }

    public void CreateFile(string path, long size, CancellationToken ct) =>
        File(path).Create(size, new ShareFileCreateOptions(), conditions: null, ct);

    public void Rename(string source, string destination, CancellationToken ct) =>
        File(source).Rename(destination, new ShareFileRenameOptions { ReplaceIfExists = false }, ct);

    public void Write(string path, long offset, ReadOnlyMemory<byte> data, string? leaseId, CancellationToken ct)
    {
        using var stream = new ReadOnlyMemoryStream(data);
        File(path).UploadRange(
            new HttpRange(offset, data.Length),
            stream,
            new ShareFileUploadRangeOptions { Conditions = Lease(leaseId) },
            ct);
    }

    public void Resize(string path, long size, string leaseId, CancellationToken ct) =>
        File(path).SetHttpHeaders(new ShareFileSetHttpHeadersOptions { NewSize = size }, Lease(leaseId), ct);

    public byte[] Read(string path, long offset, int length, CancellationToken ct)
    {
        var bytes = new byte[length];
        if (length == 0)
            return bytes;
        using var content = File(path).Download(new ShareFileDownloadOptions { Range = new HttpRange(offset, length) }, ct).Value.Content;
        var read = content.ReadAtLeast(bytes, length, throwOnEndOfStream: false);
        return read == length ? bytes : throw new IOException($"A range of '{path}' ended after {read} of {length} bytes.");
    }

    public byte[] ReadAll(string path, CancellationToken ct)
    {
        using var download = File(path).Download(options: null, ct).Value;
        using var copy = new MemoryStream();
        download.Content.CopyTo(copy);
        return copy.Length == download.ContentLength
            ? copy.ToArray()
            : throw new IOException($"'{path}' ended after {copy.Length} of {download.ContentLength} bytes.");
    }

    public long GetSize(string path, CancellationToken ct) => File(path).GetProperties(conditions: null, ct).Value.ContentLength;

    public void Delete(string path, string? leaseId, CancellationToken ct) => File(path).Delete(Lease(leaseId), ct);

    public void AcquireLease(string path, string leaseId, CancellationToken ct) => File(path).GetShareLeaseClient(leaseId).Acquire(ct);

    public void BreakLease(string path, CancellationToken ct) => File(path).GetShareLeaseClient().Break(ct);

    public void ReleaseLease(string path, string leaseId, CancellationToken ct) => File(path).GetShareLeaseClient(leaseId).Release(ct);

    private static ShareFileRequestConditions? Lease(string? leaseId) => leaseId is null ? null : new ShareFileRequestConditions { LeaseId = leaseId };

    private ShareFileClient File(string path)
    {
        var slash = path.LastIndexOf('/');
        var directory = slash < 0 ? share.GetRootDirectoryClient() : share.GetDirectoryClient(path[..slash]);
        return directory.GetFileClient(path[(slash + 1)..]);
    }

    /// <summary>A read-only stream over memory, so an upload does not copy what it sends.</summary>
    private sealed class ReadOnlyMemoryStream(ReadOnlyMemory<byte> memory) : Stream
    {
        private int _position;

        public override bool CanRead => true;

        public override bool CanSeek => true;

        public override bool CanWrite => false;

        public override long Length => memory.Length;

        public override long Position
        {
            get => _position;
            set => _position = (int)Math.Clamp(value, 0, memory.Length);
        }

        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

        public override int Read(Span<byte> buffer)
        {
            var count = Math.Min(buffer.Length, memory.Length - _position);
            memory.Span.Slice(_position, count).CopyTo(buffer);
            _position += count;
            return count;
        }

        public override long Seek(long offset, SeekOrigin origin)
        {
            Position = origin switch
            {
                SeekOrigin.Begin => offset,
                SeekOrigin.Current => _position + offset,
                _ => memory.Length + offset,
            };
            return _position;
        }

        public override void Flush()
        {
        }

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
