using Azure;
using Azure.Storage.Files.Shares.Models;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// An Azure Files share in memory, behind the driver's seam, behaving as a provisioned v2 SSD SMB
/// share was measured to on 2026-11-29 (road-to-0.6 phase 40's probe table), which
/// <see cref="FakeShareTests"/> checks it against:
/// <list type="bullet">
/// <item>Creating a file over an existing one, without a lease, is accepted and empties it.</item>
/// <item>On a leased file, a write, create, delete or resize without the lease ID gets 412 <c>LeaseIdMissing</c>.</item>
/// <item>Acquiring while a lease is held gets 409 <c>LeaseAlreadyPresent</c>, whatever ID is proposed.</item>
/// <item>A break needs no lease ID. After it the old holder writing gets 412
/// <c>LeaseLostWithFileOperation</c>, and a write with no lease ID is accepted until someone acquires.</item>
/// <item>After a new acquire the old holder writing gets 412 <c>LeaseIdMismatchWithFileOperation</c>, and
/// releasing 409 <c>LeaseIdMismatchWithLeaseOperation</c>.</item>
/// <item>A rename onto an existing name, without replace, gets 409 <c>ResourceAlreadyExists</c>; so does
/// creating a directory that exists.</item>
/// <item>A write takes no ETag condition; reads take no lease; the same bytes written at the same
/// offset again change nothing.</item>
/// </list>
/// Not measured, and chosen here as the blob service does: a lease ID on a file with no lease gets 412
/// <c>LeaseNotPresentWithFileOperation</c>, and breaking a file with no lease 409
/// <c>LeaseNotPresentWithLeaseOperation</c>.
/// <para>
/// It also keeps the driver to its two rules, from what only the share knows: <see cref="Violations"/>
/// lists every create over an existing file, and every write, resize, rename or delete without a lease
/// ID of a file that has ever had a lease.
/// </para>
/// </summary>
internal sealed class FakeShare : IShareFiles
{
    private readonly Lock _lock = new();
    private readonly Dictionary<string, FakeFile> _files = new(StringComparer.Ordinal);
    private readonly HashSet<string> _directories = new(StringComparer.Ordinal) { "" };
    private readonly List<string> _violations = [];

    public string ShareName => "fake-share";

    /// <summary>The share's protocol, as its properties report it.</summary>
    public ShareProtocols Protocol { get; set; } = ShareProtocols.Smb;

    /// <summary>Whether the share exists at all.</summary>
    public bool Exists { get; set; } = true;

    /// <summary>
    /// The share's provisioned size, or null for no limit. A create or a resize that would take the
    /// files' sizes past it is refused, 403 <c>ShareSizeLimitReached</c>, as a full share refuses it;
    /// writes inside a file's size need no more and are not.
    /// </summary>
    public long? Capacity { get; set; }

    /// <summary>The files' sizes added up: what the share counts against its provisioned size.</summary>
    public long Used
    {
        get
        {
            lock (_lock)
            {
                return _files.Values.Sum(static f => f.Size);
            }
        }
    }

    /// <summary>
    /// Makes a write apply only its first bytes and then fail, as a request cut off part way might:
    /// returns how many bytes of this write to apply, or null for the whole write.
    /// </summary>
    public Func<string, long, ReadOnlyMemory<byte>, int?>? Tear { get; set; }

    /// <summary>Breaks the rules, as found: a create over a file, or a change to a file that has had a lease without its ID.</summary>
    public IReadOnlyList<string> Violations
    {
        get
        {
            lock (_lock)
            {
                return [.. _violations];
            }
        }
    }

    /// <summary>Every file, by path.</summary>
    public IReadOnlyList<string> Paths
    {
        get
        {
            lock (_lock)
            {
                return [.. _files.Keys.Order(StringComparer.Ordinal)];
            }
        }
    }

    /// <summary>A file's content as stored, for a test to look at; null when there is none.</summary>
    public byte[]? Content(string path)
    {
        lock (_lock)
        {
            return _files.TryGetValue(path, out var file) ? file.Slice(0, (int)file.Size) : null;
        }
    }

    /// <summary>Changes a file's bytes behind every lease, as damage would. For tests.</summary>
    public void Corrupt(string path, long offset, ReadOnlySpan<byte> bytes)
    {
        lock (_lock)
        {
            _files[path].Put(offset, bytes);
        }
    }

    public ShareProtocols? GetProtocol(CancellationToken ct)
    {
        lock (_lock)
        {
            ShareExists();
            return Protocol;
        }
    }

    public void CreateDirectory(string path, CancellationToken ct)
    {
        lock (_lock)
        {
            ShareExists();
            if (!_directories.Contains(Parent(path)))
                throw Fail(404, "ParentNotFound", "The specified parent path does not exist.");
            if (_directories.Contains(path) || _files.ContainsKey(path))
                throw Fail(409, "ResourceAlreadyExists", "The specified resource already exists.");
            _directories.Add(path);
        }
    }

    public void DeleteDirectory(string path, CancellationToken ct)
    {
        lock (_lock)
        {
            ShareExists();
            if (!_directories.Contains(path) || path.Length == 0)
                throw Fail(404, "ResourceNotFound", "The specified resource does not exist.");
            var prefix = path + "/";
            if (_files.Keys.Any(k => k.StartsWith(prefix, StringComparison.Ordinal)) || _directories.Any(d => d.StartsWith(prefix, StringComparison.Ordinal)))
                throw Fail(409, "DirectoryNotEmpty", "The specified directory is not empty.");
            _directories.Remove(path);
        }
    }

    public IReadOnlyList<ShareEntry> List(string directory, CancellationToken ct)
    {
        lock (_lock)
        {
            ShareExists();
            if (!_directories.Contains(directory))
                throw Fail(404, "ResourceNotFound", "The specified resource does not exist.");
            return
            [
                .. _directories.Where(d => d.Length > 0 && Parent(d) == directory).Select(d => new ShareEntry(Name(d), IsDirectory: true)),
                .. _files.Keys.Where(f => Parent(f) == directory).Select(f => new ShareEntry(Name(f), IsDirectory: false)),
            ];
        }
    }

    public void CreateFile(string path, long size, CancellationToken ct)
    {
        lock (_lock)
        {
            ShareExists();
            if (!_directories.Contains(Parent(path)))
                throw Fail(404, "ParentNotFound", "The specified parent path does not exist.");
            if (_directories.Contains(path))
                throw Fail(409, "ResourceTypeMismatch", "The specified resource type does not match.");
            if (_files.TryGetValue(path, out var existing))
            {
                if (existing.State == LeaseState.Leased)
                    throw Fail(412, "LeaseIdMissing", "There is currently a lease on the file and no lease ID was specified in the request.");
                _violations.Add($"create over an existing file: {path}");
            }

            Fits(size - (existing?.Size ?? 0));

            // Over a file with no lease, or a broken one, the create is accepted and empties it.
            _files[path] = new FakeFile(size);
        }
    }

    public void Rename(string source, string destination, CancellationToken ct)
    {
        lock (_lock)
        {
            ShareExists();
            if (!_files.TryGetValue(source, out var file))
                throw Fail(404, "ResourceNotFound", "The specified resource does not exist.");
            if (!_directories.Contains(Parent(destination)))
                throw Fail(404, "ParentNotFound", "The specified parent path does not exist.");
            if (_files.ContainsKey(destination) || _directories.Contains(destination))
                throw Fail(409, "ResourceAlreadyExists", "The specified resource already exists.");
            if (file.State == LeaseState.Leased)
                throw Fail(412, "LeaseIdMissing", "There is currently a lease on the source file and no lease ID was specified in the request.");
            if (file.EverLeased)
                _violations.Add($"rename without a lease ID of a file that has had a lease: {source}");
            _files.Remove(source);
            _files[destination] = file;
        }
    }

    public void Write(string path, long offset, ReadOnlyMemory<byte> data, string? leaseId, CancellationToken ct)
    {
        int? torn;
        lock (_lock)
        {
            var file = Writable(path, leaseId, "write");
            if (offset < 0 || offset + data.Length > file.Size)
                throw Fail(416, "InvalidRange", "The range specified is invalid for the current size of the resource.");
            torn = Tear?.Invoke(path, offset, data);
            var applied = torn is { } part ? data[..Math.Min(part, data.Length)] : data;
            file.Put(offset, applied.Span);
        }

        if (torn is not null)
            throw new IOException($"The connection was cut part way through a write to '{path}' (injected).");
    }

    public void Resize(string path, long size, string leaseId, CancellationToken ct)
    {
        lock (_lock)
        {
            var file = Writable(path, leaseId, "resize");
            Fits(size - file.Size);
            file.Resize(size);
        }
    }

    public byte[] Read(string path, long offset, int length, CancellationToken ct)
    {
        lock (_lock)
        {
            var file = Existing(path);
            if (offset < 0 || offset + length > file.Size)
                throw Fail(416, "InvalidRange", "The range specified is invalid for the current size of the resource.");
            return file.Slice(offset, length);
        }
    }

    public byte[] ReadAll(string path, CancellationToken ct)
    {
        lock (_lock)
        {
            var file = Existing(path);
            return file.Slice(0, (int)file.Size);
        }
    }

    public long GetSize(string path, CancellationToken ct)
    {
        lock (_lock)
        {
            return Existing(path).Size;
        }
    }

    public void Delete(string path, string? leaseId, CancellationToken ct)
    {
        lock (_lock)
        {
            Writable(path, leaseId, "delete");
            _files.Remove(path);
        }
    }

    public void AcquireLease(string path, string leaseId, CancellationToken ct)
    {
        lock (_lock)
        {
            var file = Existing(path);
            if (file.State == LeaseState.Leased)
                throw Fail(409, "LeaseAlreadyPresent", "There is already a lease present.");
            file.State = LeaseState.Leased;
            file.LeaseId = leaseId;
            file.EverLeased = true;
        }
    }

    public void BreakLease(string path, CancellationToken ct)
    {
        lock (_lock)
        {
            var file = Existing(path);
            if (file.State == LeaseState.Available)
                throw Fail(409, "LeaseNotPresentWithLeaseOperation", "There is currently no lease on the file.");
            file.State = LeaseState.Broken;
        }
    }

    public void ReleaseLease(string path, string leaseId, CancellationToken ct)
    {
        lock (_lock)
        {
            var file = Existing(path);
            if (file.State == LeaseState.Available)
                throw Fail(409, "LeaseNotPresentWithLeaseOperation", "There is currently no lease on the file.");
            if (file.LeaseId != leaseId)
                throw Fail(409, "LeaseIdMismatchWithLeaseOperation", "The lease ID specified did not match the lease ID for the file.");
            file.State = LeaseState.Available;
            file.LeaseId = null;
        }
    }

    /// <summary>The lease state of a file, for tests: null when there is no such file.</summary>
    public (string State, string? LeaseId)? Lease(string path)
    {
        lock (_lock)
        {
            return _files.TryGetValue(path, out var file) ? (file.State.ToString(), file.LeaseId) : null;
        }
    }

    private void Fits(long more)
    {
        if (more > 0 && Capacity is { } capacity && _files.Values.Sum(static f => f.Size) + more > capacity)
            throw Fail(403, "ShareSizeLimitReached", "The specified share is full.");
    }

    private FakeFile Writable(string path, string? leaseId, string operation)
    {
        var file = Existing(path);
        switch (file.State)
        {
            case LeaseState.Leased when leaseId is null:
                throw Fail(412, "LeaseIdMissing", "There is currently a lease on the file and no lease ID was specified in the request.");
            case LeaseState.Leased when leaseId != file.LeaseId:
                throw Fail(412, "LeaseIdMismatchWithFileOperation", "The lease ID specified did not match the lease ID for the file.");
            case LeaseState.Broken when leaseId is not null:
                throw Fail(412, "LeaseLostWithFileOperation", "A lease ID was specified, but the lease for the file has expired.");
            case LeaseState.Available when leaseId is not null:
                throw Fail(412, "LeaseNotPresentWithFileOperation", "There is currently no lease on the file.");
        }

        if (leaseId is null && file.EverLeased)
            _violations.Add($"{operation} without a lease ID of a file that has had a lease: {path}");
        return file;
    }

    private FakeFile Existing(string path)
    {
        ShareExists();
        return _files.TryGetValue(path, out var file) ? file : throw Fail(404, "ResourceNotFound", "The specified resource does not exist.");
    }

    private void ShareExists()
    {
        if (!Exists)
            throw Fail(404, "ShareNotFound", "The specified share does not exist.");
    }

    private static string Parent(string path)
    {
        var slash = path.LastIndexOf('/');
        return slash < 0 ? "" : path[..slash];
    }

    private static string Name(string path) => path[(path.LastIndexOf('/') + 1)..];

    private static RequestFailedException Fail(int status, string code, string message) => new(status, message, code, null);

    private enum LeaseState
    {
        Available,
        Leased,
        Broken,
    }

    /// <summary>A file of a logical size whose bytes past what was written read as zero, so a large segment costs what it holds.</summary>
    private sealed class FakeFile(long size)
    {
        private byte[] _data = [];

        public long Size { get; private set; } = size;

        public void Put(long offset, ReadOnlySpan<byte> bytes)
        {
            var end = (int)(offset + bytes.Length);
            if (end > _data.Length)
                Array.Resize(ref _data, Math.Max(end, Math.Min((int)Size, _data.Length * 2)));
            bytes.CopyTo(_data.AsSpan((int)offset));
        }

        public byte[] Slice(long offset, int length)
        {
            var result = new byte[length];
            var available = (int)Math.Clamp(_data.Length - offset, 0, length);
            _data.AsSpan((int)Math.Min(offset, _data.Length), available).CopyTo(result);
            return result;
        }

        public void Resize(long size)
        {
            if (_data.Length > size)
                Array.Resize(ref _data, (int)size);
            Size = size;
        }

        public LeaseState State { get; set; }

        public string? LeaseId { get; set; }

        public bool EverLeased { get; set; }
    }
}
