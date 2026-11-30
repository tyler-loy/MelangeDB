using Azure;
using Azure.Storage.Files.Shares.Models;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>What a call to the share is, as a test names it.</summary>
public enum FileCall
{
    Create,
    Rename,
    Write,
    Resize,
    Read,
    Lease,
    Delete,
    Directory,
    Other,
}

/// <summary>
/// Sits between the driver and a share, the in-memory one or a real one, under every node a test
/// makes. It injects the faults a test asks for (<see cref="Fault"/>: lost replies, a busy service,
/// dropped connections, hangs, refusals), and checks the driver's rules from the requests alone, which
/// holds against a real account too: every file is created under a temporary name, and nothing is
/// written or deleted without a lease ID unless it is a temporary or a saved file's version, which
/// never have one.
/// </summary>
internal sealed class FaultyShare(IShareFiles inner) : IShareFiles
{
    private readonly Lock _lock = new();
    private readonly List<string> _broken = [];
    private int _creates;

    public IShareFiles Inner => inner;

    /// <summary>Told of every call before anything happens to it: the call, the path, and the offset or 0.</summary>
    public Action<FileCall, string, long>? Seen { get; set; }

    /// <summary>Chooses the fault for a call; none by default.</summary>
    public Func<FileCall, string, Fault>? Decide { get; set; }

    /// <summary>The rule broken by each call that broke one, as found.</summary>
    public IReadOnlyList<string> Broken
    {
        get
        {
            lock (_lock)
            {
                return [.. _broken];
            }
        }
    }

    /// <summary>Files created, so a test knows the check ran.</summary>
    public int Creates => Volatile.Read(ref _creates);

    public string ShareName => inner.ShareName;

    public ShareProtocols? GetProtocol(CancellationToken ct) => Call(FileCall.Other, "", 0, ct, () => inner.GetProtocol(ct));

    public void CreateDirectory(string path, CancellationToken ct) => Call(FileCall.Directory, path, 0, ct, () => inner.CreateDirectory(path, ct));

    public void DeleteDirectory(string path, CancellationToken ct) => Call(FileCall.Directory, path, 0, ct, () => inner.DeleteDirectory(path, ct));

    public IReadOnlyList<ShareEntry> List(string directory, CancellationToken ct) => Call(FileCall.Read, directory, 0, ct, () => inner.List(directory, ct));

    public void CreateFile(string path, long size, CancellationToken ct)
    {
        Interlocked.Increment(ref _creates);
        if (!IsTemporary(path))
            Break($"a create under a name that is not temporary: {path}");
        Call(FileCall.Create, path, 0, ct, () => inner.CreateFile(path, size, ct));
    }

    public void Rename(string source, string destination, CancellationToken ct)
    {
        if (!IsTemporary(source))
            Break($"a rename of a file that is not temporary: {source}");
        Call(FileCall.Rename, source, 0, ct, () => inner.Rename(source, destination, ct));
    }

    public void Write(string path, long offset, ReadOnlyMemory<byte> data, string? leaseId, CancellationToken ct)
    {
        if (leaseId is null && !IsTemporary(path))
            Break($"a write without a lease ID: {path}");
        Call(FileCall.Write, path, offset, ct, () => inner.Write(path, offset, data, leaseId, ct));
    }

    public void Resize(string path, long size, string leaseId, CancellationToken ct) =>
        Call(FileCall.Resize, path, size, ct, () => inner.Resize(path, size, leaseId, ct));

    public byte[] Read(string path, long offset, int length, CancellationToken ct) =>
        Call(FileCall.Read, path, offset, ct, () => inner.Read(path, offset, length, ct));

    public byte[] ReadAll(string path, CancellationToken ct) => Call(FileCall.Read, path, 0, ct, () => inner.ReadAll(path, ct));

    public long GetSize(string path, CancellationToken ct) => Call(FileCall.Read, path, 0, ct, () => inner.GetSize(path, ct));

    public void Delete(string path, string? leaseId, CancellationToken ct)
    {
        if (leaseId is null && !IsTemporary(path) && !path.Contains("/state/", StringComparison.Ordinal))
            Break($"a delete without a lease ID: {path}");
        Call(FileCall.Delete, path, 0, ct, () => inner.Delete(path, leaseId, ct));
    }

    public void AcquireLease(string path, string leaseId, CancellationToken ct) => Call(FileCall.Lease, path, 0, ct, () => inner.AcquireLease(path, leaseId, ct));

    public void BreakLease(string path, CancellationToken ct) => Call(FileCall.Lease, path, 0, ct, () => inner.BreakLease(path, ct));

    public void ReleaseLease(string path, string leaseId, CancellationToken ct) => Call(FileCall.Lease, path, 0, ct, () => inner.ReleaseLease(path, leaseId, ct));

    private static bool IsTemporary(string path) => path.Contains(ShardShare.TemporaryMarker, StringComparison.Ordinal);

    private void Break(string rule)
    {
        lock (_lock)
        {
            _broken.Add(rule);
        }
    }

    private void Call(FileCall call, string path, long offset, CancellationToken ct, Action request) => Call(call, path, offset, ct, () =>
    {
        request();
        return true;
    });

    private T Call<T>(FileCall call, string path, long offset, CancellationToken ct, Func<T> request)
    {
        Seen?.Invoke(call, path, offset);
        switch (Decide?.Invoke(call, path) ?? Fault.None)
        {
            case Fault.Busy:
                throw new RequestFailedException(503, "The server is busy (injected).", "ServerBusy", null);
            case Fault.Refused:
                throw new RequestFailedException(403, "Not authorized (injected).", "AuthorizationFailure", null);
            case Fault.Dropped:
                throw new IOException("The connection was dropped before the request (injected).");
            case Fault.LostReply:
                request();
                throw new IOException($"The reply to a {call} was lost (injected).");
            case Fault.Hang:
                ct.WaitHandle.WaitOne(TimeSpan.FromSeconds(60));
                ct.ThrowIfCancellationRequested();
                throw new IOException("The request hung (injected).");
            default:
                return request();
        }
    }
}
