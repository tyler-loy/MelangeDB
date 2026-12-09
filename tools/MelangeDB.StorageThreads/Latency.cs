using System.Collections.Concurrent;
using System.Diagnostics;
using Azure.Core;
using Azure.Core.Pipeline;
using Azure.Storage.Files.Shares.Models;
using MelangeDB.Storage.Azure;

namespace MelangeDB.StorageThreads;

/// <summary>
/// What each request to the storage costs here: a base latency, as measured from a VM in the
/// account's region (about 8 ms for a write), and now and then a long tail. The thread making the
/// request waits it out, as it waits out a synchronous request to the service.
/// </summary>
internal sealed class Latency(double baseMs, double tailMs, double tailPercent)
{
    public double BaseMs => baseMs;

    public TimeSpan Next() => TimeSpan.FromMilliseconds(
        Random.Shared.NextDouble() * 100 < tailPercent ? tailMs * (0.5 + Random.Shared.NextDouble()) : baseMs * (0.75 + Random.Shared.NextDouble() / 2));

    public void Wait()
    {
        var delay = Next();
        if (delay > TimeSpan.Zero)
            Thread.Sleep(delay);
    }
}

/// <summary>Every request the drivers made, and how many of them ran on a .NET thread-pool thread.</summary>
internal static class Requests
{
    private static long _total;
    private static long _onPool;
    private static long _logWrites;
    private static long _logWritesOnPool;

    public static long Total => Interlocked.Read(ref _total);

    public static long OnPool => Interlocked.Read(ref _onPool);

    public static long LogWrites => Interlocked.Read(ref _logWrites);

    public static long LogWritesOnPool => Interlocked.Read(ref _logWritesOnPool);

    public static void Seen(bool logWrite)
    {
        var pool = Thread.CurrentThread.IsThreadPoolThread;
        Interlocked.Increment(ref _total);
        if (pool)
            Interlocked.Increment(ref _onPool);
        if (logWrite)
        {
            Interlocked.Increment(ref _logWrites);
            if (pool)
                Interlocked.Increment(ref _logWritesOnPool);
        }
    }
}

/// <summary>
/// The connections of one storage client, as the SDK's <c>SocketsHttpHandler</c> keeps them: a request
/// takes an idle one, or waits for a new one, which is made asynchronously, on the .NET thread pool
/// (connect, TLS handshake), even for a synchronous request. So a request that needs a new connection
/// waits for the pool, which is how a starved pool stalls requests on a real account for seconds.
/// Idle connections are dropped after a minute, as the handler drops them.
/// </summary>
internal sealed class Connections(TimeSpan connect, TimeSpan idleTimeout)
{
    private readonly ConcurrentBag<long> _idle = [];
    private long _made;

    public long Made => Interlocked.Read(ref _made);

    public void Take(CancellationToken ct)
    {
        while (_idle.TryTake(out var lastUsed))
        {
            if (Stopwatch.GetElapsedTime(lastUsed) < idleTimeout)
                return;
        }

        if (connect <= TimeSpan.Zero)
            return;
        Interlocked.Increment(ref _made);
        Connect(ct).Wait(ct);
    }

    public void Give() => _idle.Add(Stopwatch.GetTimestamp());

    private async Task Connect(CancellationToken ct)
    {
        await Task.Yield();
        await Task.Delay(connect, ct).ConfigureAwait(false);
    }
}

/// <summary>An Azure Files share in memory, every request delayed as <see cref="Latency"/> says, outside the share's lock.</summary>
internal sealed class SlowShare(IShareFiles inner, Latency latency, Connections connections) : IShareFiles
{
    public string ShareName => inner.ShareName;

    private T Call<T>(CancellationToken ct, Func<T> request, bool logWrite = false)
    {
        Requests.Seen(logWrite);
        connections.Take(ct);
        try
        {
            latency.Wait();
            return request();
        }
        finally
        {
            connections.Give();
        }
    }

    private void Call(CancellationToken ct, Action request, bool logWrite = false) => Call(ct, () =>
    {
        request();
        return true;
    }, logWrite);

    public ShareProtocols? GetProtocol(CancellationToken ct) => Call(ct, () => inner.GetProtocol(ct));

    public void CreateDirectory(string path, CancellationToken ct) => Call(ct, () => inner.CreateDirectory(path, ct));

    public void DeleteDirectory(string path, CancellationToken ct) => Call(ct, () => inner.DeleteDirectory(path, ct));

    public IReadOnlyList<ShareEntry> List(string directory, CancellationToken ct) => Call(ct, () => inner.List(directory, ct));

    public void CreateFile(string path, long size, CancellationToken ct) => Call(ct, () => inner.CreateFile(path, size, ct));

    public void Rename(string source, string destination, CancellationToken ct) => Call(ct, () => inner.Rename(source, destination, ct));

    public void Write(string path, long offset, ReadOnlyMemory<byte> data, string? leaseId, CancellationToken ct) =>
        Call(ct, () => inner.Write(path, offset, data, leaseId, ct), logWrite: path.Contains("/log/", StringComparison.Ordinal));

    public void Resize(string path, long size, string leaseId, CancellationToken ct) => Call(ct, () => inner.Resize(path, size, leaseId, ct));

    public byte[] Read(string path, long offset, int length, CancellationToken ct) => Call(ct, () => inner.Read(path, offset, length, ct));

    public byte[] ReadAll(string path, CancellationToken ct) => Call(ct, () => inner.ReadAll(path, ct));

    public long GetSize(string path, CancellationToken ct) => Call(ct, () => inner.GetSize(path, ct));

    public void Delete(string path, string? leaseId, CancellationToken ct) => Call(ct, () => inner.Delete(path, leaseId, ct));

    public void AcquireLease(string path, string leaseId, CancellationToken ct) => Call(ct, () => inner.AcquireLease(path, leaseId, ct));

    public void BreakLease(string path, CancellationToken ct) => Call(ct, () => inner.BreakLease(path, ct));

    public void ReleaseLease(string path, string leaseId, CancellationToken ct) => Call(ct, () => inner.ReleaseLease(path, leaseId, ct));
}

/// <summary>Delays every request to Azurite as <see cref="Latency"/> says: the blob driver's equivalent of <see cref="SlowShare"/>, and as <see cref="MemoryShardStorage"/> delays its own.</summary>
internal sealed class SlowPolicy(Latency latency) : HttpPipelinePolicy
{
    private static bool IsLogAppend(HttpMessage message) =>
        message.Request.Uri.Query.Contains("comp=appendblock", StringComparison.OrdinalIgnoreCase)
        && message.Request.Uri.Path.Contains("/log/", StringComparison.Ordinal);

    public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
    {
        Requests.Seen(IsLogAppend(message));
        latency.Wait();
        ProcessNext(message, pipeline);
    }

    public override async ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
    {
        Requests.Seen(IsLogAppend(message));
        await Task.Delay(latency.Next()).ConfigureAwait(false);
        await ProcessNextAsync(message, pipeline).ConfigureAwait(false);
    }
}
