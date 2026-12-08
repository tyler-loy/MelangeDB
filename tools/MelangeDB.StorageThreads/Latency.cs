using System.Diagnostics;
using Azure.Core;
using Azure.Core.Pipeline;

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

/// <summary>Delays every request to Azurite as <see cref="Latency"/> says: as <see cref="MemoryShardStorage"/> delays its own.</summary>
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
