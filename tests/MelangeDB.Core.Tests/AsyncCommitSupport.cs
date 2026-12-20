using System.Buffers.Binary;
using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.Win32.SafeHandles;
using Xunit;

namespace MelangeDB.Core.Tests;

/// <summary>
/// An in-memory shard storage driver for road-to-0.7 phase 41's tests: keeps every byte shipped, in
/// order, takes <see cref="LatencyMs"/> per shipment as a remote storage does, and records which
/// thread shipped. <see cref="Gate"/>, when set, holds each shipment until the test releases it.
/// </summary>
internal sealed class LatencyShipper : IShardLogShipper
{
    private readonly MemoryStream _shipped = new();
    private int _ships;
    private int _entered;

    public int LatencyMs { get; init; }

    public int Ships => Volatile.Read(ref _ships);

    /// <summary>Shipments started, counted before <see cref="Gate"/> and the latency.</summary>
    public int Entered => Volatile.Read(ref _entered);

    public Exception? Fail { get; set; }

    public SemaphoreSlim? Gate { get; set; }

    public ConcurrentBag<Thread> ShipThreads { get; } = [];

    public void Pace()
    {
    }

    public void Ship(SafeFileHandle file, long from, long to, ulong lastLsn)
    {
        Interlocked.Increment(ref _entered);
        ShipThreads.Add(Thread.CurrentThread);
        Gate?.Wait(TimeSpan.FromSeconds(60));
        if (LatencyMs > 0)
            Thread.Sleep(LatencyMs);
        if (Fail is { } failure)
            throw failure;
        var bytes = new byte[to - from];
        var read = 0;
        while (read < bytes.Length)
            read += RandomAccess.Read(file, bytes.AsSpan(read), from + read);
        lock (_shipped)
            _shipped.Write(bytes);
        Interlocked.Increment(ref _ships);
    }

    public void Truncate(ulong baseLsn)
    {
    }

    /// <summary>The LSN of every record shipped, failing on anything that is not whole frames.</summary>
    public ulong[] Lsns()
    {
        byte[] bytes;
        lock (_shipped)
            bytes = _shipped.ToArray();
        var lsns = new List<ulong>();
        var position = 0;
        while (position < bytes.Length)
        {
            var length = (int)BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(position));
            var crc = BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(position + 4));
            var payload = bytes.AsSpan(position + 8, length);
            Assert.Equal(crc, Crc32.Compute(payload));
            lsns.Add(BinaryPrimitives.ReadUInt64LittleEndian(payload[2..]));
            position += 8 + length;
        }

        return [.. lsns];
    }
}

/// <summary>A shard store whose log ships to a <see cref="LatencyShipper"/> and that keeps no other file.</summary>
internal sealed class MemoryShardStore(string directory, LatencyShipper shipper) : IShardStore
{
    public string Directory { get; } = directory;

    public IShardLogShipper? LogShipper => shipper;

    public void PublishFile(string relativePath)
    {
    }

    public void SaveFile(string relativePath, ulong requiredLsn)
    {
    }

    public byte[]? ReadStoredFile(string relativePath) => null;

    public void AppendToFile(string relativePath, ReadOnlyMemory<byte> appended)
    {
    }

    /// <summary>Runs on the thread that publishes a snapshot: the upload, for a real driver.</summary>
    public Action<ulong>? OnPublishSnapshot { get; set; }

    public void PublishSnapshot(ulong lsn) => OnPublishSnapshot?.Invoke(lsn);

    public void Flush()
    {
    }

    public void Dispose()
    {
    }
}

/// <summary>
/// The smallest reducer host a test can call through: one registered reducer per entry, its class
/// made fresh per scope, with no container behind it.
/// </summary>
internal static class TestReducerHost
{
    public static MelangeReducerHost Create(MelangeEngine engine, MelangeDbOptions options, params ReducerDescriptor[] reducers) =>
        new(engine, new ReducerRegistry(reducers), new ScopeFactory(), new FixedOptions(options));

    /// <summary>A reducer with no arguments whose body is <paramref name="body"/>.</summary>
    public static ReducerDescriptor Reducer(string name, Action<ReducerContext> body, Isolation isolation = Isolation.Serialized) =>
        new(
            name,
            ReducerKind.Standard,
            typeof(object),
            validate: static (ref ReducerArgsReader _) => { },
            invoke: (object _, ReducerContext context, ref ReducerArgsReader _) => body(context),
            isolation: isolation);

    private sealed class ScopeFactory : IServiceScopeFactory, IServiceScope, IServiceProvider
    {
        public IServiceProvider ServiceProvider => this;

        public IServiceScope CreateScope() => this;

        public object? GetService(Type serviceType) => serviceType == typeof(object) ? new object() : null;

        public void Dispose()
        {
        }
    }

    private sealed class FixedOptions(MelangeDbOptions value) : IOptionsMonitor<MelangeDbOptions>
    {
        public MelangeDbOptions CurrentValue { get; } = value;

        public MelangeDbOptions Get(string? name) => CurrentValue;

        public IDisposable? OnChange(Action<MelangeDbOptions, string?> listener) => null;
    }
}
