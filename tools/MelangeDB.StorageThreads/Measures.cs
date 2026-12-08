using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.Logging;

namespace MelangeDB.StorageThreads;

/// <summary>Durations in fixed buckets, so a window is a difference and a percentile is read from the counts.</summary>
internal sealed class Histogram
{
    // Upper bounds, in milliseconds; the last bucket holds everything above the last bound.
    public static readonly double[] BoundsMs =
    [
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 14, 16, 18, 20, 25, 30, 35, 40, 50, 60, 70, 80, 90, 100, 125, 150, 175, 200,
        250, 300, 400, 500, 600, 800, 1_000, 1_500, 2_000, 3_000, 4_000, 5_000, 7_500, 10_000, 15_000, 20_000, 30_000, 60_000,
    ];

    private readonly long[] _buckets = new long[BoundsMs.Length + 1];
    private long _maxMicroseconds;

    public void Record(double milliseconds)
    {
        var index = Array.BinarySearch(BoundsMs, milliseconds);
        Interlocked.Increment(ref _buckets[index < 0 ? ~index : index]);
        var microseconds = (long)(milliseconds * 1000);
        long seen;
        while (microseconds > (seen = Interlocked.Read(ref _maxMicroseconds))
            && Interlocked.CompareExchange(ref _maxMicroseconds, microseconds, seen) != seen)
        {
        }
    }

    public Snapshot Take() => new([.. _buckets.Select((_, i) => Interlocked.Read(ref _buckets[i]))], Interlocked.Read(ref _maxMicroseconds) / 1000.0);

    internal sealed record Snapshot(long[] Buckets, double MaxMs)
    {
        public long Count => Buckets.Sum();

        public Snapshot Since(Snapshot earlier) => new([.. Buckets.Select((b, i) => b - earlier.Buckets[i])], MaxMs);

        /// <summary>The bucket bound at or below which <paramref name="percent"/> of the durations fall.</summary>
        public double Percentile(double percent)
        {
            var count = Count;
            if (count == 0)
                return 0;
            var rank = (long)Math.Ceiling(count * percent / 100);
            long seen = 0;
            for (var i = 0; i < Buckets.Length; i++)
            {
                seen += Buckets[i];
                if (seen >= rank)
                    return i < BoundsMs.Length ? BoundsMs[i] : MaxMs;
            }

            return MaxMs;
        }
    }
}

/// <summary>The drivers' instruments on the <c>MelangeDB</c> meter: each log append's duration, retries, and requests given up on.</summary>
internal sealed class StorageMeters : IDisposable
{
    private readonly MeterListener _listener = new();

    public StorageMeters()
    {
        _listener.InstrumentPublished = static (instrument, listener) =>
        {
            if (instrument.Meter.Name == "MelangeDB" && instrument.Name is
                    "melange.storage.append.duration" or "melange.storage.retries" or "melange.storage.unavailable")
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _listener.SetMeasurementEventCallback<double>((_, milliseconds, _, _) => Appends.Record(milliseconds));
        _listener.SetMeasurementEventCallback<long>((instrument, count, _, _) =>
        {
            if (instrument.Name == "melange.storage.retries")
                Interlocked.Add(ref _retries, count);
            else
                Interlocked.Add(ref _unavailable, count);
        });
        _listener.Start();
    }

    private long _retries;
    private long _unavailable;

    public Histogram Appends { get; } = new();

    public long Retries => Interlocked.Read(ref _retries);

    public long Unavailable => Interlocked.Read(ref _unavailable);

    public void Dispose() => _listener.Dispose();
}

/// <summary>Counts the warnings and errors the drivers and engines log, by event name, keeping the first message of each.</summary>
internal sealed class CountingLoggers : ILoggerFactory
{
    private readonly ConcurrentDictionary<string, (long Count, string First)> _events = new(StringComparer.Ordinal);

    public IReadOnlyDictionary<string, (long Count, string First)> Events => _events;

    public long Count(string name) => _events.TryGetValue(name, out var seen) ? seen.Count : 0;

    public ILogger CreateLogger(string categoryName) => new Logger(this);

    public void AddProvider(ILoggerProvider provider)
    {
    }

    public void Dispose()
    {
    }

    private sealed class Logger(CountingLoggers owner) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (!IsEnabled(logLevel))
                return;
            var name = eventId.Name ?? eventId.Id.ToString(System.Globalization.CultureInfo.InvariantCulture);
            owner._events.AddOrUpdate(name, _ => (1, formatter(state, exception)), (_, seen) => (seen.Count + 1, seen.First));
        }
    }
}
