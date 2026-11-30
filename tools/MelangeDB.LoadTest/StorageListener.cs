using System.Diagnostics.Metrics;

namespace MelangeDB.LoadTest;

/// <summary>
/// The Azure shard storage drivers' instruments in the serve process, every node summed (both drivers
/// share them): <c>melange.storage.append.duration</c>, each write to a shard's stored log from its
/// first try until the storage accepted it; <c>melange.storage.retries</c>, requests tried again; and
/// <c>melange.storage.unavailable</c>, requests given up on at <c>Cluster:FailureTimeoutMs</c>, which is
/// how a commit that stalls past the timeout fails. Cumulative, so a window is a difference: the
/// append times are counted in fixed buckets (<see cref="StorageStat.BoundsMs"/>) for that reason.
/// Nothing is recorded on the shared directory.
/// </summary>
internal sealed class StorageListener : IDisposable
{
    private readonly MeterListener _listener = new();
    private readonly long[] _buckets = new long[StorageStat.BoundsMs.Length + 1];
    private long _appends;
    private long _maxMicroseconds;
    private long _retries;
    private long _unavailable;

    public StorageListener()
    {
        _listener.InstrumentPublished = static (instrument, listener) =>
        {
            if (instrument.Meter.Name == "MelangeDB" && instrument.Name is
                    "melange.storage.append.duration" or "melange.storage.retries" or "melange.storage.unavailable")
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _listener.SetMeasurementEventCallback<double>((_, milliseconds, _, _) => Appended(milliseconds));
        _listener.SetMeasurementEventCallback<long>((instrument, count, _, _) =>
        {
            if (instrument.Name == "melange.storage.retries")
                Interlocked.Add(ref _retries, count);
            else
                Interlocked.Add(ref _unavailable, count);
        });
        _listener.Start();
    }

    public StorageStat Snapshot() => new()
    {
        Appends = Interlocked.Read(ref _appends),
        AppendBuckets = [.. Enumerable.Range(0, _buckets.Length).Select(i => Interlocked.Read(ref _buckets[i]))],
        AppendMaxMs = Interlocked.Read(ref _maxMicroseconds) / 1000.0,
        Retries = Interlocked.Read(ref _retries),
        Unavailable = Interlocked.Read(ref _unavailable),
    };

    public void Dispose() => _listener.Dispose();

    private void Appended(double milliseconds)
    {
        var index = Array.BinarySearch(StorageStat.BoundsMs, milliseconds);
        Interlocked.Increment(ref _buckets[index < 0 ? ~index : index]);
        Interlocked.Increment(ref _appends);
        var microseconds = (long)(milliseconds * 1000);
        var max = Interlocked.Read(ref _maxMicroseconds);
        while (microseconds > max)
        {
            var seen = Interlocked.CompareExchange(ref _maxMicroseconds, microseconds, max);
            if (seen == max)
                break;
            max = seen;
        }
    }
}
