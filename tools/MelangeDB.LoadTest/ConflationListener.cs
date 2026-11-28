using System.Diagnostics.Metrics;

namespace MelangeDB.LoadTest;

/// <summary>
/// Sums <c>melange.subscription.conflated_rows</c> across every node in the serve process: the row
/// deltas conflation composed away before they were sent (road-to-0.6 phase 37). Zero unless the
/// run marks a table conflated (<c>--conflate-positions</c>).
/// </summary>
internal sealed class ConflationListener : IDisposable
{
    private readonly MeterListener _listener = new();
    private long _rows;

    public ConflationListener()
    {
        _listener.InstrumentPublished = static (instrument, listener) =>
        {
            if (instrument.Meter.Name == "MelangeDB" && instrument.Name == "melange.subscription.conflated_rows")
                listener.EnableMeasurementEvents(instrument);
        };
        _listener.SetMeasurementEventCallback<long>((_, rows, _, _) => Interlocked.Add(ref _rows, rows));
        _listener.Start();
    }

    public long Rows => Interlocked.Read(ref _rows);

    public void Dispose() => _listener.Dispose();
}
