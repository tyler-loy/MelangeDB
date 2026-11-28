using System.Diagnostics;
using System.Diagnostics.Metrics;
using MelangeDB.Core;

namespace MelangeDB.Server;

/// <summary>
/// The transport's signals, on the same <c>MelangeDB</c> source and meter as the engine's. Table
/// names and rejection reasons are bounded and safe as dimensions; identities never appear here.
/// Delta spans are sampled — deltas are the highest-frequency operation in the system.
/// </summary>
internal sealed class ServerTelemetry : IDisposable
{
    private static readonly ActivitySource Source = new("MelangeDB");

    private readonly Func<TelemetryOptions> _options;
    private readonly Meter _meter;
    private readonly Counter<long> _deltaRows;
    private readonly Counter<long> _conflatedRows;
    private readonly Counter<long> _rejected;
    private readonly Counter<long> _rowsFiltered;
    private readonly Counter<long> _backupBytes;
    private readonly Histogram<double> _backupDuration;
    private readonly Histogram<double> _rescopeDuration;

    public ServerTelemetry(
        Func<TelemetryOptions> options,
        Func<int> activeConnections,
        Func<IEnumerable<KeyValuePair<string, int>>> activeSubscriptions)
    {
        _options = options;
        _meter = new Meter("MelangeDB");
        _deltaRows = _meter.CreateCounter<long>("melange.subscription.delta_rows", "{row}", "Row deltas emitted to subscribed clients.");
        _conflatedRows = _meter.CreateCounter<long>(
            "melange.subscription.conflated_rows",
            "{row}",
            "Row deltas a conflated table's subscriber never received because a later op on the same row composed them into one before the frame was sent.");
        _rejected = _meter.CreateCounter<long>("melange.subscription.rejected", "{sub}", "Subscriptions rejected before execution.");
        _rowsFiltered = _meter.CreateCounter<long>("melange.policy.rows_filtered", "{row}", "Rows a row policy hid from a subscribed client.");
        _backupBytes = _meter.CreateCounter<long>("melange.backup.bytes", "By", "Archive bytes streamed by the online backup endpoint.");
        _backupDuration = _meter.CreateHistogram<double>("melange.backup.duration", "ms", "Online backup stream duration — also the truncation pin's hold time, which is why it is worth watching.");
        _rescopeDuration = _meter.CreateHistogram<double>(
            "melange.subscription.rescope.duration",
            "ms",
            "Time a re-scope held the write lock: compiling the new scope and diffing the rows it leaves and enters. Every commit on the engine waits behind it.");
        _meter.CreateObservableGauge("melange.connections.active", () => (long)activeConnections(), "{conn}", "Live websocket connections.");
        _meter.CreateObservableGauge(
            "melange.subscriptions.active",
            () => activeSubscriptions().Select(pair => new Measurement<long>(pair.Value, new KeyValuePair<string, object?>("table", pair.Key))),
            "{sub}",
            "Live subscriptions per table.");
    }

    /// <summary>The expensive half of a subscription: the initial-set span.</summary>
    public Activity? StartInitialSet(string table)
    {
        var activity = Source.StartActivity("melange.subscription.initial");
        activity?.SetTag("melange.table", table);
        return activity;
    }

    public static void CompleteInitialSet(Activity? activity, long rows, long bytes)
    {
        activity?.SetTag("melange.rows", rows);
        activity?.SetTag("melange.bytes", bytes);
    }

    /// <summary>Emits a sampled <c>melange.subscription.delta</c> span per fan-out.</summary>
    public void SampleDeltaSpan(string table, int subscribers)
    {
        if (Random.Shared.NextDouble() >= _options().DeltaSpanSampleRatio)
            return;
        using var activity = Source.StartActivity("melange.subscription.delta");
        activity?.SetTag("melange.table", table);
        activity?.SetTag("melange.subscribers", subscribers);
    }

    public void RecordDeltaRows(string table, int rows) =>
        _deltaRows.Add(rows, new KeyValuePair<string, object?>("table", table));

    public void RecordConflatedRows(string table, int rows) =>
        _conflatedRows.Add(rows, new KeyValuePair<string, object?>("table", table));

    public void RecordRejected(string reason) =>
        _rejected.Add(1, new KeyValuePair<string, object?>("reason", reason));

    public void RecordRescope(string table, double milliseconds) =>
        _rescopeDuration.Record(milliseconds, new KeyValuePair<string, object?>("table", table));

    public void RecordRowsFiltered(string table, int rows) =>
        _rowsFiltered.Add(rows, new KeyValuePair<string, object?>("table", table));

    /// <summary>One finished (or aborted) online backup stream; outcome is bounded: completed/aborted.</summary>
    public void RecordBackupStream(long bytes, double milliseconds, string outcome)
    {
        _backupBytes.Add(bytes, new KeyValuePair<string, object?>("outcome", outcome));
        _backupDuration.Record(milliseconds, new KeyValuePair<string, object?>("outcome", outcome));
    }

    public void Dispose() => _meter.Dispose();
}
