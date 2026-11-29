using System.Diagnostics.Metrics;

namespace MelangeDB.Storage.AzureBlob;

/// <summary>
/// The driver's instruments, on the <c>MelangeDB</c> meter a host already subscribes to. Process-wide,
/// as the account is: the operations tag is the verb of the request, so its values are few.
/// </summary>
internal static class AzureBlobMetrics
{
    private static readonly Meter Meter = new("MelangeDB");

    private static readonly Histogram<double> AppendDuration = Meter.CreateHistogram<double>(
        "melange.storage.append.duration",
        unit: "ms",
        description: "From the first try of an append to a shard's stored log or dead letters until the account accepted it, retries included.");

    private static readonly Histogram<long> AppendSize = Meter.CreateHistogram<long>(
        "melange.storage.append.size",
        unit: "By",
        description: "The bytes of each append the account accepted. Its count is the appends, which is what the account bills.");

    private static readonly Counter<long> Retries = Meter.CreateCounter<long>(
        "melange.storage.retries",
        unit: "{retry}",
        description: "Requests to the shard storage that failed transiently and were tried again.");

    private static readonly Counter<long> Abandoned = Meter.CreateCounter<long>(
        "melange.storage.unavailable",
        unit: "{request}",
        description: "Requests to the shard storage given up on after their deadline.");

    public static void Appended(ulong shard, int bytes, TimeSpan elapsed)
    {
        var tag = new KeyValuePair<string, object?>("shard", shard);
        AppendDuration.Record(elapsed.TotalMilliseconds, tag);
        AppendSize.Record(bytes, tag);
    }

    public static void Retried(string operation) => Retries.Add(1, Verb(operation));

    public static void GaveUp(string operation) => Abandoned.Add(1, Verb(operation));

    /// <summary>The first word of an operation's description: <c>append</c>, <c>read</c>, <c>seal</c> and so on.</summary>
    private static KeyValuePair<string, object?> Verb(string operation)
    {
        var space = operation.IndexOf(' ', StringComparison.Ordinal);
        return new("operation", space < 0 ? operation : operation[..space]);
    }
}
