using System.Collections.Concurrent;
using System.Diagnostics;
using Azure;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;

namespace MelangeDB.AzureProbe;

/// <summary>One measurement: this many writers, appending this many bytes, at most this often, for this long.</summary>
internal sealed record CellPlan(string Name, int Writers, int Bytes, double RatePerWriter, TimeSpan Duration)
{
    public long PlannedWrites => (long)(Writers * RatePerWriter * Duration.TotalSeconds);
}

internal sealed record CellResult(
    CellPlan Plan,
    Samples Latency,
    IReadOnlyList<(int Minute, Samples Latency)> Minutes,
    long Appends,
    double PerSecondPerWriter,
    IReadOnlyDictionary<string, long> Errors,
    long LandedDespiteError,
    bool LengthsMatch,
    bool CutShort);

/// <summary>
/// Runs a <see cref="CellPlan"/> the way the driver would write: each writer has a blob of its own
/// (a shard), keeps one append in flight, states the position it expects, and rolls to a new blob
/// long before the 50,000-append limit. After a failed append it asks the blob how long it is, which
/// is how an ambiguous failure (the append landed, the reply did not) is told apart from a lost one.
/// </summary>
internal static class Cell
{
    private const int AppendsPerBlob = 40_000;
    private static readonly TimeSpan CatchUp = TimeSpan.FromMilliseconds(20);

    public static async Task<CellResult> RunAsync(Account account, CellPlan plan, CancellationToken cancellationToken)
    {
        var payload = new byte[plan.Bytes];
        Random.Shared.NextBytes(payload);
        var warmUp = TimeSpan.FromSeconds(Math.Min(5, plan.Duration.TotalSeconds / 5));
        var errors = new ConcurrentDictionary<string, long>();
        var blobs = new ConcurrentBag<AppendBlobClient>();
        var clock = Stopwatch.StartNew();

        var writers = Enumerable.Range(0, plan.Writers)
            .Select(index => Task.Run(
                async () =>
                {
                    var writer = new Writer(account, plan, payload, index, clock, warmUp, errors, blobs);
                    await writer.RunAsync(cancellationToken);
                    return writer;
                },
                CancellationToken.None))
            .ToList();
        var done = await Task.WhenAll(writers);
        var elapsed = clock.Elapsed;

        var latency = new Samples();
        var minutes = new SortedDictionary<int, Samples>();
        foreach (var writer in done)
        {
            latency.Add(writer.Latency);
            foreach (var (minute, samples) in writer.Minutes)
            {
                if (!minutes.TryGetValue(minute, out var all))
                    minutes[minute] = all = new Samples();
                all.Add(samples);
            }
        }

        // Delete as we go: the data has no further use, and premium storage bills by the gigabyte.
        foreach (var blob in blobs)
        {
            try
            {
                await blob.DeleteIfExistsAsync(cancellationToken: CancellationToken.None);
            }
            catch (RequestFailedException)
            {
                // The container's deletion at the end takes it.
            }
        }

        var measured = Math.Max(0.001, Math.Min(elapsed.TotalSeconds, plan.Duration.TotalSeconds) - warmUp.TotalSeconds);
        return new CellResult(
            plan,
            latency,
            [.. minutes.Select(static m => (m.Key, m.Value))],
            done.Sum(static w => w.Appends),
            latency.Count / measured / plan.Writers,
            new SortedDictionary<string, long>(errors),
            done.Sum(static w => w.LandedDespiteError),
            done.All(static w => w.LengthsMatch),
            cancellationToken.IsCancellationRequested || account.BudgetSpent);
    }

    private sealed class Writer(
        Account account,
        CellPlan plan,
        byte[] payload,
        int index,
        Stopwatch clock,
        TimeSpan warmUp,
        ConcurrentDictionary<string, long> errors,
        ConcurrentBag<AppendBlobClient> blobs)
    {
        private AppendBlobClient? _blob;
        private long _position;
        private int _appendsInBlob;
        private int _sequence;

        public Samples Latency { get; } = new();

        public SortedDictionary<int, Samples> Minutes { get; } = [];

        public long Appends { get; private set; }

        public long LandedDespiteError { get; private set; }

        public bool LengthsMatch { get; private set; } = true;

        public async Task RunAsync(CancellationToken cancellationToken)
        {
            var interval = TimeSpan.FromSeconds(1.0 / plan.RatePerWriter);
            // Shards' timers are not in step, so the writers' first appends are spread over one interval.
            var next = clock.Elapsed + (interval * index / plan.Writers);
            try
            {
                while (clock.Elapsed < plan.Duration && !account.BudgetSpent && !cancellationToken.IsCancellationRequested)
                {
                    var wait = next - clock.Elapsed;
                    if (wait > TimeSpan.Zero)
                        await Task.Delay(wait, cancellationToken);

                    // A sleep can overshoot by a timer tick, so a little lateness is made up; a slow
                    // append is not, or a burst would follow it.
                    var earliest = clock.Elapsed - CatchUp;
                    next = (next > earliest ? next : earliest) + interval;

                    try
                    {
                        await AppendAsync(cancellationToken);
                    }
                    catch (Exception exception) when (IsServiceFailure(exception, cancellationToken))
                    {
                        Count(Describe(exception));
                        await RecoverAsync(cancellationToken);
                    }
                }

                if (_blob is not null && !cancellationToken.IsCancellationRequested)
                    await CheckLengthAsync(_blob);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        private async Task AppendAsync(CancellationToken cancellationToken)
        {
            if (_blob is null || _appendsInBlob >= AppendsPerBlob)
                await RollAsync(cancellationToken);

            account.CountWrite();
            var started = Stopwatch.GetTimestamp();
            await _blob!.AppendBlockAsync(
                new MemoryStream(payload, writable: false),
                new AppendBlobAppendBlockOptions
                {
                    Conditions = new AppendBlobRequestConditions { IfAppendPositionEqual = _position },
                },
                cancellationToken);
            var elapsed = Stopwatch.GetElapsedTime(started).TotalMilliseconds;

            Landed();
            if (clock.Elapsed < warmUp)
                return;
            Latency.Add(elapsed);
            var minute = (int)clock.Elapsed.TotalMinutes;
            if (!Minutes.TryGetValue(minute, out var bucket))
                Minutes[minute] = bucket = new Samples();
            bucket.Add(elapsed);
        }

        private async Task RollAsync(CancellationToken cancellationToken)
        {
            if (_blob is not null)
                await CheckLengthAsync(_blob);
            _blob = null;
            var created = account.Container.GetAppendBlobClient($"{plan.Name}/{index}/{_sequence++}");
            account.CountWrite();
            await created.CreateAsync(
                new AppendBlobCreateOptions { Conditions = new AppendBlobRequestConditions { IfNoneMatch = ETag.All } },
                cancellationToken);
            blobs.Add(created);
            _blob = created;
            _position = 0;
            _appendsInBlob = 0;
        }

        private void Landed()
        {
            _position += payload.Length;
            _appendsInBlob++;
            Appends++;
        }

        private async Task RecoverAsync(CancellationToken cancellationToken)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), cancellationToken);
            if (_blob is null)
                return;
            try
            {
                var length = (await _blob.GetPropertiesAsync(cancellationToken: cancellationToken)).Value.ContentLength;
                if (length == _position + payload.Length)
                {
                    Landed();
                    LandedDespiteError++;
                }
                else if (length != _position)
                {
                    LengthsMatch = false;
                    _blob = null;
                }
            }
            catch (Exception exception) when (IsServiceFailure(exception, cancellationToken))
            {
                Count("asking the length: " + Describe(exception));
                _blob = null;
            }
        }

        private async Task CheckLengthAsync(AppendBlobClient blob)
        {
            try
            {
                LengthsMatch &= (await blob.GetPropertiesAsync()).Value.ContentLength == _position;
            }
            catch (RequestFailedException exception)
            {
                Count("checking the length: " + Describe(exception));
            }
        }

        private void Count(string error) => errors.AddOrUpdate(error, 1, static (_, count) => count + 1);

        // A timed-out request surfaces as a cancellation that this run did not ask for.
        private static bool IsServiceFailure(Exception exception, CancellationToken cancellationToken) =>
            exception is RequestFailedException or IOException or AggregateException
            || (exception is OperationCanceledException && !cancellationToken.IsCancellationRequested);

        private static string Describe(Exception exception) =>
            exception is RequestFailedException { Status: > 0 } failed
                ? $"{failed.Status} {failed.ErrorCode}"
                : exception.GetType().Name;
    }
}
