using System.Globalization;
using System.Runtime.InteropServices;
using System.Text.Json;
using Azure;
using Azure.Identity;
using MelangeDB.AzureProbe;

Options options;
try
{
    options = Options.Parse(args);
}
catch (Exception exception) when (exception is ArgumentException or FormatException)
{
    Console.Error.WriteLine(exception.Message);
    return 1;
}

// Ctrl+C and SIGTERM stop the measurement and still delete the container.
using var stop = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    stop.Cancel();
};
using var terminate = PosixSignalRegistration.Create(PosixSignal.SIGTERM, context =>
{
    context.Cancel = true;
    stop.Cancel();
});

var cells = new List<CellPlan>();
double? paced = options.Interval is { } every ? 1 / every.TotalSeconds : null;
if (options.Command is "all" or "latency")
    cells.AddRange(LatencyCells(options.CellDuration, paced));
if (options.Command is "all" or "soak")
    cells.Add(new CellPlan("soak", options.SoakShards, 4 * 1024, paced ?? options.SoakRate, options.SoakDuration));

if (cells.Count == 0)
{
    Console.WriteLine("Behaviour checks only: a few thousand requests per account, a few cents.");
}
else
{
    var planned = cells.Sum(static c => c.PlannedWrites);
    foreach (var spec in options.Accounts)
    {
        var most = Math.Min(planned, options.MaxWrites);
        Console.WriteLine(Invariant($"{spec.Label}: at most {most:N0} appends, about ${most / 10_000m * spec.PricePer10kWrites:F2} at ${spec.PricePer10kWrites} per 10,000 writes."));
    }

    var minutes = cells.Sum(static c => c.Duration.TotalMinutes) * options.Accounts.Count;
    Console.WriteLine(Invariant($"Measured time, all accounts: about {minutes:F0} minutes."));
}

var report = new Report(Path.Combine(options.OutputDirectory, DateTime.UtcNow.ToString("yyyyMMdd-HHmmss", CultureInfo.InvariantCulture)));
report.Line("# MelangeDB Azure Blob probe");
report.Line();
report.Line(Invariant($"Started {DateTime.UtcNow:yyyy-MM-dd HH:mm} UTC on {await WhereAsync()}, {Environment.ProcessorCount} processors, {RuntimeInformation.OSDescription}."));
report.Line($"Command: {options.Command}.");
if (cells.Count > 0)
{
    report.Line(Invariant($"Latency cells of {options.CellDuration.TotalMinutes} min; soak of {options.SoakDuration.TotalMinutes} min with {options.SoakShards} writers."));
    report.Line(options.Interval is { } paces
        ? Invariant($"**Paced: every writer appends once per {paces.TotalMilliseconds} ms**, as `CommitLog:FsyncPolicy = Interval` with that `FsyncIntervalMs` would.")
        : "Unpaced: one append in flight per writer, up to the cap shown.");
}

var problems = 0;
foreach (var spec in options.Accounts)
{
    if (stop.IsCancellationRequested)
        break;
    report.Line();
    report.Line($"## {spec.Label}");
    report.Line();

    Account? account = null;
    try
    {
        account = await Account.OpenAsync(spec, options.MaxWrites, stop.Token);
        if (options.Command is "all" or "behaviour")
        {
            // A surprise here is a finding, not a reason to lose the measurements after it.
            try
            {
                Console.WriteLine($"{spec.Label}: behaviour checks");
                var checks = await Behaviour.RunAsync(account, stop.Token);
                var different = checks.Count(static c => !c.Matches);
                problems += different;
                report.Behaviour(checks);
                Console.WriteLine($"{spec.Label}: {checks.Count} checks, {different} different from the emulator; now takeover timings");
                report.Takeover(await Behaviour.TakeoverAsync(account, stop.Token));
            }
            catch (Exception exception) when (exception is RequestFailedException or IOException or AggregateException)
            {
                Console.Error.WriteLine($"{spec.Label}: {exception.Message}");
                report.Line();
                report.Line($"**The behaviour checks stopped: {Describe(exception)}.**");
                problems++;
            }

            report.Line();
        }

        if (cells.Count > 0)
            report.CellHeader();
        foreach (var cell in cells)
        {
            if (stop.IsCancellationRequested || account.BudgetSpent)
                break;
            Console.WriteLine(Invariant($"{DateTime.UtcNow:HH:mm:ss} {spec.Label}: {cell.Name}, {cell.Writers} writer(s), {cell.Bytes} bytes, {cell.Duration.TotalMinutes} min"));
            var result = await Cell.RunAsync(account, cell, stop.Token);
            report.Cell(spec.Label, result);
            if (!result.LengthsMatch)
                problems++;
            Console.WriteLine(Invariant($"         {result.Appends:N0} appends, p50 {Report.Number(result.Latency.Percentile(50))} ms, p99 {Report.Number(result.Latency.Percentile(99))} ms, {result.Errors.Values.Sum()} errors"));
        }

        report.Line();
        report.Line(Invariant($"Writes issued: {account.Writes:N0}, about ${account.Cost:F2} at ${spec.PricePer10kWrites} per 10,000."));
        if (account.BudgetSpent)
            report.Line(Invariant($"**Stopped at --max-writes {options.MaxWrites:N0}.**"));
    }
    catch (OperationCanceledException) when (stop.IsCancellationRequested)
    {
        report.Line("**Interrupted.**");
    }
    catch (Exception exception) when (exception is RequestFailedException or AuthenticationFailedException or ArgumentException or FormatException or IOException or AggregateException or OperationCanceledException)
    {
        // The message can name the account, so it goes to the console and not into the report.
        Console.Error.WriteLine($"{spec.Label}: {exception.Message}");
        report.Line($"**Failed: {Describe(exception)}** (the full message is in the console output).");
        problems++;
    }
    finally
    {
        if (account is not null)
        {
            try
            {
                await account.Container.DeleteIfExistsAsync();
                Console.WriteLine($"{spec.Label}: deleted the probe's container.");
            }
            catch (Exception exception) when (exception is RequestFailedException or AggregateException or OperationCanceledException)
            {
                Console.Error.WriteLine($"{spec.Label}: could not delete the container {account.Container.Name}; delete it by hand.");
                problems++;
            }
        }
    }
}

report.Line();
report.Line(stop.IsCancellationRequested ? "Run interrupted." : "Run finished.");
Console.WriteLine($"Report: {report.FilePath}");
return stop.IsCancellationRequested ? 130 : problems > 0 ? 2 : 0;

// Group commit keeps one append in flight per shard, so each writer does too. Unpaced, the cap
// bounds the bill, and the biggest size is capped lower so a run does not move hundreds of
// gigabytes. Paced, every writer keeps the interval, and a 1 MiB batch is worth timing too.
static IEnumerable<CellPlan> LatencyCells(TimeSpan duration, double? paced) =>
    from bytes in paced is null ? [1024, 16 * 1024, 256 * 1024] : new[] { 1024, 16 * 1024, 256 * 1024, 1024 * 1024 }
    from writers in new[] { 1, 16 }
    select new CellPlan($"{bytes / 1024}k-x{writers}", writers, bytes, paced ?? (bytes >= 256 * 1024 ? 20 : 200), duration);

static string Invariant(FormattableString text) => FormattableString.Invariant(text);

// For the report: never the message, which can name the account. Status 0 is no reply at all:
// a wrong URL, a firewall, no network.
static string Describe(Exception exception) => exception switch
{
    RequestFailedException { Status: > 0 } failed => $"{failed.Status} {failed.ErrorCode}",
    RequestFailedException => "no reply from the account",
    _ => exception.GetType().Name,
};

// The VM's region and size from the instance metadata service, which only answers inside Azure.
static async Task<string> WhereAsync()
{
    try
    {
        using var handler = new HttpClientHandler { UseProxy = false };
        using var http = new HttpClient(handler) { Timeout = TimeSpan.FromSeconds(2) };
        using var request = new HttpRequestMessage(HttpMethod.Get, "http://169.254.169.254/metadata/instance/compute?api-version=2021-02-01");
        request.Headers.Add("Metadata", "true");
        using var response = await http.SendAsync(request);
        response.EnsureSuccessStatusCode();
        using var document = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        var compute = document.RootElement;
        return $"an Azure {compute.GetProperty("vmSize").GetString()} in {compute.GetProperty("location").GetString()}";
    }
    catch (Exception exception) when (exception is HttpRequestException or OperationCanceledException or JsonException or KeyNotFoundException)
    {
        return "a machine outside Azure (no instance metadata)";
    }
}
