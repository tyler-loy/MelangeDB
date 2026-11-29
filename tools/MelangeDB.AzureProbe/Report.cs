using System.Globalization;
using System.Text;

namespace MelangeDB.AzureProbe;

/// <summary>
/// Writes <c>report.md</c> (what to send back) and <c>latency.csv</c>, rewritten after every
/// measurement so an interrupted run keeps what it had. Neither names the storage account.
/// </summary>
internal sealed class Report
{
    private readonly StringBuilder _text = new();
    private readonly StringBuilder _csv = new("account,cell,writers,bytes,rate_cap,minute,appends,p50_ms,p90_ms,p99_ms,p999_ms,max_ms\n");
    private readonly string _directory;

    public Report(string directory)
    {
        _directory = Directory.CreateDirectory(directory).FullName;
    }

    public string FilePath => Path.Combine(_directory, "report.md");

    public void Line(string line = "")
    {
        _text.Append(line).Append('\n');
        Save();
    }

    public void Behaviour(IReadOnlyList<Check> checks)
    {
        Line("| Behaviour | Emulator | This account | |");
        Line("| --- | --- | --- | --- |");
        foreach (var check in checks)
            Line($"| {check.What} | {check.Expected} | {check.Actual} | {(check.Matches ? "same" : "**DIFFERENT**")} |");
    }

    public void Takeover(TakeoverTimings timings)
    {
        Line();
        Line("| Takeover step | p50 ms | p99 ms |");
        Line("| --- | --- | --- |");
        Line($"| Seal a blob | {Number(timings.Seal.Percentile(50))} | {Number(timings.Seal.Percentile(99))} |");
        Line($"| Replace the manifest with If-Match | {Number(timings.ManifestReplace.Percentile(50))} | {Number(timings.ManifestReplace.Percentile(99))} |");
        Line();
        Line($"Downloading a sealed 256 MiB segment: {Number(timings.DownloadMegabytesPerSecond)} MB/s.");
    }

    public void CellHeader()
    {
        Line("| Cell | Writers | Bytes | Cap /s | Achieved /s per writer | p50 ms | p90 ms | p99 ms | p99.9 ms | Max ms | Errors | Notes |");
        Line("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |");
    }

    public void Cell(string account, CellResult result)
    {
        var plan = result.Plan;
        var latency = result.Latency;
        var errors = result.Errors.Count == 0 ? "none" : string.Join("; ", result.Errors.Select(static e => $"{e.Value}x {e.Key}"));
        var notes = new List<string>();
        if (result.LandedDespiteError > 0)
            notes.Add($"{result.LandedDespiteError} landed despite an error");
        if (!result.LengthsMatch)
            notes.Add("**a blob's length differs from what was counted**");
        if (result.CutShort)
            notes.Add("cut short");

        Csv(account, plan, "all", latency);
        foreach (var (minute, samples) in result.Minutes)
            Csv(account, plan, minute.ToString(CultureInfo.InvariantCulture), samples);
        Line($"| {plan.Name} | {plan.Writers} | {plan.Bytes} | {plan.RatePerWriter} | {Number(result.PerSecondPerWriter)} | {Number(latency.Percentile(50))} | {Number(latency.Percentile(90))} | {Number(latency.Percentile(99))} | {Number(latency.Percentile(99.9))} | {Number(latency.Max)} | {errors} | {string.Join(", ", notes)} |");
    }

    public static string Number(double value) =>
        double.IsNaN(value) ? "-" : value.ToString(value < 10 ? "0.00" : "0.0", CultureInfo.InvariantCulture);

    private void Csv(string account, CellPlan plan, string minute, Samples samples) => _csv.Append(CultureInfo.InvariantCulture,
        $"{account},{plan.Name},{plan.Writers},{plan.Bytes},{plan.RatePerWriter},{minute},{samples.Count},{Number(samples.Percentile(50))},{Number(samples.Percentile(90))},{Number(samples.Percentile(99))},{Number(samples.Percentile(99.9))},{Number(samples.Max)}\n");

    private void Save()
    {
        File.WriteAllText(FilePath, _text.ToString());
        File.WriteAllText(Path.Combine(_directory, "latency.csv"), _csv.ToString());
    }
}
