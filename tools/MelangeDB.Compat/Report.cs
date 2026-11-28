using System.Diagnostics;
using System.Text;

namespace MelangeDB.Compat;

internal enum Outcome
{
    Passed,
    Failed,

    /// <summary>Failed exactly as a documented gap of an earlier release says it will (<see cref="KnownGaps"/>).</summary>
    Known,
}

internal sealed record CheckResult(string Scenario, string Where, string What, Outcome Outcome, string? Detail);

/// <summary>Every check the suite made, printed as it goes and summarized at the end.</summary>
internal sealed class Report(TextWriter output)
{
    private readonly List<CheckResult> _results = [];
    private readonly List<string> _notes = [];
    private readonly Stopwatch _clock = Stopwatch.StartNew();

    public string Scenario { get; set; } = string.Empty;

    public string Where { get; set; } = string.Empty;

    public int Failures => _results.Count(static r => r.Outcome == Outcome.Failed);

    public int Passes => _results.Count(static r => r.Outcome == Outcome.Passed);

    public int Knowns => _results.Count(static r => r.Outcome == Outcome.Known);

    public bool Check(bool passed, string what, string? detail = null)
    {
        _results.Add(new CheckResult(Scenario, Where, what, passed ? Outcome.Passed : Outcome.Failed, detail));
        output.WriteLine($"  {(passed ? "pass" : "FAIL")}  {what}{(detail is null || passed ? string.Empty : Environment.NewLine + Indent(detail))}");
        return passed;
    }

    public void Fail(string what, string detail) => Check(false, what, detail);

    /// <summary>A check that failed in the one configuration a known gap of an earlier release covers.</summary>
    public void Known(string what, string gap, string? detail)
    {
        _results.Add(new CheckResult(Scenario, Where, what, Outcome.Known, $"{gap}: {detail}"));
        output.WriteLine($"  known {what}{Environment.NewLine}{Indent($"{gap}: {detail}")}");
    }

    public void Note(string text)
    {
        _notes.Add($"[{Scenario}] {text}");
        output.WriteLine($"  note  {text}");
    }

    public void Section(string text)
    {
        Where = text;
        output.WriteLine();
        output.WriteLine($"[{_clock.Elapsed:mm\\:ss}] {Scenario}: {text}");
    }

    private static string Indent(string text) =>
        string.Join(Environment.NewLine, text.Split('\n').Select(static line => "        " + line.TrimEnd('\r')));

    public string Markdown(Workspace workspace)
    {
        var text = new StringBuilder();
        text.AppendLine($"## Rolling-upgrade compatibility: current ({workspace.Current}) with {string.Join(" and ", workspace.PreviousReleases)}");
        text.AppendLine();
        text.AppendLine($"{Passes} checks passed, {Failures} failed, {Knowns} known gaps of earlier releases, in {_clock.Elapsed:mm\\:ss}. Clients in the window: {string.Join(", ", workspace.Clients)}.");
        text.AppendLine();
        foreach (var scenario in _results.GroupBy(static r => r.Scenario))
        {
            var failed = scenario.Count(static r => r.Outcome == Outcome.Failed);
            var known = scenario.Count(static r => r.Outcome == Outcome.Known);
            text.AppendLine($"- **{scenario.Key}**: {scenario.Count() - failed - known} passed, {failed} failed{(known > 0 ? $", {known} known" : string.Empty)}");
            foreach (var result in scenario.Where(static r => r.Outcome != Outcome.Passed))
                text.AppendLine($"  - {(result.Outcome == Outcome.Failed ? "FAIL" : "known")} at `{result.Where}`: {result.What}: {result.Detail?.Split('\n')[0]}");
        }

        if (_notes.Count > 0)
        {
            text.AppendLine();
            foreach (var note in _notes)
                text.AppendLine($"- {note}");
        }

        return text.ToString();
    }
}
