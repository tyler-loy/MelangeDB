namespace MelangeDB.Benchmarks;

/// <summary>
/// The two arms of road-to-0.7 phase 41's cost gate, as a benchmark parameter: the internal
/// <c>CommitLog:AsyncCommit</c> switch off (A) and on (B). Both by default. BenchmarkDotNet orders a
/// suite's cases by their parameters whatever order they are listed in, so interleaving the arms
/// takes one run per arm: <c>MELANGE_BENCH_ARM=A</c> or <c>B</c> runs that arm alone, and
/// tools/phase-41-gate.ps1 runs A, B, B, A.
/// </summary>
public static class GateArms
{
    public static IEnumerable<bool> AsyncCommit => Environment.GetEnvironmentVariable("MELANGE_BENCH_ARM") switch
    {
        "A" => [false],
        "B" => [true],
        _ => [false, true],
    };
}
