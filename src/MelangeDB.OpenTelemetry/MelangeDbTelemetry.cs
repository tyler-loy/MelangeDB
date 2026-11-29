namespace MelangeDB.OpenTelemetry;

/// <summary>MelangeDB's telemetry names, as a contract.</summary>
public static class MelangeDbTelemetry
{
    /// <summary>
    /// The name of MelangeDB's one <see cref="System.Diagnostics.ActivitySource"/> and one
    /// <see cref="System.Diagnostics.Metrics.Meter"/>: the engine and the server both publish under it.
    /// </summary>
    public const string Name = "MelangeDB";
}
