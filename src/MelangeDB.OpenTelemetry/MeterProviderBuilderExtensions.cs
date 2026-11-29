using MelangeDB.OpenTelemetry;

// OpenTelemetry's convention: instrumentation extensions live in the builder's own namespace, so
// the call needs no extra using.
namespace OpenTelemetry.Metrics;

/// <summary>Registers MelangeDB's metrics with an OpenTelemetry meter provider.</summary>
public static class MelangeDbMeterProviderBuilderExtensions
{
    /// <summary>
    /// Subscribes the meter provider to MelangeDB's <c>Meter</c>, and nothing else: exporters and
    /// views stay the host's choice. <c>AddMeter("MelangeDB")</c> does the same. See
    /// docs/OBSERVABILITY.md.
    /// </summary>
    public static MeterProviderBuilder AddMelangeDbInstrumentation(this MeterProviderBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddMeter(MelangeDbTelemetry.Name);
    }
}
