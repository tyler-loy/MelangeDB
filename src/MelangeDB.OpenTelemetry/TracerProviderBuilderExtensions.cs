using MelangeDB.OpenTelemetry;

// OpenTelemetry's convention: instrumentation extensions live in the builder's own namespace, so
// the call needs no extra using.
namespace OpenTelemetry.Trace;

/// <summary>Registers MelangeDB's spans with an OpenTelemetry tracer provider.</summary>
public static class MelangeDbTracerProviderBuilderExtensions
{
    /// <summary>
    /// Subscribes the tracer provider to MelangeDB's <c>ActivitySource</c>, and nothing else:
    /// exporters and samplers stay the host's choice. <c>AddSource("MelangeDB")</c> does the same.
    /// See docs/OBSERVABILITY.md.
    /// </summary>
    public static TracerProviderBuilder AddMelangeDbInstrumentation(this TracerProviderBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddSource(MelangeDbTelemetry.Name);
    }
}
