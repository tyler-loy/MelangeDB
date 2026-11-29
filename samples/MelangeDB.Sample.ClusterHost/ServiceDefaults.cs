using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

namespace MelangeDB.Sample.ClusterHost;

/// <summary>
/// The telemetry and health half of an Aspire template's <c>ServiceDefaults</c> project, inline so
/// the sample stays one project. In your own ServiceDefaults, the MelangeDB part is the two
/// <c>AddMelangeDbInstrumentation()</c> calls.
/// </summary>
public static class ServiceDefaults
{
    public static TBuilder AddServiceDefaults<TBuilder>(this TBuilder builder)
        where TBuilder : IHostApplicationBuilder
    {
        builder.Logging.AddOpenTelemetry(logging =>
        {
            logging.IncludeFormattedMessage = true;
            logging.IncludeScopes = true;
        });

        builder.Services.AddOpenTelemetry()
            .WithMetrics(metrics => metrics.AddMelangeDbInstrumentation())
            .WithTracing(tracing => tracing
                .AddSource(builder.Environment.ApplicationName)
                .AddMelangeDbInstrumentation());

        // The AppHost sets the endpoint (and OTEL_SERVICE_NAME, one per node) for every resource it
        // starts. Run outside Aspire, nothing is exported.
        if (!string.IsNullOrWhiteSpace(builder.Configuration["OTEL_EXPORTER_OTLP_ENDPOINT"]))
            builder.Services.AddOpenTelemetry().UseOtlpExporter();

        // MelangeDB registers its own checks (melange-log, melange-applier, melange-shard, ...)
        // into the same health check service; "self" is the liveness probe.
        builder.Services.AddHealthChecks().AddCheck("self", static () => HealthCheckResult.Healthy(), ["live"]);
        return builder;
    }

    /// <summary>
    /// Maps <c>/health</c> (every check: the AppHost's readiness probe, which shard nodes wait on)
    /// and <c>/alive</c> (liveness only). The Aspire template maps them in Development only; a
    /// production host decides for itself what to expose.
    /// </summary>
    public static WebApplication MapDefaultEndpoints(this WebApplication app)
    {
        app.MapHealthChecks("/health");
        app.MapHealthChecks("/alive", new HealthCheckOptions { Predicate = static check => check.Tags.Contains("live") });
        return app;
    }
}
