using System.Diagnostics;
using MelangeDB.Core;
using MelangeDB.OpenTelemetry;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using Xunit;

namespace MelangeDB.Host.Tests;

/// <summary>
/// <c>AddMelangeDbInstrumentation()</c>, the one line docs/OBSERVABILITY.md tells a host to add:
/// through each method a reducer call's span and its duration metric reach an exporter, and a
/// provider without it sees neither. (The 0.5 packages shipped without these methods.)
/// </summary>
public class OpenTelemetryInstrumentationTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("melange-otel-").FullName;

    public void Dispose()
    {
        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (IOException)
        {
        }
    }

    [Fact]
    public void The_registered_name_is_the_one_the_engine_publishes_under()
    {
        Assert.Equal(EngineTelemetry.SourceName, MelangeDbTelemetry.Name);
    }

    [Fact]
    public async Task Tracing_receives_the_reducer_span()
    {
        var spans = new List<Activity>();
        var marker = $"otel-trace-{Guid.NewGuid():N}";
        using var host = TestApp.Build(_root, configure: b => b.Services.AddOpenTelemetry()
            .WithTracing(t => t.AddMelangeDbInstrumentation().AddInMemoryExporter(spans)));
        await host.StartAsync(TestContext.Current.CancellationToken);

        host.Reducers().Call("AddNote", TestApp.Caller, marker, 0.0);
        host.Services.GetRequiredService<TracerProvider>().ForceFlush();

        Assert.Contains(spans, s => s.OperationName == "melange.reducer"
                                    && (string?)s.GetTagItem("melange.reducer.name") == "AddNote");
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Metrics_receive_the_reducer_duration()
    {
        var metrics = new List<Metric>();
        using var host = TestApp.Build(_root, configure: b => b.Services.AddOpenTelemetry()
            .WithMetrics(m => m.AddMelangeDbInstrumentation().AddInMemoryExporter(metrics)));
        await host.StartAsync(TestContext.Current.CancellationToken);

        host.Reducers().Call("AddNote", TestApp.Caller, "metered", 0.0);
        host.Services.GetRequiredService<MeterProvider>().ForceFlush();

        Assert.Contains(metrics, m => m.Name == "melange.reducer.duration" && m.MeterName == MelangeDbTelemetry.Name);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Without_it_a_provider_sees_nothing_from_MelangeDB()
    {
        var spans = new List<Activity>();
        var metrics = new List<Metric>();
        using var host = TestApp.Build(_root, configure: b => b.Services.AddOpenTelemetry()
            .WithTracing(t => t.AddInMemoryExporter(spans))
            .WithMetrics(m => m.AddInMemoryExporter(metrics)));
        await host.StartAsync(TestContext.Current.CancellationToken);

        host.Reducers().Call("AddNote", TestApp.Caller, "unseen", 0.0);
        host.Services.GetRequiredService<TracerProvider>().ForceFlush();
        host.Services.GetRequiredService<MeterProvider>().ForceFlush();

        Assert.DoesNotContain(spans, s => s.Source.Name == MelangeDbTelemetry.Name);
        Assert.DoesNotContain(metrics, m => m.MeterName == MelangeDbTelemetry.Name);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }
}
