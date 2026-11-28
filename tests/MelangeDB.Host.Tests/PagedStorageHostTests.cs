using MelangeDB.Core;
using MelangeDB.Storage.Faster; // The namespace a 0.5 host names; the forwarder test compiles against it.
using MelangeDB.Storage.Paged;
using MelangeDB.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace MelangeDB.Host.Tests;

/// <summary>
/// Phase 07's host surface: engine selection by registration (never by path), the per-table
/// residency configuration binding, the startup residency report, and the phase's configuration
/// defaults verified against the code — the register's row is only true if a test says so.
/// </summary>
public class PagedStorageHostTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("melange-paged-host-").FullName;
    private readonly LogCollector _logs = new();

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

    private IHost BuildHost(IDictionary<string, string?>? settings = null, bool usePaged = false) =>
        TestApp.Build(
            _root,
            settings,
            builder => builder.Logging.AddProvider(_logs),
            events: melange =>
            {
                if (usePaged)
                    melange.UsePagedHotStore();
            });

    [Fact]
    public async Task Auto_selects_the_paged_store_when_the_package_is_registered()
    {
        using var host = BuildHost(usePaged: true);
        await host.StartAsync(TestContext.Current.CancellationToken);
        Assert.IsType<PagedHotStore>(host.Engine().HotStore);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Auto_selects_in_memory_when_nothing_is_registered()
    {
        using var host = BuildHost();
        await host.StartAsync(TestContext.Current.CancellationToken);
        Assert.IsType<InMemoryHotStore>(host.Engine().HotStore);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Explicit_in_memory_wins_over_a_registered_paged_package()
    {
        using var host = BuildHost(
            new Dictionary<string, string?> { ["MelangeDb:HotStore:Engine"] = "InMemory" },
            usePaged: true);
        await host.StartAsync(TestContext.Current.CancellationToken);
        Assert.IsType<InMemoryHotStore>(host.Engine().HotStore);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Theory]
    [InlineData("Paged")]
    [InlineData("Faster")]
    public void Explicit_paged_without_the_package_fails_loudly(string engine)
    {
        using var host = BuildHost(new Dictionary<string, string?> { ["MelangeDb:HotStore:Engine"] = engine });
        var exception = Assert.Throws<InvalidOperationException>(() => host.Engine());
        Assert.Contains("UsePagedHotStore", exception.Message);
        Assert.Contains("MelangeDB.Storage.Paged", exception.Message);
    }

    // Phase 33: FASTER is gone and the paged store is named for what it is. What a 0.5
    // configuration still says has to do what the 0.6 upgrade notes promise, from the host down.

    [Fact]
    public async Task Paged_engine_faster_refuses_to_start_and_names_the_fix()
    {
        using var host = BuildHost(new Dictionary<string, string?> { ["MelangeDb:HotStore:PagedEngine"] = "Faster" }, usePaged: true);
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => host.StartAsync(TestContext.Current.CancellationToken));
        Assert.Contains("MelangeDb:HotStore:PagedEngine", exception.Message);
        Assert.Contains("removed in 0.6", exception.Message);
        Assert.Contains("Remove 'MelangeDb:HotStore:PagedEngine'", exception.Message);
    }

    [Theory]
    [InlineData("faster")]
    [InlineData("Tsavorite")]
    public void Paged_engine_other_than_melangelog_refuses_whatever_its_case(string value)
    {
        using var host = BuildHost(new Dictionary<string, string?> { ["MelangeDb:HotStore:PagedEngine"] = value }, usePaged: true);
        var exception = Assert.Throws<InvalidOperationException>(() => host.Engine());
        Assert.Contains("Remove 'MelangeDb:HotStore:PagedEngine'", exception.Message);
    }

    [Fact]
    public async Task Paged_engine_melangelog_is_accepted_and_ignored()
    {
        using var host = BuildHost(new Dictionary<string, string?> { ["MelangeDb:HotStore:PagedEngine"] = "MelangeLog" }, usePaged: true);
        await host.StartAsync(TestContext.Current.CancellationToken);
        Assert.IsType<PagedHotStore>(host.Engine().HotStore);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Engine_faster_selects_the_paged_store_and_warns_with_event_1103()
    {
        using var host = BuildHost(new Dictionary<string, string?> { ["MelangeDb:HotStore:Engine"] = "Faster" }, usePaged: true);
        await host.StartAsync(TestContext.Current.CancellationToken);
        Assert.IsType<PagedHotStore>(host.Engine().HotStore);
        var warning = Assert.Single(_logs.Entries, e => e.EventId == 1103);
        Assert.Equal(LogLevel.Warning, warning.Level);
        Assert.Equal("FasterEngineAlias", warning.EventName);
        Assert.Contains("'Paged'", warning.Message);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Engine_paged_and_auto_do_not_warn()
    {
        foreach (var engine in new[] { "Paged", "Auto" })
        {
            using var host = BuildHost(new Dictionary<string, string?> { ["MelangeDb:HotStore:Engine"] = engine }, usePaged: true);
            await host.StartAsync(TestContext.Current.CancellationToken);
            Assert.IsType<PagedHotStore>(host.Engine().HotStore);
            await host.StopAsync(TestContext.Current.CancellationToken);
        }

        Assert.DoesNotContain(_logs.Entries, e => e.EventId == 1103);
    }

    [Fact]
    public async Task The_obsolete_UseFasterHotStore_still_registers_the_paged_store()
    {
        using var host = TestApp.Build(
            _root,
            configure: builder => builder.Logging.AddProvider(_logs),
            events: melange =>
            {
#pragma warning disable CS0618 // The forwarder under test.
                melange.UseFasterHotStore();
#pragma warning restore CS0618
            });
        await host.StartAsync(TestContext.Current.CancellationToken);
        Assert.IsType<PagedHotStore>(host.Engine().HotStore);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public void The_forwarder_is_obsolete_and_names_its_replacement()
    {
        var method = typeof(FasterMelangeDbBuilderExtensions).GetMethod("UseFasterHotStore")!;
        var obsolete = Assert.Single(method.GetCustomAttributes(typeof(ObsoleteAttribute), inherit: false).Cast<ObsoleteAttribute>());
        Assert.False(obsolete.IsError);
        Assert.Contains("UsePagedHotStore()", obsolete.Message);
        Assert.Contains("0.7", obsolete.Message);
    }

    [Fact]
    public async Task Per_table_residency_binds_from_configuration_and_wins_over_the_attribute()
    {
        using var host = BuildHost(
            new Dictionary<string, string?>
            {
                // Note declares Resident in code; the operator pages it and pins Audit's default.
                ["MelangeDb:Residency:Note"] = "Paged",
                ["MelangeDb:Residency:Default"] = "Paged",
            },
            usePaged: true);
        await host.StartAsync(TestContext.Current.CancellationToken);

        var statistics = host.Engine().HotStore.Statistics();
        Assert.Equal(Residency.Paged, statistics.Tables.Single(t => t.Name == "Note").Residency);
        Assert.Equal(Residency.Resident, statistics.Tables.Single(t => t.Name == "Audit").Residency);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Startup_residency_report_logs_event_1501_with_the_budget()
    {
        using var host = BuildHost(usePaged: true);
        await host.StartAsync(TestContext.Current.CancellationToken);

        var report = Assert.Single(_logs.Entries, e => e.EventId == 1501);
        Assert.Contains("buffer-pool cap", report.Message);
        Assert.Contains("Note:", report.Message); // A resident table is itemized.
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Report_can_be_disabled()
    {
        using var host = BuildHost(new Dictionary<string, string?> { ["MelangeDb:Residency:ReportOnStartup"] = "false" });
        await host.StartAsync(TestContext.Current.CancellationToken);
        Assert.DoesNotContain(_logs.Entries, e => e.EventId == 1501);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public void Phase_07_configuration_defaults_match_the_register()
    {
        // docs/CONFIGURATION.md rows, verified against the code rather than the plan.
        var options = new MelangeDbOptions();
        Assert.Equal(HotStoreEngine.Auto, options.HotStore.Engine);
        Assert.Equal(134_217_728, options.HotStore.MemoryBudgetBytes);
        Assert.True(options.CommitLog.GroupCommit);
        Assert.Equal(Residency.Paged, options.Residency.Default);
        Assert.Equal(8_388_608, options.Residency.AutoThresholdBytes);
        Assert.True(options.Residency.ReportOnStartup);
        Assert.True(options.Snapshots.Enabled);
        Assert.Equal(100_000, options.Snapshots.IntervalTransactions);
        Assert.True(options.Snapshots.TruncateLog);
    }

    [Fact]
    public async Task Truncation_never_passes_a_wedged_live_event_subscriber()
    {
        // End-to-end through the hosted service's floor registration: a subscriber blocked on its
        // gate pins the log at its checkpoint; releasing it lets the next snapshot truncate.
        var time = new ManualClock();
        using var host = TestApp.Build(
            _root,
            new Dictionary<string, string?> { ["MelangeDb:Resume:RetentionWindowSeconds"] = "0" },
            builder => builder.Services.AddSingleton<TimeProvider>(time),
            events: melange => melange.AddEventHandler<GateHandler>());
        await host.StartAsync(TestContext.Current.CancellationToken);
        var probe = host.Services.GetRequiredService<EventProbe>();
        var reducers = host.Reducers();
        var engine = host.Engine();

        reducers.Call("PublishGate", TestApp.Caller, "wedged");
        await probe.GateEntered.WaitAsync(TestContext.Current.CancellationToken);
        for (var i = 0; i < 3; i++)
            reducers.Call("AddNote", TestApp.Caller, $"n{i}", 0.0);
        time.Advance(TimeSpan.FromMinutes(10));

        engine.TakeSnapshot();
        Assert.Equal(0UL, ((FileCommitLog)engine.Log).BaseLsn); // The wedged checkpoint pins everything.

        probe.Gate.SetResult();
        await probe.Delivered.WaitAsync(TestContext.Current.CancellationToken);
        var bus = host.Services.GetRequiredService<MelangeEventBus>();
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (bus.MinimumLiveCheckpointLsn is not { } minimum || minimum < engine.Log.HeadLsn)
        {
            Assert.True(DateTime.UtcNow < deadline, "subscriber checkpoint never caught up");
            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        time.Advance(TimeSpan.FromMinutes(10));
        engine.TakeSnapshot();
        Assert.Equal(engine.Log.HeadLsn, ((FileCommitLog)engine.Log).BaseLsn);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Invalid_residency_value_fails_with_the_key_named()
    {
        using var host = BuildHost(new Dictionary<string, string?> { ["MelangeDb:Residency:Note"] = "Pinned" });
        var exception = await Record.ExceptionAsync(() => host.StartAsync(TestContext.Current.CancellationToken));
        Assert.NotNull(exception);
        Assert.Contains("MelangeDb:Residency:Note", exception.Message);
    }
}
