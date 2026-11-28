using System.Collections.Concurrent;
using System.Text.Json;
using MelangeDB.Core;
using Microsoft.Extensions.Logging;
using Xunit;

namespace MelangeDB.Storage.Paged.Tests;

/// <summary>
/// Phase 33: FASTER is removed and MelangeLog is the paged store's only engine. A 0.5 deployment
/// upgrades by restarting: the store is rebuilt from the commit log, so what is left to test is what
/// 0.5 can leave behind. That is its configuration (<c>HotStore:Engine = Faster</c>, an alias with a
/// warning; the host suite covers the refused <c>HotStore:PagedEngine = Faster</c>) and the FASTER
/// engine's files in <c>HotStore:Path</c>, which are swept on start and never read.
/// </summary>
public sealed class FasterUpgradeTests
{
    [Fact]
    public void The_paged_store_runs_on_melangelog()
    {
        using var harness = new StoreHarness(StoreKind.Paged);
        Assert.Equal("melangelog", ((PagedHotStore)harness.Engine.HotStore).EngineName);
        Assert.Equal(HotStoreEngine.Paged, new PagedHotStoreProvider().Engine);
    }

    [Fact]
    public void Engine_faster_runs_the_paged_store_with_a_warning_per_store_created()
    {
        var logs = new CapturingLoggerFactory();
        using var harness = new StoreHarness(
            StoreKind.Paged,
#pragma warning disable CS0618 // The 0.5 name under test.
            options => options.HotStore.Engine = HotStoreEngine.Faster,
#pragma warning restore CS0618
            loggerFactory: logs);
        harness.Invoke("seed", ctx => ctx.Db.Insert(new Creature { ChunkId = 3, Name = "heron", X = 2.5f }));

        Assert.IsType<PagedHotStore>(harness.Engine.HotStore);
        var warning = Assert.Single(logs.Entries, static e => e.EventId == 1103);
        Assert.Equal(LogLevel.Warning, warning.Level);

        var before = harness.Dump();
        harness.Restart();
        Assert.Equal(before, harness.Dump());
        Assert.Equal(2, logs.Entries.Count(static e => e.EventId == 1103));
    }

    [Fact]
    public void Paged_keeps_the_number_faster_had_and_faster_parses_to_a_value_of_its_own()
    {
        // A configuration that named the engine by number meant the paged store by 2 before 0.6.
        Assert.Equal(2, (int)HotStoreEngine.Paged);
        Assert.True(Enum.TryParse<HotStoreEngine>("Faster", out var parsed));
#pragma warning disable CS0618
        Assert.Equal(HotStoreEngine.Faster, parsed);
#pragma warning restore CS0618
        Assert.NotEqual(HotStoreEngine.Paged, parsed);
    }

    /// <summary>
    /// What a killed 0.5 process leaves in <c>HotStore:Path</c> on Linux: FASTER's hybrid-log
    /// segments, <c>main.hlog.N</c> and <c>blob.hlog.N</c>. The first 0.6 start deletes them, logs
    /// EventId 1521 once with what it reclaimed, leaves every other file alone, and rebuilds the same
    /// rows from the commit log, so nothing in them was read.
    /// </summary>
    [Fact]
    public void Files_the_faster_engine_left_are_swept_at_start_and_never_read()
    {
        var logs = new CapturingLoggerFactory();
        using var harness = new StoreHarness(StoreKind.Paged, loggerFactory: logs);
        for (var i = 0; i < 40; i++)
        {
            var chunk = i;
            harness.Invoke("seed", ctx =>
            {
                ctx.Db.Insert(new Creature { ChunkId = chunk, Name = $"c{chunk}", X = chunk });
                ctx.Db.Insert(new TerrainBlob { ChunkId = chunk, Data = StoreContractTests.MakeBlob(chunk, 2_000) });
            });
        }

        var before = harness.Dump();
        harness.Engine.Dispose();
        Assert.DoesNotContain(logs.Entries, static e => e.EventId == 1521);

        // Segments the size and shape of FASTER's: garbage that would fail any read as a record,
        // MelangeLog's or otherwise. A file that merely mentions hlog, and one in a subdirectory,
        // are not 0.5's and stay.
        var hot = harness.Options.HotStore.Path;
        var planted = new Dictionary<string, int>
        {
            ["main.hlog.0"] = 64 * 1024,
            ["main.hlog.1"] = 4 * 1024,
            ["blob.hlog.0"] = 32 * 1024,
        };
        foreach (var (name, length) in planted)
            File.WriteAllBytes(Path.Combine(hot, name), Garbage(length));
        File.WriteAllText(Path.Combine(hot, "notes-about-main.hlog.txt"), "an operator's file");
        Directory.CreateDirectory(Path.Combine(hot, "keep"));
        File.WriteAllBytes(Path.Combine(hot, "keep", "main.hlog.0"), Garbage(16));

        harness.Restart();

        foreach (var name in planted.Keys)
            Assert.False(File.Exists(Path.Combine(hot, name)), name);
        Assert.True(File.Exists(Path.Combine(hot, "notes-about-main.hlog.txt")));
        Assert.True(File.Exists(Path.Combine(hot, "keep", "main.hlog.0")));
        Assert.Equal(before, harness.Dump());

        var removed = Assert.Single(logs.Entries, static e => e.EventId == 1521);
        Assert.Equal(LogLevel.Information, removed.Level);
        Assert.Contains("3 file(s)", removed.Message);
        Assert.Contains($"{planted.Values.Sum()} bytes", removed.Message);

        // Nothing left to sweep: the next start is silent.
        harness.Restart();
        Assert.Single(logs.Entries, static e => e.EventId == 1521);
        Assert.Equal(before, harness.Dump());
    }

    [Fact]
    public void A_fresh_directory_logs_no_sweep()
    {
        var logs = new CapturingLoggerFactory();
        using var harness = new StoreHarness(StoreKind.Paged, loggerFactory: logs);
        harness.Invoke("seed", ctx => ctx.Db.Insert(new Creature { ChunkId = 1, Name = "wren", X = 1 }));
        harness.Restart();
        Assert.DoesNotContain(logs.Entries, static e => e.EventId == 1521);
    }

    [Fact]
    public void The_paged_store_depends_on_no_faster_package_or_assembly()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "MelangeDB.slnx")))
            directory = directory.Parent;
        Assert.NotNull(directory);
        var assetsPath = Path.Combine(directory.FullName, "src", "MelangeDB.Storage.Paged", "obj", "project.assets.json");
        Assert.True(File.Exists(assetsPath), $"Missing {assetsPath}; restore the solution first.");

        using var assets = JsonDocument.Parse(File.ReadAllText(assetsPath));
        var resolved = assets.RootElement.GetProperty("targets").EnumerateObject()
            .SelectMany(static target => target.Value.EnumerateObject().Select(static library => library.Name.Split('/')[0]))
            .ToList();
        Assert.NotEmpty(resolved);
        Assert.DoesNotContain(resolved, static name => name.Contains("FASTER", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(
            typeof(PagedHotStore).Assembly.GetReferencedAssemblies(),
            static reference => (reference.Name ?? string.Empty).Contains("FASTER", StringComparison.OrdinalIgnoreCase));
    }

    private static byte[] Garbage(int length)
    {
        var bytes = new byte[length];
        new Random(length).NextBytes(bytes);
        return bytes;
    }

    private sealed class CapturingLoggerFactory : ILoggerFactory
    {
        public ConcurrentQueue<(int EventId, LogLevel Level, string Message)> Entries { get; } = [];

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public ILogger CreateLogger(string categoryName) => new Logger(this);

        public void Dispose()
        {
        }

        private sealed class Logger(CapturingLoggerFactory owner) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                owner.Entries.Enqueue((eventId.Id, logLevel, formatter(state, exception)));
        }
    }
}
