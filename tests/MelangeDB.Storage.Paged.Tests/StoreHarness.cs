using MelangeDB.Core;

namespace MelangeDB.Storage.Paged.Tests;

public enum StoreKind
{
    InMemory,
    Paged,
}

/// <summary>
/// One engine over a throwaway data directory, parameterized by hot-store engine — the fixture
/// that runs the same suite against <see cref="InMemoryHotStore"/> and
/// <see cref="PagedHotStore"/>. <see cref="Restart"/> simulates a process kill and restart: the
/// old engine is abandoned and a fresh one rebuilds from the snapshot and log alone, which for the
/// paged store is its entire recovery story.
/// </summary>
internal sealed class StoreHarness : IDisposable
{
    private static readonly Type[] DefaultTables =
    [
        typeof(Creature),
        typeof(ItemDefinition),
        typeof(TerrainBlob),
        typeof(AutoSized),
        typeof(NamedThing),
    ];

    private readonly Type[] _tables;
    private readonly TimeProvider? _timeProvider;
    private readonly IHotStoreProvider? _provider;
    private readonly Microsoft.Extensions.Logging.ILoggerFactory? _loggerFactory;

    public StoreHarness(
        StoreKind kind,
        Action<MelangeDbOptions>? configure = null,
        Type[]? tables = null,
        TimeProvider? timeProvider = null,
        IHotStoreProvider? provider = null,
        bool directoryOverride = true,
        Microsoft.Extensions.Logging.ILoggerFactory? loggerFactory = null)
    {
        Kind = kind;
        _loggerFactory = loggerFactory;
        _tables = tables ?? DefaultTables;
        _timeProvider = timeProvider;
        _provider = provider;
        Root = Directory.CreateTempSubdirectory("melange-paged-test-").FullName;
        Options = new MelangeDbOptions
        {
            HotStore =
            {
                Path = Path.Combine(Root, "hot"),
                Engine = kind == StoreKind.Paged ? HotStoreEngine.Paged : HotStoreEngine.InMemory,
                MemoryBudgetBytes = 8 * 1024 * 1024,
            },
            CommitLog = { Path = Path.Combine(Root, "log") },
        };
        configure?.Invoke(Options);

        // MELANGE_TEST_NATIVE_DIRECTORY=0 (or 1) runs every harness test with the managed (or native)
        // directory and indexes; CI runs the suite once each way. A test that sets both kinds itself
        // opts out.
        if (directoryOverride && Environment.GetEnvironmentVariable("MELANGE_TEST_NATIVE_DIRECTORY") is "0" or "1")
            Options.HotStore.NativeDirectory = Environment.GetEnvironmentVariable("MELANGE_TEST_NATIVE_DIRECTORY") == "1";
        Engine = CreateEngine();
    }

    public StoreKind Kind { get; }

    public string Root { get; }

    public MelangeDbOptions Options { get; }

    public MelangeEngine Engine { get; private set; }

    public static Identity Caller { get; } = Identity.Hash("paged-test-caller");

    public void Invoke(string reducerName, Action<ReducerContext> body) =>
        Engine.Invoke(reducerName, Caller, body);

    /// <summary>Restarts the engine, rebuilding from the snapshot and log alone.</summary>
    public void Restart()
    {
        Engine.Dispose();
        Engine = CreateEngine();
    }

    /// <summary>A deterministic, byte-faithful dump of every table: (table, key hex, row hex).</summary>
    public List<string> Dump()
    {
        var dump = new List<string>();
        foreach (var table in Engine.Schema.Tables)
        {
            foreach (var pair in Engine.HotStore.Scan(table.Id))
                dump.Add($"{table.Name}|{pair.Key}|{Convert.ToHexStringLower(pair.Value.Span)}");
        }

        return dump;
    }

    public void Dispose()
    {
        Engine.Dispose();
        try
        {
            Directory.Delete(Root, recursive: true);
        }
        catch (IOException)
        {
            // A concurrently open read handle on Windows; the temp dir reaper gets it later.
        }
        catch (UnauthorizedAccessException)
        {
        }
    }

    private MelangeEngine CreateEngine() =>
        new(
            Options,
            new SchemaRegistry(new MelangeDB.Generated.MelangeModel().Tables().Where(t => _tables.Contains(t.RowType))),
            _loggerFactory,
            _timeProvider,
            Kind == StoreKind.Paged ? _provider ?? new PagedHotStoreProvider() : null);
}
