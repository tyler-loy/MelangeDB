using Microsoft.Extensions.Options;
using Xunit;

namespace MelangeDB.Core.Tests;

/// <summary>
/// The scheduler on the two commit paths (road-to-0.7 phase 41, decision 6). On a shipped log a
/// fire awaits its commit's durability, so the drain gives its thread back while the storage
/// answers; on a local log the drain holds it through the fire, exactly as before the phase.
/// </summary>
public sealed class ScheduledFireAsyncTests : IDisposable
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(30);

    private readonly string _root = Directory.CreateTempSubdirectory("melange-sched-async-").FullName;

    public void Dispose()
    {
        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (IOException)
        {
            // A handle Windows has not released yet; the temp reaper gets it.
        }
    }

    public struct Wakeup
    {
        public ulong Id;
        public ScheduleAt Tick;
    }

    [Fact]
    public async Task On_a_shipped_log_a_fire_awaits_the_storage_without_holding_the_drain()
    {
        var shipper = new LatencyShipper();
        using var engine = Open(shipper);
        Assert.True(engine.AsyncCommit);
        Seed(engine);

        var fired = 0;
        using var gate = new SemaphoreSlim(0);
        shipper.Gate = gate;
        var scheduler = Start(engine, () => Interlocked.Increment(ref fired));
        try
        {
            // Start drains what is due on the calling thread. The fire's body has run and its commit
            // is appended, but the storage holds the shipment, so it is not durable, and Start has
            // returned regardless: the drain awaits rather than holds this thread.
            await Task.Run(scheduler.Start, TestContext.Current.CancellationToken).WaitAsync(Patience, TestContext.Current.CancellationToken);
            Assert.Equal(1, Volatile.Read(ref fired));
            Assert.True(engine.Log.DurableLsn < engine.Log.HeadLsn);

            gate.Release(1_000);
            var head = engine.Log.HeadLsn;
            await engine.Log.WaitDurableAsync(head, TestContext.Current.CancellationToken).AsTask().WaitAsync(Patience, TestContext.Current.CancellationToken);
        }
        finally
        {
            gate.Release(1_000);
            scheduler.Stop();
        }

        // A one-shot consumes its row in the fire's own commit, and the drain finished it: no row
        // is left and nothing fired twice.
        Assert.Empty(engine.HotStore.Scan(engine.Schema.Tables.Single().Id));
        Assert.Equal(1, Volatile.Read(ref fired));
    }

    [Fact]
    public void On_a_local_log_the_drain_holds_its_thread_through_the_fire_as_before()
    {
        using var engine = Open(shipper: null);
        Assert.False(engine.AsyncCommit);
        Seed(engine);

        var fired = 0;
        var scheduler = Start(engine, () => Interlocked.Increment(ref fired));
        try
        {
            scheduler.Start();

            // Synchronous throughout: by the time Start returns the fire is durable.
            Assert.Equal(1, Volatile.Read(ref fired));
            Assert.Equal(engine.Log.HeadLsn, engine.Log.DurableLsn);
            Assert.Empty(engine.HotStore.Scan(engine.Schema.Tables.Single().Id));
        }
        finally
        {
            scheduler.Stop();
        }
    }

    private MelangeEngine Open(LatencyShipper? shipper)
    {
        var options = new MelangeDbOptions
        {
            HotStore = { Path = Path.Combine(_root, "hot") },
            CommitLog = { Path = Path.Combine(_root, "log") },
        };
        return new MelangeEngine(
            options, new SchemaRegistry([WakeupTable()]), null, null, null, 0, null, warmStartSource: null,
            shipper is null ? null : new MemoryShardStore(_root, shipper));
    }

    private static void Seed(MelangeEngine engine) =>
        engine.Invoke("Seed", Identity.Hash("seed"), ctx =>
            ctx.Db.Insert(new Wakeup { Id = 1, Tick = ScheduleAt.Instant(Timestamp.FromDateTimeOffset(DateTimeOffset.UtcNow)) }));

    private static MelangeScheduler Start(MelangeEngine engine, Action onFire)
    {
        var options = new MelangeDbOptions();
        var host = TestReducerHost.Create(engine, options, TestReducerHost.Reducer("Wake", _ => onFire()));
        return new MelangeScheduler(engine, host, new Fixed(options));
    }

    private static TableSchema WakeupTable()
    {
        var columns = typeof(Wakeup).GetFields()
            .OrderBy(f => f.MetadataToken)
            .Select(f => new ColumnSchema
            {
                Name = f.Name,
                ClrType = f.FieldType,
                Kind = f.FieldType == typeof(ulong) ? ColumnKind.UInt64 : ColumnKind.ScheduleAt,
                IsPrimaryKey = f.Name == "Id",
                GetValue = row => f.GetValue(row),
                SetValue = (row, value) => f.SetValue(row, value),
            })
            .ToList();
        return new TableSchema(typeof(Wakeup), "Wakeup", columns, residency: Residency.Resident, scheduled: "Wake");
    }

    private sealed class Fixed(MelangeDbOptions value) : IOptionsMonitor<MelangeDbOptions>
    {
        public MelangeDbOptions CurrentValue { get; } = value;

        public MelangeDbOptions Get(string? name) => CurrentValue;

        public IDisposable? OnChange(Action<MelangeDbOptions, string?> listener) => null;
    }
}
