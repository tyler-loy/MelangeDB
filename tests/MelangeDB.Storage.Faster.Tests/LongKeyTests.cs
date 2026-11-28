using System.Diagnostics;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.Faster.Tests;

/// <summary>
/// Issue #307. MelangeLog held keys of at most 1 KiB, so a paged table with a longer primary key had
/// to run on FASTER; 0.5.0 refused such a write before the commit log. Phase 32 moves a long key out
/// of its record's first page instead, so MelangeLog takes any key the commit log can record (65,535
/// bytes once encoded), and the guard before the log now refuses only past that limit, on every engine.
/// </summary>
public sealed class LongKeyTests
{
    private const int CodecLimit = 65_535;
    private static readonly TableId Table = TableId.FromName("LongKeyed");
    private static readonly TableId BlobTable = TableId.FromName("LongKeyedBlob");

    /// <summary>Keys on both sides of the 1 KiB threshold, one longer than a 64 KiB page, and one at the codec's limit.</summary>
    private static readonly string[] Keys =
    [
        "short",
        new string('t', 1_024 - 4),
        Text(1_025, 1),
        Text(5_000, 2),
        Text(40_000, 3),
        Text(CodecLimit, 4),
    ];

    [Theory]
    [InlineData(PagedEngine.MelangeLog)]
    [InlineData(PagedEngine.Faster)]
    public void A_key_at_the_codecs_limit_is_written_read_scanned_updated_deleted_and_rebuilt(PagedEngine engine)
    {
        using var harness = Harness(engine, typeof(LongKeyed));
        var schema = harness.Engine.Schema.Get(typeof(LongKeyed));
        foreach (var key in Keys)
            harness.Invoke("insert", ctx => ctx.Db.Insert(new LongKeyed { Key = key, Tag = "first", Version = 1 }));

        harness.Invoke("read", ctx =>
        {
            foreach (var key in Keys)
                Assert.Equal(1, ctx.Db.Find<LongKeyed>(key)!.Value.Version);
        });
        Assert.Equal(Keys.Length, harness.Engine.HotStore.Count(Table));
        Assert.Equal(
            Keys.Select(key => SchemaKeyCodec.Encode(schema.PrimaryKey, key)).Order(),
            harness.Engine.HotStore.Scan(Table).Select(static pair => pair.Key).Order());

        // Updates, an index move, a delete and a re-insert of the longest key.
        foreach (var key in Keys)
            harness.Invoke("update", ctx => ctx.Db.Update(new LongKeyed { Key = key, Tag = "second", Version = 2 }));
        harness.Invoke("delete", ctx => ctx.Db.Delete<LongKeyed>(Keys[^1]));
        Assert.False(harness.Engine.HotStore.TryGetRow(Table, SchemaKeyCodec.Encode(schema.PrimaryKey, Keys[^1]), out _));
        harness.Invoke("reinsert", ctx => ctx.Db.Insert(new LongKeyed { Key = Keys[^1], Tag = "second", Version = 3 }));

        void Verify()
        {
            Assert.Equal(Keys.Length, harness.Engine.HotStore.Count(Table));
            Assert.Equal(Keys.Length, harness.Engine.HotStore.ScanIndex(Table, "Tag", SchemaKeyCodec.Encode(schema.Column("Tag"), "second")).Count());
            Assert.Empty(harness.Engine.HotStore.ScanIndex(Table, "Tag", SchemaKeyCodec.Encode(schema.Column("Tag"), "first")));
            harness.Invoke("verify", ctx =>
            {
                for (var i = 0; i < Keys.Length; i++)
                    Assert.Equal(i == Keys.Length - 1 ? 3 : 2, ctx.Db.Find<LongKeyed>(Keys[i])!.Value.Version);
            });
        }

        Verify();
        harness.Restart();
        Verify();
    }

    [Theory]
    [InlineData(PagedEngine.MelangeLog)]
    [InlineData(PagedEngine.Faster)]
    public void A_key_past_the_codecs_limit_is_refused_before_the_log_and_the_database_carries_on(PagedEngine engine)
    {
        using var harness = Harness(engine, typeof(LongKeyed));
        Assert.Equal(int.MaxValue, harness.Engine.HotStore.MaxKeyBytes);
        var head = harness.Engine.Log.HeadLsn;

        var refused = Assert.ThrowsAny<Exception>(() =>
            harness.Invoke("insert", ctx => ctx.Db.Insert(new LongKeyed { Key = Text(CodecLimit + 1, 0), Tag = "t", Version = 1 })));
        Assert.IsNotType<CommitOutcomeUnknownException>(refused);
        Assert.Contains("longer than the commit log records", Flatten(refused));
        Assert.Equal(head, harness.Engine.Log.HeadLsn);

        harness.Invoke("after", ctx => ctx.Db.Insert(new LongKeyed { Key = Text(2_000, 1), Tag = "t", Version = 1 }));
        harness.Restart();
        Assert.Equal(1, harness.Engine.HotStore.Count(Table));
        harness.Invoke("again", ctx => ctx.Db.Insert(new LongKeyed { Key = Text(3_000, 2), Tag = "t", Version = 1 }));
    }

    /// <summary>
    /// The deployment the 0.5.0 upgrade notes kept on FASTER: a log, snapshot included, that holds
    /// long keys in both spaces. It rebuilds into MelangeLog on the next start, and restores from a
    /// backup into MelangeLog, byte for byte.
    /// </summary>
    [Fact]
    public void A_log_holding_long_keys_rebuilds_into_melangelog_after_a_restart_and_after_a_restore()
    {
        using var harness = Harness(PagedEngine.Faster, typeof(LongKeyed), typeof(LongKeyedBlob));
        for (var i = 0; i < Keys.Length; i++)
        {
            var (key, version) = (Keys[i], i);
            harness.Invoke("seed", ctx =>
            {
                ctx.Db.Insert(new LongKeyed { Key = key, Tag = $"tag{version % 2}", Version = version });
                ctx.Db.Insert(new LongKeyedBlob { Key = key, Version = version, Data = StoreContractTests.MakeBlob(version, 3_000) });
            });
        }

        harness.Options.Resume.RetentionWindowSeconds = 0;
        Assert.NotNull(harness.Engine.TakeSnapshot());
        Assert.True(harness.Engine.Log.BaseLsn > 0);
        harness.Invoke("tail", ctx =>
        {
            ctx.Db.Update(new LongKeyedBlob { Key = Keys[^1], Version = 99, Data = StoreContractTests.MakeBlob(99, 5_000) });
            ctx.Db.Delete<LongKeyed>(Keys[3]);
            ctx.Db.Insert(new LongKeyed { Key = Text(20_000, 9), Tag = "late", Version = 7 });
        });

        var before = harness.Dump().Order().ToList();
        harness.Engine.Dispose();

        using (var rebuilt = Open(harness.Options, harness.Options.CommitLog.Path, Path.Combine(harness.Root, "hot-melangelog")))
            Assert.Equal(before, Dump(rebuilt));

        var archive = Path.Combine(harness.Root, "world.mbak");
        MelangeBackup.Create(harness.Options.CommitLog.Path, archive);
        MelangeBackup.Verify(archive);
        var restored = Path.Combine(harness.Root, "restored");
        MelangeBackup.Restore(archive, restored);
        using (var fromBackup = Open(harness.Options, restored, Path.Combine(harness.Root, "hot-restored")))
            Assert.Equal(before, Dump(fromBackup));
    }

    /// <summary>
    /// Short keys, keys just past the threshold, and keys up to the codec's limit, in the main space
    /// and the blob space. Hot rows are rewritten every round; cold rows are written once, so the first
    /// segments stay partly live and compaction must copy them forward, long keys included, before it
    /// can drop those segments. Every row reads back, before and after a restart.
    /// </summary>
    [Fact]
    [Trait("Category", "Slow")]
    public void Mixed_short_and_long_keys_survive_compaction_and_a_restart()
    {
        const int hotRows = 90;
        const int rows = 150;
        const int rounds = 20;
        var keys = Enumerable.Range(0, rows).Select(static i => (i % 3) switch
        {
            0 => $"s{i}",
            1 => Text(1_025 + (i * 37 % 2_000), i),
            _ => Text(i is 2 or 92 ? CodecLimit : 8_000 + (i * 997 % 22_000), i),
        }).ToArray();
        static int Version(int row, int round) => row < hotRows ? round : 0;
        static byte[] Data(int row, int version) => StoreContractTests.MakeBlob(row * 1_000 + version, 4_096 + ((row * 31 + version * 977) % 8_192));

        using var harness = new StoreHarness(
            StoreKind.Faster,
            options =>
            {
                // 1 MiB a space and 2 MiB segments: a round (about 1.3 MB in each space) outgrows the
                // ring, so rewrites are appends, not in place, and garbage reaches compaction's floor.
                options.Residency.Default = Residency.Paged;
                options.HotStore.MemoryBudgetBytes = 2L << 20;
                options.HotStore.Compaction.Enabled = true;
            },
            tables: [typeof(LongKeyedBlob)],
            provider: new FasterHotStoreProvider(PagedEngine.MelangeLog));
        for (var round = 0; round < rounds; round++)
        {
            for (var start = 0; start < (round == 0 ? rows : hotRows); start += 30)
            {
                var (version, from) = (round, start);
                harness.Invoke("rewrite", ctx =>
                {
                    for (var i = from; i < from + 30; i++)
                    {
                        var row = new LongKeyedBlob { Key = keys[i], Version = version, Data = Data(i, version) };
                        if (version == 0)
                            ctx.Db.Insert(row);
                        else
                            ctx.Db.Update(row);
                    }
                });
            }
        }

        var store = harness.Engine.HotStore;
        var clock = Stopwatch.StartNew();
        while (store.Statistics().Logs.Any(static log => log.ReclaimedBytes == 0 || log.RelocatedBytes == 0) && clock.Elapsed < TimeSpan.FromSeconds(30))
            Thread.Sleep(20);
        Assert.All(store.Statistics().Logs, static log =>
        {
            Assert.True(log.ReclaimedBytes > 0 && log.RelocatedBytes > 0, $"{log.Space}: reclaimed {log.ReclaimedBytes}, relocated {log.RelocatedBytes}");
            Assert.Equal(0, log.IntegrityFailures);
        });

        void Verify()
        {
            Assert.Equal(rows, harness.Engine.HotStore.Count(BlobTable));
            harness.Invoke("verify", ctx =>
            {
                for (var i = 0; i < rows; i++)
                {
                    var row = ctx.Db.Find<LongKeyedBlob>(keys[i])!.Value;
                    Assert.Equal(Version(i, rounds - 1), row.Version);
                    Assert.Equal(Data(i, Version(i, rounds - 1)), row.Data);
                }
            });
            Assert.Equal(rows, harness.Engine.HotStore.Scan(BlobTable).Count());
        }

        Verify();
        harness.Restart();
        Verify();
    }

    /// <summary>
    /// Long keys over a disk that fails: the flusher's error reaches the writer that needs a page, the
    /// engine closes to writes, and a restart rebuilds every acknowledged long-keyed row from the log.
    /// </summary>
    [Fact]
    public void Long_keys_over_a_failed_flush_close_the_engine_and_a_restart_rebuilds_them()
    {
        var failing = true;
        var provider = new FasterHotStoreProvider(new MelangeLogPagedKvFactory(failFlushForTest: page => Volatile.Read(ref failing) && page >= 4));
        using var harness = new StoreHarness(
            StoreKind.Faster,
            options => options.Residency.Default = Residency.Paged,
            tables: [typeof(LongKeyed)],
            provider: provider);

        // 40 KB keys, so about 80 KB a row with the row's own copy, through an 8 MiB main space.
        var acknowledged = 0;
        var unknown = Assert.Throws<CommitOutcomeUnknownException>(() =>
        {
            for (var i = 0; i < 1_000; i++)
            {
                var key = Text(40_000, i);
                harness.Invoke("insert", ctx => ctx.Db.Insert(new LongKeyed { Key = key, Tag = "t", Version = 1 }));
                acknowledged++;
            }
        });
        Assert.IsType<IOException>(unknown.InnerException);
        Assert.NotNull(harness.Engine.ProjectionFailure);

        Volatile.Write(ref failing, false);
        harness.Restart();
        Assert.Null(harness.Engine.ProjectionFailure);
        Assert.InRange(harness.Engine.HotStore.Count(Table), acknowledged, acknowledged + 1);
        harness.Invoke("verify", ctx =>
        {
            for (var i = 0; i < acknowledged; i++)
                Assert.Equal(1, ctx.Db.Find<LongKeyed>(Text(40_000, i))!.Value.Version);
        });
        harness.Invoke("after", ctx => ctx.Db.Insert(new LongKeyed { Key = Text(40_000, 99_999), Tag = "t", Version = 2 }));
    }

    /// <summary>A key of exactly <paramref name="length"/> UTF-8 bytes, unique by <paramref name="seed"/> in its last characters.</summary>
    private static string Text(int length, int seed)
    {
        var suffix = $"-{seed}";
        return new string((char)('a' + seed % 26), length - suffix.Length) + suffix;
    }

    private static string Flatten(Exception exception) =>
        exception.InnerException is { } inner ? exception.Message + " | " + Flatten(inner) : exception.Message;

    private static StoreHarness Harness(PagedEngine engine, params Type[] tables) =>
        new(
            StoreKind.Faster,
            options => options.Residency.Default = Residency.Paged,
            tables: tables,
            provider: new FasterHotStoreProvider(engine));

    /// <summary>A MelangeLog engine over <paramref name="logPath"/>, with a fresh hot-store directory.</summary>
    private static MelangeEngine Open(MelangeDbOptions template, string logPath, string hotPath)
    {
        var options = new MelangeDbOptions
        {
            HotStore = { Path = hotPath, Engine = HotStoreEngine.Faster, MemoryBudgetBytes = template.HotStore.MemoryBudgetBytes },
            Residency = { Default = Residency.Paged },
            CommitLog = { Path = logPath },
        };
        return new MelangeEngine(
            options,
            new SchemaRegistry(new MelangeDB.Generated.MelangeModel().Tables()
                .Where(static t => t.RowType == typeof(LongKeyed) || t.RowType == typeof(LongKeyedBlob))),
            loggerFactory: null,
            timeProvider: null,
            new FasterHotStoreProvider(PagedEngine.MelangeLog));
    }

    private static List<string> Dump(MelangeEngine engine)
    {
        var dump = new List<string>();
        foreach (var table in engine.Schema.Tables)
        {
            foreach (var pair in engine.HotStore.Scan(table.Id))
                dump.Add($"{table.Name}|{pair.Key}|{Convert.ToHexStringLower(pair.Value.Span)}");
        }

        return [.. dump.Order()];
    }
}
