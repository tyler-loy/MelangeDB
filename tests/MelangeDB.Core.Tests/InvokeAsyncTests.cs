using System.Diagnostics;
using System.Diagnostics.Metrics;
using Xunit;

namespace MelangeDB.Core.Tests;

/// <summary>
/// The engine's asynchronous entry point (road-to-0.7 phase 41, step 2). <c>InvokeAsync</c> shares
/// <c>Invoke</c>'s locked portion and completion and differs only in awaiting durability, so one
/// table of cases runs through both and every case must come out the same: the result or the
/// exception, the transaction counter's outcome, the reducer span's outcome, and the slow-reducer
/// warning, for both isolation levels, on a local log and on a shipped one. Since the cost gate only a
/// shipped log's callers take the async path (the owner, 2026-12-08), but <c>InvokeAsync</c> is public
/// and keeps its contract on either.
/// </summary>
public sealed class InvokeAsyncTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(30);

    public enum Entry
    {
        Sync,
        Async,
    }

    /// <summary>One case: what it does to the engine before the call, and the reducer's body.</summary>
    private sealed record Case(string Name, Action<EngineHarness> Arrange, Action<ReducerContext> Body);

    private static readonly Case[] Cases =
    [
        new("commit", static _ => { }, Insert),
        new("empty", static _ => { }, static _ => { }),
        new("abort", static _ => { }, static ctx =>
        {
            Insert(ctx);
            throw new InvalidOperationException("the body failed");
        }),
        new("rejection", static _ => { }, static _ => throw new RejectedException("not allowed")),
        new("guard", static harness => harness.Engine.AddCommitGuard(new Guard { RefuseWrite = true }), Insert),
        new("durability", static harness =>
        {
            // A local log's fsync fails, or a shipped log's storage refuses the shipment.
            if (harness.Shipper is { } shipper)
                shipper.Fail = new IOException("the storage is gone");
            else
                ((FileCommitLog)harness.Engine.Log).FlushFaultInjection = static () => throw new IOException("the disk is gone");
        }, Insert),
        new("outcome-unknown", static harness => harness.Engine.AddCommitGuard(new Guard { RefuseAcknowledgement = true }), Insert),
    ];

    public static TheoryData<string, Isolation, bool> CaseNames()
    {
        var data = new TheoryData<string, Isolation, bool>();
        foreach (var @case in Cases)
        {
            foreach (var shipped in new[] { false, true })
            {
                data.Add(@case.Name, Isolation.Serialized, shipped);
                data.Add(@case.Name, Isolation.Snapshot, shipped);
            }
        }

        return data;
    }

    private static void Insert(ReducerContext ctx) =>
        ctx.Db.Insert(new Player { Id = Identity.Hash(Guid.NewGuid().ToString()), Name = "P", RoomId = 1 });

    [Theory]
    [MemberData(nameof(CaseNames))]
    public async Task Both_entry_points_give_the_same_result_outcome_span_and_warning(string name, Isolation isolation, bool shipped)
    {
        var @case = Cases.Single(c => c.Name == name);

        var sync = await ObserveAsync(@case, isolation, Entry.Sync, shipped);
        var async = await ObserveAsync(@case, isolation, Entry.Async, shipped);

        Assert.Equal(sync.Result, async.Result);
        Assert.Equal(sync.Outcomes, async.Outcomes);
        Assert.Equal(sync.SpanOutcome, async.SpanOutcome);
        Assert.Equal(sync.Warnings, async.Warnings);

        // Not vacuous. Every case ends its span; every case is counted and, at a zero threshold,
        // warned about, except where the sync path itself says nothing: a serialized call whose
        // durability wait fails is reported by its exception alone, an outcome-unknown is counted
        // as such and not warned about, and a snapshot body that throws held no lock, so it is
        // not slow, as before the split.
        Assert.NotNull(sync.SpanOutcome);
        var silent = name == "durability" && isolation == Isolation.Serialized;
        var lockless = isolation == Isolation.Snapshot && name is "abort" or "rejection";
        Assert.Equal(silent ? 0 : 1, sync.Outcomes.Length);
        Assert.Equal(silent || lockless || name == "outcome-unknown" ? 0 : 1, sync.Warnings.Length);
    }

    private sealed record Observation(string Result, string[] Outcomes, string? SpanOutcome, string[] Warnings);

    private static async Task<Observation> ObserveAsync(Case @case, Isolation isolation, Entry entry, bool shipped)
    {
        var reducer = $"{@case.Name}-{isolation}-{entry}-{Guid.NewGuid():N}";
        using var logs = new LogCapture();
        using var harness = new EngineHarness(loggerFactory: logs, shipper: shipped ? new LatencyShipper() : null);
        Assert.Equal(shipped, harness.Engine.AsyncCommit);
        harness.Options.Telemetry.SlowReducerMs = 0;
        @case.Arrange(harness);

        var outcomes = new List<string>();
        using var meter = new MeterListener
        {
            InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == "MelangeDB" && instrument.Name == "melange.transactions")
                    l.EnableMeasurementEvents(instrument);
            },
        };
        meter.SetMeasurementEventCallback<long>((_, _, tags, _) =>
        {
            var values = tags.ToArray().ToDictionary(t => t.Key, t => t.Value);
            if (Equals(values.GetValueOrDefault("reducer"), reducer))
            {
                lock (outcomes)
                    outcomes.Add((string)values["outcome"]!);
            }
        });
        meter.Start();

        string? spanOutcome = null;
        using var spans = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "MelangeDB",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                if (activity.OperationName == "melange.reducer" && Equals(activity.GetTagItem("melange.reducer.name"), reducer))
                    spanOutcome = $"{activity.GetTagItem("melange.outcome")}/{activity.Status}";
            },
        };
        ActivitySource.AddActivityListener(spans);

        string result;
        try
        {
            var lsn = entry == Entry.Sync
                ? harness.Engine.Invoke(reducer, EngineHarness.Caller, ReadOnlyMemory<byte>.Empty, @case.Body, isolation: isolation)
                : await harness.Engine.InvokeAsync(reducer, EngineHarness.Caller, ReadOnlyMemory<byte>.Empty, @case.Body, isolation: isolation);
            result = $"lsn {lsn}";
        }
        catch (Exception exception)
        {
            result = $"{exception.GetType().Name}: {exception.Message} ({exception.InnerException?.GetType().Name})";
        }

        var warnings = logs.Entries
            .Where(e => e.EventId == 1003)
            .Select(e => $"{e.EventName} [{string.Join(",", e.Fields.Keys.Order(StringComparer.Ordinal))}] {e.Fields.GetValueOrDefault("Outcome")}")
            .ToArray();
        string[] counted;
        lock (outcomes)
            counted = [.. outcomes];
        return new Observation(result, counted, spanOutcome, warnings);
    }

    [Fact]
    public async Task The_arguments_overload_commits_as_its_sync_twin_does()
    {
        using var harness = new EngineHarness();

        var first = harness.Engine.Invoke("Sync", EngineHarness.Caller, Insert, [1, "a"]);
        var second = await harness.Engine.InvokeAsync("Async", EngineHarness.Caller, Insert, [1, "a"]);

        Assert.Equal(first + 1, second);
        Assert.Equal(second, harness.Engine.Log.DurableLsn);
        Assert.Equal(2, harness.Engine.CommittedView.Count<Player>());
        var records = harness.Engine.Log.ReadFrom(1).ToList();
        Assert.Equal(records[0].Arguments.ToArray(), records[1].Arguments.ToArray());
    }

    [Fact]
    public async Task The_nested_call_flag_is_clear_once_the_body_is_over_on_both_threads()
    {
        using var harness = new EngineHarness();
        var log = (FileCommitLog)harness.Engine.Log;
        using var holding = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        log.FlushFaultInjection = () =>
        {
            holding.Set();
            release.Wait(Patience);
        };

        // A flush held in flight, so the async call's wait cannot complete where it starts.
        var flusher = Task.Run(() => harness.Invoke("Holder", Insert), TestContext.Current.CancellationToken);
        Assert.True(holding.Wait(Patience, TestContext.Current.CancellationToken));
        log.FlushFaultInjection = null;

        ValueTask<ulong> pending = default;
        Exception? onStartingThread = null;
        var starter = new Thread(() =>
        {
            pending = harness.Engine.InvokeAsync("Waiter", EngineHarness.Caller, Insert);
            try
            {
                // The same thread, with the call still waiting for durability: not inside a body.
                harness.Engine.Invoke("SameThread", EngineHarness.Caller, static _ => { });
            }
            catch (Exception exception)
            {
                onStartingThread = exception;
            }
        });
        starter.Start();
        starter.Join();
        Assert.Null(onStartingThread);
        Assert.False(pending.IsCompleted);

        release.Set();
        var lsn = await pending;
        Assert.NotEqual(starter.ManagedThreadId, Environment.CurrentManagedThreadId);

        // The thread the completion ran on was never inside the body either.
        harness.Engine.Invoke("Continuation", EngineHarness.Caller, static _ => { });
        await flusher;
        Assert.Equal(2UL, lsn);
    }

    [Fact]
    public async Task A_nested_call_from_a_body_still_throws_on_the_async_path()
    {
        using var harness = new EngineHarness();
        var engine = harness.Engine;

        var nested = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await engine.InvokeAsync("Outer", EngineHarness.Caller, _ => engine.Invoke("Inner", EngineHarness.Caller, Insert)));
        var nestedAsync = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await engine.InvokeAsync("Outer", EngineHarness.Caller, _ => engine.InvokeAsync("Inner", EngineHarness.Caller, Insert)));

        Assert.Contains("Nested reducer calls are forbidden", nested.Message);
        Assert.Contains("Nested reducer calls are forbidden", nestedAsync.Message);
        Assert.Equal(0UL, engine.Log.HeadLsn);
    }

    [Fact]
    public async Task On_a_shipped_log_the_reply_never_waits_for_the_snapshot_upload()
    {
        var root = Directory.CreateTempSubdirectory("melange-async-snapshot-").FullName;
        using var uploading = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var shipper = new LatencyShipper { LatencyMs = 1 };
        var store = new MemoryShardStore(root, shipper);
        var uploadThread = default(Thread);
        store.OnPublishSnapshot = _ =>
        {
            uploadThread = Thread.CurrentThread;
            uploading.Set();
            release.Wait(Patience);
        };

        var options = new MelangeDbOptions
        {
            HotStore = { Path = Path.Combine(root, "hot") },
            CommitLog = { Path = Path.Combine(root, "log") },
            Snapshots = { Enabled = true, IntervalTransactions = 1, TruncateLog = false },
        };
        var engine = new MelangeEngine(
            options, EngineHarness.GeneratedRegistry(typeof(Player)), null, null, null, 0, null, warmStartSource: null, shardStore: store);
        try
        {
            var lsn = await engine.InvokeAsync("Snapshotting", EngineHarness.Caller, Insert)
                .AsTask().WaitAsync(Patience, TestContext.Current.CancellationToken);

            // Answered while the upload it triggered is still held, on a thread of its own.
            Assert.Equal(1UL, lsn);
            Assert.True(uploading.Wait(Patience, TestContext.Current.CancellationToken));
            Assert.NotNull(uploadThread);
            Assert.False(uploadThread!.IsThreadPoolThread);
        }
        finally
        {
            release.Set();
            engine.Dispose();
            try
            {
                Directory.Delete(root, recursive: true);
            }
            catch (IOException)
            {
            }
        }
    }

    [Fact]
    public async Task ApplyInternalAsync_and_ShipThroughAsync_complete_once_the_storage_holds_the_record()
    {
        var root = Directory.CreateTempSubdirectory("melange-async-internal-").FullName;
        var shipper = new LatencyShipper { LatencyMs = 5 };
        var options = new MelangeDbOptions
        {
            HotStore = { Path = Path.Combine(root, "hot") },
            CommitLog = { Path = Path.Combine(root, "log"), FsyncPolicy = FsyncPolicy.Interval, FsyncIntervalMs = 60_000 },
        };
        var engine = new MelangeEngine(
            options, EngineHarness.GeneratedRegistry(typeof(TerrainChunk)), null, null, null, 0, null, warmStartSource: null,
            shardStore: new MemoryShardStore(root, shipper));
        try
        {
            var schema = engine.Schema.Get(typeof(TerrainChunk));
            var record = await engine.ApplyInternalAsync(
                "melange/test", EngineHarness.Caller,
                [new RowOp(RowOpKind.Insert, schema.Id, SchemaKeyCodec.Encode(schema.PrimaryKey, 7L), RowSerializer.Serialize(schema, new TerrainChunk { ChunkId = 7, Data = [1], Kind = ChunkKind.Ore }))]);
            Assert.NotNull(record);
            Assert.Equal(1, engine.CommittedView.Count<TerrainChunk>());

            // Interval promises nothing on commit, so nothing has shipped; ShipThrough ships now.
            Assert.Equal(0UL, engine.EgressLsn);
            await engine.ShipThroughAsync(record!.Lsn, TestContext.Current.CancellationToken);
            Assert.Equal(record.Lsn, engine.EgressLsn);
            Assert.Null(await engine.ApplyInternalAsync("melange/test", EngineHarness.Caller, []));
        }
        finally
        {
            engine.Dispose();
            try
            {
                Directory.Delete(root, recursive: true);
            }
            catch (IOException)
            {
            }
        }
    }

    private sealed class Guard : ICommitGuard
    {
        public bool RefuseWrite { get; init; }

        public bool RefuseAcknowledgement { get; init; }

        public void Validate(string reducerName, IReadOnlyList<RowOp> writeSet, CommitOrigin origin)
        {
            if (RefuseWrite)
                throw new InvalidOperationException("the guard refused the write");
        }

        public void ValidateAcknowledgement(string reducerName, CommitOrigin origin)
        {
            if (RefuseAcknowledgement)
                throw new CommitOutcomeUnknownException("the lease was lost before the acknowledgement");
        }
    }
}
