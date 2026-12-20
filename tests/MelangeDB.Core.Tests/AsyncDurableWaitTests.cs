using System.Collections.Concurrent;
using Xunit;

namespace MelangeDB.Core.Tests;

/// <summary>
/// The commit log's awaitable durable watermark (road-to-0.7 phase 41, step 1), alone: a local log,
/// whose waiters keep the elected flusher, and a shipped log, whose ship loop is the only thing that
/// ships. Which logs take which path is pinned here too: a shipped log the async one, a local log
/// the sync one, as the owner decided at the cost gate (2026-12-08). The engine and its callers are
/// <see cref="InvokeAsyncTests"/> and <see cref="CommitThreadsTests"/>.
/// </summary>
public sealed class AsyncDurableWaitTests : IDisposable
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(30);

    private readonly string _root = Directory.CreateTempSubdirectory("melange-async-wait-").FullName;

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

    private FileCommitLog OpenLocal(FsyncPolicy policy = FsyncPolicy.OnCommit) =>
        new(new CommitLogOptions { Path = _root, FsyncPolicy = policy }, logger: null, telemetry: null);

    private FileCommitLog OpenShipped(LatencyShipper shipper, FsyncPolicy policy = FsyncPolicy.OnCommit, int intervalMs = 60_000, bool asyncCommit = true) =>
        new(
            new CommitLogOptions { Path = _root, FsyncPolicy = policy, FsyncIntervalMs = intervalMs, CommitPath = asyncCommit ? CommitPath.Auto : CommitPath.Sync },
            logger: null,
            telemetry: null,
            durableFloor: 0,
            shipper);

    [Fact]
    public void A_local_log_takes_the_sync_path_and_a_shipped_log_the_async_one()
    {
        // The owner's decision at the cost gate (2026-12-08): a local log keeps the synchronous
        // path exactly as before the phase, and only a shipped log ships from a thread of its own.
        using (var local = OpenLocal())
        {
            Assert.False(local.AsyncCommit);
            Assert.Null(local.ShipLoopThread);
        }

        using (var shipped = OpenShipped(new LatencyShipper()))
        {
            Assert.True(shipped.AsyncCommit);
            Assert.NotNull(shipped.ShipLoopThread);
        }
    }

    [Fact]
    public void Only_the_test_override_puts_a_log_on_the_other_path()
    {
        using (var local = new FileCommitLog(new CommitLogOptions { Path = _root, CommitPath = CommitPath.Async }, logger: null, telemetry: null))
        {
            Assert.True(local.AsyncCommit);
            Assert.Null(local.ShipLoopThread); // Nothing to ship: the elected flusher serves its waiters.
        }

        using var shipped = OpenShipped(new LatencyShipper(), asyncCommit: false);
        Assert.False(shipped.AsyncCommit);
        Assert.Null(shipped.ShipLoopThread);
    }
    private static CommitRequest Request(string reducer) =>
        new(
            new Timestamp(1),
            EngineHarness.Caller,
            reducer,
            new byte[8],
            [new RowOp(RowOpKind.Insert, TableId.FromName("Whatever"), new RowKey([1, 2, 3]), new byte[] { 4, 5, 6 })]);

    private static ulong[] Range(ulong from, ulong to) => [.. Enumerable.Range((int)from, (int)(to - from + 1)).Select(static i => (ulong)i)];

    private static void Eventually(Func<bool> condition, string what) =>
        Assert.True(SpinWait.SpinUntil(condition, Patience), what);

    private static async Task Settled(params Task[] tasks)
    {
        var all = Task.WhenAll(tasks);
        var finished = await Task.WhenAny(all, Task.Delay(Patience, TestContext.Current.CancellationToken));
        Assert.True(finished == all || tasks.All(static t => t.IsCompleted), "a waiter never settled");
    }

    [Fact]
    public void A_waiter_at_or_below_the_watermark_completes_synchronously()
    {
        using (var local = OpenLocal())
        {
            var lsn = local.Append(Request("a")).Lsn;
            local.WaitDurable(lsn);
            Assert.True(local.WaitDurableAsync(lsn, TestContext.Current.CancellationToken).IsCompletedSuccessfully);
        }

        Directory.Delete(_root, recursive: true);
        var shipper = new LatencyShipper();
        using var shipped = OpenShipped(shipper);
        var shippedLsn = shipped.Append(Request("b")).Lsn;
        shipped.WaitDurable(shippedLsn);
        Assert.True(shipped.WaitDurableAsync(shippedLsn, TestContext.Current.CancellationToken).IsCompletedSuccessfully);
        Assert.True(shipped.ShipThroughAsync(shippedLsn, TestContext.Current.CancellationToken).IsCompletedSuccessfully);
    }

    [Theory]
    [InlineData(FsyncPolicy.Interval)]
    [InlineData(FsyncPolicy.OsBuffered)]
    public void A_policy_with_no_on_commit_promise_has_nothing_to_wait_for(FsyncPolicy policy)
    {
        using var log = OpenLocal(policy);
        var lsn = log.Append(Request("a")).Lsn;

        Assert.True(log.WaitDurableAsync(lsn, TestContext.Current.CancellationToken).IsCompletedSuccessfully);
        Assert.Equal(0, log.FsyncCount);
    }

    [Fact]
    public void A_lone_local_waiter_fsyncs_inline_and_completes_before_returning()
    {
        using var log = OpenLocal();
        var lsn = log.Append(Request("a")).Lsn;

        var wait = log.WaitDurableAsync(lsn, TestContext.Current.CancellationToken);

        // No thread hop: the caller that found no flush in flight flushed, as a sync caller does.
        Assert.True(wait.IsCompletedSuccessfully);
        Assert.Equal(1, log.FsyncCount);
        Assert.Equal(lsn, log.DurableLsn);
    }

    [Fact]
    public async Task A_local_waiter_behind_a_flush_in_flight_is_covered_by_the_next_one_without_waiting_on_a_thread()
    {
        using var log = OpenLocal();
        using var holding = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        log.FlushFaultInjection = () =>
        {
            holding.Set();
            release.Wait(Patience);
        };

        var first = log.Append(Request("first")).Lsn;
        var flusher = Task.Run(() => log.WaitDurable(first), TestContext.Current.CancellationToken);
        Assert.True(holding.Wait(Patience, TestContext.Current.CancellationToken));
        log.FlushFaultInjection = null;

        var second = log.Append(Request("second")).Lsn;
        var waiting = log.WaitDurableAsync(second, TestContext.Current.CancellationToken).AsTask();
        Assert.False(waiting.IsCompleted);

        release.Set();
        await Settled(flusher, waiting);
        await waiting;

        // The flush in flight covered the first record only; nobody parked, so the second needed
        // the follow-up flush the first one scheduled.
        Assert.Equal(2, log.FsyncCount);
        Assert.Equal(second, log.DurableLsn);
    }

    [Fact]
    public async Task Waiters_complete_in_LSN_order_each_only_once_a_shipment_covers_it()
    {
        var shipper = new LatencyShipper { Gate = new SemaphoreSlim(0) };
        using var log = OpenShipped(shipper);

        var first = log.WaitDurableAsync(log.Append(Request("1")).Lsn, TestContext.Current.CancellationToken).AsTask();
        Eventually(() => shipper.Entered == 1, "the loop never started shipping");
        var second = log.WaitDurableAsync(log.Append(Request("2")).Lsn, TestContext.Current.CancellationToken).AsTask();
        var third = log.WaitDurableAsync(log.Append(Request("3")).Lsn, TestContext.Current.CancellationToken).AsTask();
        Assert.False(first.IsCompleted || second.IsCompleted || third.IsCompleted);

        // The shipment in flight chose its batch before the later appends: it covers 1 alone.
        shipper.Gate.Release();
        await first.WaitAsync(Patience, TestContext.Current.CancellationToken);
        Eventually(() => shipper.Entered == 2, "the waiters left above the watermark were not shipped");
        Assert.False(second.IsCompleted || third.IsCompleted);

        shipper.Gate.Release();
        await Settled(second, third);
        Assert.Equal(Range(1, 3), shipper.Lsns());
        Assert.Equal(2, shipper.Ships);
    }

    [Fact]
    public async Task One_shipment_covers_every_waiter_appended_while_the_last_was_in_flight()
    {
        var shipper = new LatencyShipper { Gate = new SemaphoreSlim(0) };
        using var log = OpenShipped(shipper);

        var first = log.WaitDurableAsync(log.Append(Request("first")).Lsn, TestContext.Current.CancellationToken).AsTask();
        Eventually(() => shipper.Entered == 1, "the loop never started shipping");
        var later = Enumerable.Range(0, 50).Select(i => log.WaitDurableAsync(log.Append(Request($"later-{i}")).Lsn, TestContext.Current.CancellationToken).AsTask()).ToArray();

        shipper.Gate.Release(2);
        await Settled([first, .. later]);

        Assert.Equal(2, shipper.Ships);
        Assert.Equal(Range(1, 51), shipper.Lsns());
    }

    [Fact]
    public async Task A_failed_shipment_fails_every_covered_and_later_waiter_with_the_exception_a_sync_waiter_gets()
    {
        var shipper = new LatencyShipper { Gate = new SemaphoreSlim(0) };
        using var log = OpenShipped(shipper);
        var first = log.WaitDurableAsync(log.Append(Request("first")).Lsn, TestContext.Current.CancellationToken).AsTask();
        Eventually(() => shipper.Entered == 1, "the loop never started shipping");
        var later = log.WaitDurableAsync(log.Append(Request("later")).Lsn, TestContext.Current.CancellationToken).AsTask();
        var laterLsn = log.HeadLsn;
        var sync = Task.Run(() => log.WaitDurable(laterLsn), TestContext.Current.CancellationToken);

        shipper.Fail = new ShardStorageUnavailableException("the storage is gone");
        shipper.Gate.Release(10);
        await Settled(first, later, sync);

        var covered = await Assert.ThrowsAsync<CommitOutcomeUnknownException>(() => first);
        var after = await Assert.ThrowsAsync<CommitOutcomeUnknownException>(() => later);
        var parked = await Assert.ThrowsAsync<CommitOutcomeUnknownException>(() => sync);
        Assert.IsType<ShardStorageUnavailableException>(covered.InnerException);
        Assert.IsType<ShardStorageUnavailableException>(after.InnerException);
        Assert.Equal(parked.Message, covered.Message);
        Assert.NotSame(covered, after); // One exception per waiter: rethrowing one would mangle the others' traces.

        // A waiter that arrives after the failure hears it too, and nothing more is shipped.
        await Assert.ThrowsAsync<CommitOutcomeUnknownException>(async () => await log.WaitDurableAsync(laterLsn, TestContext.Current.CancellationToken));
        Assert.Throws<InvalidOperationException>(() => log.Append(Request("after")));
        Assert.Empty(shipper.Lsns());
    }

    [Fact]
    public async Task A_failed_local_flush_fails_the_waiters_queued_behind_it_as_it_fails_parked_ones()
    {
        using var log = OpenLocal();
        using var holding = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        log.FlushFaultInjection = () =>
        {
            holding.Set();
            release.Wait(Patience);
            throw new IOException("the disk is gone");
        };

        var first = log.Append(Request("first")).Lsn;
        var flusher = Task.Run(() => log.WaitDurable(first), TestContext.Current.CancellationToken);
        Assert.True(holding.Wait(Patience, TestContext.Current.CancellationToken));
        var queued = log.WaitDurableAsync(log.Append(Request("queued")).Lsn, TestContext.Current.CancellationToken).AsTask();

        release.Set();
        await Settled(flusher, queued);

        var parked = await Assert.ThrowsAsync<InvalidOperationException>(() => flusher);
        var awaited = await Assert.ThrowsAsync<InvalidOperationException>(() => queued);
        Assert.Equal(parked.Message, awaited.Message);
        Assert.IsType<IOException>(awaited.InnerException);
    }

    [Fact]
    public async Task Closing_settles_every_queued_waiter_and_none_hangs()
    {
        // Closing ships the tail first, so waiters it covers complete.
        var shipper = new LatencyShipper { Gate = new SemaphoreSlim(0) };
        var log = OpenShipped(shipper);
        var first = log.WaitDurableAsync(log.Append(Request("first")).Lsn, TestContext.Current.CancellationToken).AsTask();
        Eventually(() => shipper.Entered == 1, "the loop never started shipping");
        var queued = Enumerable.Range(0, 5).Select(i => log.WaitDurableAsync(log.Append(Request($"q-{i}")).Lsn, TestContext.Current.CancellationToken).AsTask()).ToArray();
        var closing = Task.Run(log.Dispose, TestContext.Current.CancellationToken);
        shipper.Gate.Release(10);
        await Settled([closing, first, .. queued]);
        await Task.WhenAll(queued);
        Assert.Equal(Range(1, 6), shipper.Lsns());
        Assert.False(log.ShipLoopThread!.IsAlive);

        // A close whose tail cannot ship fails every waiter still queued, with the log's error.
        Directory.Delete(_root, recursive: true);
        var failing = new LatencyShipper { Gate = new SemaphoreSlim(0) };
        var poisoned = OpenShipped(failing);
        var held = poisoned.WaitDurableAsync(poisoned.Append(Request("held")).Lsn, TestContext.Current.CancellationToken).AsTask();
        Eventually(() => failing.Entered == 1, "the loop never started shipping");
        var stranded = Enumerable.Range(0, 5).Select(i => poisoned.WaitDurableAsync(poisoned.Append(Request($"s-{i}")).Lsn, TestContext.Current.CancellationToken).AsTask()).ToArray();
        var closingPoisoned = Task.Run(poisoned.Dispose, TestContext.Current.CancellationToken);
        failing.Fail = new ShardStorageUnavailableException("gone");
        failing.Gate.Release(10);
        await Settled([closingPoisoned, held, .. stranded]);
        await closingPoisoned;
        foreach (var waiter in stranded)
            await Assert.ThrowsAsync<CommitOutcomeUnknownException>(() => waiter);
    }

    [Fact]
    public async Task A_closed_log_answers_a_waiter_rather_than_leaving_it_queued()
    {
        var log = OpenLocal();
        var lsn = log.Append(Request("a")).Lsn;
        log.Append(Request("b"));
        log.WaitDurable(lsn);
        log.Dispose();

        // Disposing made everything durable, so a waiter for it has nothing to wait for; the log
        // still answers rather than hanging.
        Assert.True(log.WaitDurableAsync(lsn, TestContext.Current.CancellationToken).IsCompletedSuccessfully);
        await log.WaitDurableAsync(log.HeadLsn, TestContext.Current.CancellationToken);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Sync_and_async_waiters_on_one_log_all_complete(bool shipped)
    {
        var shipper = new LatencyShipper { LatencyMs = shipped ? 2 : 0 };
        using var log = shipped ? OpenShipped(shipper) : OpenLocal();
        var appended = new ConcurrentBag<ulong>();
        var waits = Enumerable.Range(0, 16).Select(worker => Task.Run(
            async () =>
            {
                for (var i = 0; i < 25; i++)
                {
                    var lsn = log.Append(Request($"w{worker}-{i}")).Lsn;
                    appended.Add(lsn);
                    if ((worker + i) % 2 == 0)
                        log.WaitDurable(lsn);
                    else
                        await log.WaitDurableAsync(lsn, TestContext.Current.CancellationToken).ConfigureAwait(false);
                    Assert.True(log.DurableLsn >= lsn);
                }
            },
            TestContext.Current.CancellationToken)).ToArray();

        await Settled(waits);
        await Task.WhenAll(waits);
        Assert.Equal(400, appended.Count);
        Assert.Equal(log.HeadLsn, log.DurableLsn);
        if (shipped)
            Assert.Equal(Range(1, 400), shipper.Lsns());
    }

    [Fact]
    public async Task Under_interval_the_loop_ships_on_the_interval_and_ShipThrough_ships_at_once()
    {
        var slow = new LatencyShipper();
        using (var log = OpenShipped(slow, FsyncPolicy.Interval, intervalMs: 60_000))
        {
            for (var i = 0; i < 3; i++)
                log.Append(Request("buffered"));
            Assert.Equal(0, slow.Ships);

            await log.ShipThroughAsync(2, TestContext.Current.CancellationToken);
            Assert.Equal(3UL, log.EgressLsn); // A shipment takes everything appended.
            log.Append(Request("more"));
            log.ShipThrough(4);
            Assert.Equal(Range(1, 4), slow.Lsns());
            Assert.All(slow.ShipThreads, thread => Assert.Same(log.ShipLoopThread, thread));
        }

        Directory.Delete(_root, recursive: true);
        var timed = new LatencyShipper();
        using var ticking = OpenShipped(timed, FsyncPolicy.Interval, intervalMs: 10);
        for (var i = 0; i < 5; i++)
            ticking.Append(Request("buffered"));
        Eventually(() => ticking.EgressLsn == 5, "the loop never shipped on its interval");
        Assert.Equal(Range(1, 5), timed.Lsns());
        Assert.All(timed.ShipThreads, thread => Assert.Same(ticking.ShipLoopThread, thread));
    }

    [Fact]
    public async Task No_caller_ships_and_no_continuation_runs_on_the_ship_loop()
    {
        var shipper = new LatencyShipper { LatencyMs = 3 };
        using var log = OpenShipped(shipper);
        var loop = log.ShipLoopThread;
        Assert.NotNull(loop);
        Assert.Equal("MelangeDB log shipper", loop.Name);
        var resumedOn = new ConcurrentBag<Thread>();

        var waits = Enumerable.Range(0, 64).Select(i => Task.Run(
            async () =>
            {
                await log.WaitDurableAsync(log.Append(Request($"c-{i}")).Lsn, TestContext.Current.CancellationToken).ConfigureAwait(false);
                resumedOn.Add(Thread.CurrentThread);
            },
            TestContext.Current.CancellationToken)).ToArray();
        log.WaitDurable(log.Append(Request("sync")).Lsn);
        await Settled(waits);

        Assert.Equal(64, resumedOn.Count);
        Assert.DoesNotContain(loop, resumedOn);
        Assert.All(shipper.ShipThreads, thread => Assert.Same(loop, thread));
    }

    [Fact]
    public void With_the_switch_off_a_shipped_log_has_no_loop_and_its_callers_ship_as_before()
    {
        var shipper = new LatencyShipper();
        using var log = OpenShipped(shipper, asyncCommit: false);

        log.WaitDurable(log.Append(Request("a")).Lsn);

        Assert.Null(log.ShipLoopThread);
        Assert.Equal([Thread.CurrentThread], shipper.ShipThreads);
    }
}
