using System.Buffers.Binary;
using Microsoft.Win32.SafeHandles;
using Xunit;

namespace MelangeDB.Core.Tests;

/// <summary>
/// The commit log over shard storage that is not its file (road-to-0.6 phase 39): where it would
/// fsync, it ships, and its watermarks mean what the storage has accepted. A recording shipper
/// stands in for a driver, so every test can check that what was shipped is exactly the log, each
/// record once and in order, whatever compaction did to the local file.
/// </summary>
public sealed class ShippedLogTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("melange-shipped-").FullName;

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

    private FileCommitLog Open(
        RecordingShipper shipper, FsyncPolicy policy = FsyncPolicy.OnCommit, bool groupCommit = true, int intervalMs = 10) =>
        new(
            new CommitLogOptions { Path = _root, FsyncPolicy = policy, GroupCommit = groupCommit, FsyncIntervalMs = intervalMs },
            logger: null,
            telemetry: null,
            durableFloor: 0,
            shipper);

    private static CommitRequest Request(string reducer, int size = 8) =>
        new(
            new Timestamp(1),
            EngineHarness.Caller,
            reducer,
            new byte[size],
            [new RowOp(RowOpKind.Insert, TableId.FromName("Whatever"), new RowKey([1, 2, 3]), new byte[] { 4, 5, 6 })]);

    private static void Commit(FileCommitLog log, int count, int size = 8)
    {
        for (var i = 0; i < count; i++)
            log.WaitDurable(log.Append(Request("reducer", size)).Lsn);
    }

    private static ulong[] Range(ulong from, ulong to) => [.. Enumerable.Range((int)from, (int)(to - from + 1)).Select(static i => (ulong)i)];

    [Fact]
    public void A_commit_waits_for_the_storage_rather_than_the_disk_and_ships_each_record_once()
    {
        var shipper = new RecordingShipper();
        using var log = Open(shipper);

        Commit(log, 5);

        Assert.Equal(Range(1, 5), shipper.Lsns());
        Assert.Equal(5UL, log.DurableLsn);
        Assert.Equal(5UL, log.EgressLsn);
        Assert.Equal(5, shipper.Ships);
    }

    [Fact]
    public async Task Commits_that_wait_while_a_shipment_is_in_flight_share_the_next_one()
    {
        var shipper = new RecordingShipper();
        using var log = Open(shipper);
        using var release = new ManualResetEventSlim();
        using var shipping = new ManualResetEventSlim();
        shipper.BeforeShip = () =>
        {
            shipping.Set();
            release.Wait(TimeSpan.FromSeconds(30));
        };

        var first = log.Append(Request("first"));
        var waiting = Task.Run(() => log.WaitDurable(first.Lsn), TestContext.Current.CancellationToken);
        Assert.True(shipping.Wait(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));
        var later = Enumerable.Range(0, 3).Select(i => log.Append(Request($"later-{i}")).Lsn).ToList();
        var laterWaits = later.Select(lsn => Task.Run(() => log.WaitDurable(lsn), TestContext.Current.CancellationToken)).ToList();
        shipper.BeforeShip = null;
        release.Set();
        await waiting;
        await Task.WhenAll(laterWaits);

        Assert.Equal(2, shipper.Ships);
        Assert.Equal(Range(1, 4), shipper.Lsns());
    }

    [Fact]
    public void Compaction_neither_advances_the_watermark_nor_ships_a_record_twice()
    {
        var shipper = new RecordingShipper();
        using var log = Open(shipper);
        Commit(log, 20);

        // Records appended but not yet shipped survive a compaction that removes shipped ones.
        log.Append(Request("unshipped-1"));
        log.Append(Request("unshipped-2"));
        log.TruncateBefore(15);

        Assert.Equal(15UL, log.BaseLsn);
        Assert.Equal(20UL, log.FsyncedLsn); // A local rewrite made nothing durable.
        Assert.Equal(15UL, shipper.TruncatedAt);

        Commit(log, 3);
        Assert.Equal(Range(1, 25), shipper.Lsns());
        Assert.Equal(Range(16, 25), log.ReadFrom(1).Select(static r => r.Lsn).ToArray());
    }

    [Fact]
    public void Truncation_never_passes_what_the_storage_holds()
    {
        var shipper = new RecordingShipper();
        using var log = Open(shipper, FsyncPolicy.Interval, intervalMs: 60_000);
        for (var i = 0; i < 10; i++)
            log.Append(Request("buffered"));
        log.ShipThrough(4);
        Assert.Equal(10UL, log.FsyncedLsn); // A shipment takes everything appended.
        for (var i = 0; i < 5; i++)
            log.Append(Request("more"));

        log.TruncateBefore(15);

        Assert.Equal(10UL, log.BaseLsn);
        log.ShipThrough(15);
        Assert.Equal(Range(1, 15), shipper.Lsns());
    }

    [Fact]
    public void Under_interval_commits_do_not_wait_and_only_what_was_shipped_may_leave_the_process()
    {
        var shipper = new RecordingShipper();
        using var log = Open(shipper, FsyncPolicy.Interval, intervalMs: 60_000);

        var record = log.Append(Request("buffered"));

        Assert.Null(log.WaitDurable(record.Lsn));
        Assert.Equal(1UL, log.DurableLsn); // The policy's promise is the head, as on a filesystem.
        Assert.Equal(0UL, log.EgressLsn);
        Assert.Equal(0, shipper.Ships);

        log.ShipThrough(record.Lsn);

        Assert.Equal(1UL, log.EgressLsn);
        Assert.Equal(Range(1, 1), shipper.Lsns());
    }

    [Fact]
    public async Task Under_interval_the_timer_ships_what_built_up()
    {
        var shipper = new RecordingShipper();
        using var log = Open(shipper, FsyncPolicy.Interval, intervalMs: 10);
        for (var i = 0; i < 5; i++)
            log.Append(Request("buffered"));

        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (log.EgressLsn < 5 && DateTime.UtcNow < deadline)
            await Task.Delay(10, TestContext.Current.CancellationToken);

        Assert.Equal(5UL, log.EgressLsn);
        Assert.Equal(Range(1, 5), shipper.Lsns());
    }

    [Fact]
    public void A_failed_shipment_fails_its_commits_with_an_unknown_outcome_and_poisons_the_log()
    {
        var shipper = new RecordingShipper();
        using var log = Open(shipper);
        Commit(log, 2);
        shipper.Fail = new ShardStorageUnavailableException("the storage is gone");

        var record = log.Append(Request("lost"));
        var failure = Assert.Throws<CommitOutcomeUnknownException>(() => log.WaitDurable(record.Lsn));

        Assert.IsType<ShardStorageUnavailableException>(failure.InnerException);
        Assert.IsType<ShardStorageUnavailableException>(log.Failure);
        Assert.Equal(2UL, log.DurableLsn);
        shipper.Fail = null;
        Assert.Throws<InvalidOperationException>(() => log.Append(Request("after")));
        Assert.Equal(Range(1, 2), shipper.Lsns()); // Nothing more is ever shipped.
    }

    [Fact]
    public void A_fenced_log_refuses_further_commits_as_retryable()
    {
        var shipper = new RecordingShipper { Fail = new ShardStorageFencedException("another owner") };
        using var log = Open(shipper);
        var record = log.Append(Request("fenced"));
        Assert.Throws<CommitOutcomeUnknownException>(() => log.WaitDurable(record.Lsn));

        Assert.Throws<TransientRejectionException>(() => log.Append(Request("after")));
    }

    [Fact]
    public void A_failed_interval_shipment_poisons_the_log_rather_than_throwing_on_the_timer()
    {
        var shipper = new RecordingShipper { Fail = new ShardStorageUnavailableException("gone") };
        using var log = Open(shipper, FsyncPolicy.Interval, intervalMs: 5);
        log.Append(Request("buffered"));

        Assert.True(SpinWait.SpinUntil(() => log.Failure is not null, TimeSpan.FromSeconds(30)));
        Assert.Throws<InvalidOperationException>(() => log.Append(Request("after")));
    }

    [Fact]
    public void Closing_ships_the_tail()
    {
        var shipper = new RecordingShipper();
        using (var log = Open(shipper, FsyncPolicy.Interval, intervalMs: 60_000))
        {
            for (var i = 0; i < 3; i++)
                log.Append(Request("buffered"));
            Assert.Equal(0, shipper.Ships);
        }

        Assert.Equal(Range(1, 3), shipper.Lsns());
    }

    [Theory]
    [InlineData(FsyncPolicy.OsBuffered, true)]
    [InlineData(FsyncPolicy.OnCommit, false)]
    public void A_shipped_log_refuses_settings_that_have_no_meaning_over_storage(FsyncPolicy policy, bool groupCommit)
    {
        var refused = Assert.Throws<InvalidOperationException>(() => Open(new RecordingShipper(), policy, groupCommit));
        Assert.Contains("CommitLog:", refused.Message);

        using var log = Open(new RecordingShipper());
        Assert.Throws<InvalidOperationException>(() => log.ApplyDurabilityPolicy(policy, groupCommit));
    }

    [Fact]
    public void A_live_policy_change_ships_everything_appended_under_the_old_one_first()
    {
        var shipper = new RecordingShipper();
        using var log = Open(shipper, FsyncPolicy.Interval, intervalMs: 60_000);
        log.Append(Request("buffered"));

        log.ApplyDurabilityPolicy(FsyncPolicy.OnCommit, groupCommit: true);

        Assert.Equal(Range(1, 1), shipper.Lsns());
        Assert.Equal(1UL, log.DurableLsn);
    }

    /// <summary>Keeps every byte shipped, in order, as a storage driver would.</summary>
    private sealed class RecordingShipper : IShardLogShipper
    {
        private readonly MemoryStream _shipped = new();

        public int Ships { get; private set; }

        public ulong? TruncatedAt { get; private set; }

        public Exception? Fail { get; set; }

        public Action? BeforeShip { get; set; }

        public void Pace()
        {
        }

        public void Ship(SafeFileHandle file, long from, long to, ulong lastLsn)
        {
            BeforeShip?.Invoke();
            if (Fail is { } failure)
                throw failure;
            var bytes = new byte[to - from];
            var read = 0;
            while (read < bytes.Length)
                read += RandomAccess.Read(file, bytes.AsSpan(read), from + read);
            lock (_shipped)
                _shipped.Write(bytes);
            Ships++;
            Assert.Equal(lastLsn, Lsns()[^1]);
        }

        public void Truncate(ulong baseLsn) => TruncatedAt = baseLsn;

        /// <summary>The LSN of every record shipped, failing on anything that is not whole frames.</summary>
        public ulong[] Lsns()
        {
            byte[] bytes;
            lock (_shipped)
                bytes = _shipped.ToArray();
            var lsns = new List<ulong>();
            var position = 0;
            while (position < bytes.Length)
            {
                var length = (int)BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(position));
                var crc = BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(position + 4));
                var payload = bytes.AsSpan(position + 8, length);
                Assert.Equal(crc, Crc32.Compute(payload));
                lsns.Add(BinaryPrimitives.ReadUInt64LittleEndian(payload[2..]));
                position += 8 + length;
            }

            return [.. lsns];
        }
    }
}
