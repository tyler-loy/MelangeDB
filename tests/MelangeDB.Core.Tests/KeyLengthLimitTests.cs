using Xunit;

namespace MelangeDB.Core.Tests;

/// <summary>
/// The database's primary-key limit is the commit log's: an op's key length is a 16-bit field, so an
/// encoded key is at most 65,535 bytes on every engine (#307). Before phase 32 nothing checked it: a
/// longer key was written with its length truncated, and the record did not read back on replay.
/// The engine now refuses such a write before the append, as an ordinary error.
/// </summary>
public sealed class KeyLengthLimitTests
{
    private static readonly TableId Table = TableId.FromName("LongNamed");

    [Fact]
    public void A_key_at_the_commit_logs_limit_is_written_and_replays()
    {
        using var harness = new EngineHarness(tables: [typeof(LongNamed)]);
        var name = new string('n', LogRecordCodec.MaxKeyBytes);

        harness.Invoke("insert", ctx => ctx.Db.Insert(new LongNamed { Name = name, Version = 1 }));
        harness.Invoke("update", ctx => ctx.Db.Update(new LongNamed { Name = name, Version = 2 }));
        harness.Restart();

        Assert.Equal(1, harness.Engine.HotStore.Count(Table));
        harness.Invoke("verify", ctx => Assert.Equal(2, ctx.Db.Find<LongNamed>(name)!.Value.Version));
    }

    [Fact]
    public void A_key_past_the_commit_logs_limit_is_refused_before_the_log_and_the_database_carries_on()
    {
        using var harness = new EngineHarness(tables: [typeof(LongNamed)]);
        var name = new string('n', LogRecordCodec.MaxKeyBytes + 1);
        var head = harness.Engine.Log.HeadLsn;

        var refused = Assert.ThrowsAny<Exception>(() =>
            harness.Invoke("insert", ctx => ctx.Db.Insert(new LongNamed { Name = name, Version = 1 })));
        Assert.IsNotType<CommitOutcomeUnknownException>(refused);
        Assert.Contains("longer than the commit log records", Flatten(refused));
        Assert.Equal(head, harness.Engine.Log.HeadLsn);

        harness.Invoke("after", ctx => ctx.Db.Insert(new LongNamed { Name = "short", Version = 1 }));
        harness.Restart();
        Assert.Equal(1, harness.Engine.HotStore.Count(Table));
        harness.Invoke("again", ctx => ctx.Db.Insert(new LongNamed { Name = "short2", Version = 1 }));
    }

    /// <summary>The codec's own backstop: a key the guard missed throws before any byte is written, never truncates.</summary>
    [Fact]
    public void The_codec_refuses_a_key_it_cannot_record_rather_than_truncating_it()
    {
        var key = new RowKey(new byte[LogRecordCodec.MaxKeyBytes + 1]);
        var request = new CommitRequest(
            new Timestamp(1),
            Identity.Hash("codec"),
            "Insert",
            ReadOnlyMemory<byte>.Empty,
            [new RowOp(RowOpKind.Insert, Table, key, new byte[] { 1 })]);

        Assert.Throws<OverflowException>(() => LogRecordCodec.WritePayload(1UL, request, out _));

        var fits = new RowKey(new byte[LogRecordCodec.MaxKeyBytes]);
        var length = LogRecordCodec.WritePayload(1UL, request with { WriteSet = [new RowOp(RowOpKind.Insert, Table, fits, new byte[] { 1 })] }, out var buffer);
        var payload = buffer.AsSpan(0, length).ToArray();
        LogRecordCodec.Release(buffer);
        Assert.Equal(LogRecordCodec.MaxKeyBytes, LogRecordCodec.ReadPayload(payload, payload.Length + 8).WriteSet[0].Key.Length);
    }

    private static string Flatten(Exception exception) =>
        exception.InnerException is { } inner ? exception.Message + " | " + Flatten(inner) : exception.Message;
}
