using MelangeDB.Protocol;
using MelangeDB.Server;
using Xunit;

namespace MelangeDB.Transport.Tests;

/// <summary>
/// <see cref="ConflatedDelta"/> alone: the exact length the backpressure ledger is credited with,
/// the shared encoded ops it keeps where nothing merged, and the take that closes it.
/// </summary>
public class ConflatedDeltaTests
{
    private static readonly MessagePackFrameSerializer Serializer = new();

    private static byte[] Key(int id) => [(byte)id];

    private static WireRowOp Insert(int id, int size) => new(RowOpKind.Insert, Key(id), new byte[size], default);

    private static WireRowOp Update(int id, int size) => new(RowOpKind.Update, Key(id), new byte[size], default);

    private static WireRowOp Delete(int id) => new(RowOpKind.Delete, Key(id), default, default);

    private static TransactionUpdateFrame Frame(ulong lsn, params (uint Subscription, WireRowOp[] Ops)[] updates) =>
        new(lsn, [.. updates.Select(static u => new SubscriptionUpdate(u.Subscription, u.Ops) { Conflated = true })]) { Channel = MelangeChannels.Data };

    [Fact]
    public void The_length_is_always_exactly_what_the_taken_frame_encodes_to()
    {
        var first = Frame(10, (1, [Insert(1, 20), Update(2, 20)]));
        var entry = new ConflatedDelta(first, Serializer.Measure(first));
        var credited = entry.Length;

        // Cross every MessagePack width boundary on the way: op counts past 15 (array 16), row
        // bytes past 255 (bin 16), an LSN past 2^32.
        ulong lsn = 10;
        for (var step = 0; step < 40; step++)
        {
            var ops = new List<WireRowOp>();
            for (var id = 0; id < step % 20; id++)
                ops.Add(step % 3 == 0 ? Delete(id) : Update(id, 10 + (step * 7)));
            lsn = step == 39 ? 5_000_000_000UL : lsn + 1;
            Assert.True(entry.TryMerge(Frame(lsn, (1, [.. ops]), ((uint)(2 + (step % 3)), [Insert(step, 300)])), out var change));
            credited += change;
            Assert.Equal(credited, entry.Length);
        }

        var (frame, length) = entry.Take();
        Assert.Equal(credited, length);
        Assert.Equal(Serializer.Measure(frame), length);
        Assert.Equal(Serializer.Serialize(frame).Length, length);
        Assert.Equal(5_000_000_000UL, frame.Lsn);
    }

    [Fact]
    public void A_subscription_nothing_merged_into_keeps_its_shared_encoded_ops()
    {
        var shared = new SubscriptionUpdate(1, [Insert(1, 8)]) { Conflated = true, EncodedOps = MessagePackFrameSerializer.EncodeOps([Insert(1, 8)]) };
        var first = new TransactionUpdateFrame(5, [shared]) { Channel = MelangeChannels.Data };
        var entry = new ConflatedDelta(first, Serializer.Measure(first));

        // A different subscription merges in; subscription 1's update is untouched.
        Assert.True(entry.TryMerge(Frame(6, (2, [Insert(9, 8)])), out _));
        var (frame, length) = entry.Take();
        Assert.Same(shared, frame.Updates[0]);
        Assert.Equal(Serializer.Measure(frame), length);

        // Its bytes are what an unshared encode writes.
        var decoded = (TransactionUpdateFrame)Serializer.Deserialize(Serializer.Serialize(frame));
        Assert.Equal(6ul, decoded.Lsn);
        Assert.Equal([1u, 2u], decoded.Updates.Select(static u => u.SubscriptionId));
    }

    [Fact]
    public void An_entry_that_never_merged_is_sent_as_the_very_frame_it_was()
    {
        var first = Frame(3, (1, [Insert(1, 4)]));
        var entry = new ConflatedDelta(first, Serializer.Measure(first));
        var (frame, _) = entry.Take();
        Assert.Same(first, frame);
    }

    [Fact]
    public void Once_taken_nothing_merges()
    {
        var first = Frame(3, (1, [Insert(1, 4)]));
        var entry = new ConflatedDelta(first, Serializer.Measure(first));
        entry.Take();
        Assert.False(entry.TryMerge(Frame(4, (1, [Delete(1)])), out var change));
        Assert.Equal(0, change);
    }

    [Fact]
    public void Composition_reports_what_it_removed()
    {
        var first = Frame(1, (1, [Insert(1, 4), Update(2, 4)]));
        var entry = new ConflatedDelta(first, Serializer.Measure(first));
        var away = new Dictionary<uint, int>();
        entry.TryMerge(Frame(2, (1, [Delete(1), Update(2, 4), Insert(3, 4)])), out _, (id, rows) => away[id] = rows);

        // 2 + 3 ops in, 2 out: row 1 composed to nothing, row 2's updates to one, row 3 kept.
        Assert.Equal(3, away[1]);
        var ops = entry.Take().Frame.Updates.Single().Ops;
        Assert.Equal([(byte)2, (byte)3], ops.Select(static op => op.Key[0]));
    }

    [Fact]
    public void Only_committed_frames_of_conflated_updates_are_mergeable()
    {
        Assert.True(ConflatedDelta.IsMergeable(Frame(1, (1, [Insert(1, 1)]))));
        Assert.False(ConflatedDelta.IsMergeable(Frame(0, (1, [Insert(1, 1)]))), "a re-scope diff");
        Assert.False(ConflatedDelta.IsMergeable(new TransactionUpdateFrame(1, [new SubscriptionUpdate(1, [Insert(1, 1)])])), "a non-conflated table");
        Assert.False(ConflatedDelta.IsMergeable(new TransactionUpdateFrame(1,
            [new SubscriptionUpdate(1, [Insert(1, 1)]) { Conflated = true }, new SubscriptionUpdate(2, [Insert(1, 1)])])), "a mixed commit");
    }
}
