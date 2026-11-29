using System.Buffers.Binary;
using MelangeDB.Client;
using MelangeDB.Protocol;
using MelangeDB.Server;
using Xunit;

namespace MelangeDB.Transport.Tests;

/// <summary>
/// Conflation (road-to-0.6 phase 37, docs/road-to-0.6/plan-phase-37.md): for a table declared
/// <c>Conflate = true</c>, a subscriber's pending updates to one row merge before they are sent.
/// Every test holds the viewer's delta lane (<see cref="DeltaLaneHold"/>) while the commits land, so
/// they wait in its queue exactly as they would behind a slow socket, and then releases it: what
/// the send window would merge is then deterministic. <see cref="Mover"/> conflates;
/// <see cref="Chunk"/> does not.
/// </summary>
public class ConflationTests
{
    private const string Viewer = "conflation-viewer";
    private const string MoverQuery = "SELECT * FROM Mover WHERE Zone = :z";

    private static readonly Identity ViewerIdentity = TestTokens.IdentityOf(Viewer);
    private static readonly Identity Writer = TestTokens.IdentityOf("conflation-writer");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static Dictionary<string, object?> Zone(int zone) => new() { ["z"] = (long)zone };

    private static ulong Put(TransportTestHost host, long id, int x, Identity? caller = null) =>
        host.Reducers.Call("PutMover", caller ?? Writer, [id, 1, x]);

    private static ulong Delete(TransportTestHost host, long id, Identity? caller = null) =>
        host.Reducers.Call("DeleteMover", caller ?? Writer, [id]);

    private static int XOf(in WireRowOp op) => BinaryPrimitives.ReadInt32LittleEndian(op.Row.Span[12..]);

    private static long IdOf(in WireRowOp op) => (long)(BinaryPrimitives.ReadUInt64BigEndian(op.Key) ^ 0x8000_0000_0000_0000UL);

    private static async Task<RawSocketClient> SubscribeAsync(TransportTestHost host, string subject, params (uint Id, string Query, Dictionary<string, object?>? Parameters)[] subscriptions)
    {
        var raw = new RawSocketClient();
        await raw.ConnectAsync(host.WsUri, Ct, token: TestTokens.For(subject));
        foreach (var (id, query, parameters) in subscriptions)
        {
            await raw.SendAsync(new SubscribeFrame(id, query, parameters) { Channel = MelangeChannels.Data }, Ct);
            await raw.ReceiveUntilAsync<SubscriptionAppliedFrame>(Ct, f => f.SubscriptionId == id && f.IsLast);
        }

        return raw;
    }

    /// <summary>Receives delta frames until one at <paramref name="lsn"/>, returning every delta frame on the way.</summary>
    private static async Task<List<TransactionUpdateFrame>> DeltasThroughAsync(RawSocketClient raw, ulong lsn)
    {
        var frames = new List<TransactionUpdateFrame>();
        while (true)
        {
            var frame = await raw.ReceiveUntilAsync<TransactionUpdateFrame>(Ct);
            frames.Add(frame);
            if (frame.Lsn >= lsn)
                return frames;
        }
    }

    [Fact]
    public async Task Ops_on_one_row_compose_the_way_a_client_cache_composes_them()
    {
        await using var host = await TransportTestHost.StartAsync();
        Put(host, 1, 10); // updated, then updated
        Put(host, 2, 20); // updated, then deleted
        Put(host, 5, 50); // deleted, then inserted
        await using var raw = await SubscribeAsync(host, Viewer, (1, MoverQuery, Zone(1)));

        ulong last;
        using (DeltaLaneHold.Hold(ViewerIdentity))
        {
            Put(host, 1, 11);
            Put(host, 2, 21);
            Put(host, 3, 30); // inserted, then updated
            Put(host, 4, 40); // inserted, then deleted
            Delete(host, 5);
            Put(host, 1, 12);
            Delete(host, 2);
            Put(host, 3, 31);
            Delete(host, 4);
            last = Put(host, 5, 51);
        }

        var frame = Assert.Single(await DeltasThroughAsync(raw, last));
        Assert.Equal(last, frame.Lsn);
        var ops = Assert.Single(frame.Updates).Ops;

        // First-appearance order: 1, 2, 3, 5 (4 composed to nothing).
        Assert.Equal([1L, 2L, 3L, 5L], ops.Select(op => IdOf(op)));
        Assert.Equal(RowOpKind.Update, ops[0].Kind);   // update + update = the last update
        Assert.Equal(12, XOf(ops[0]));
        Assert.Equal(RowOpKind.Delete, ops[1].Kind);   // update + delete = delete
        Assert.True(ops[1].Row.IsEmpty);
        Assert.Equal(RowOpKind.Insert, ops[2].Kind);   // insert + update = insert of the last row
        Assert.Equal(31, XOf(ops[2]));
        Assert.Equal(RowOpKind.Update, ops[3].Kind);   // delete + insert = update to the new row
        Assert.Equal(51, XOf(ops[3]));
    }

    [Fact]
    public async Task Insert_then_delete_composes_to_nothing_and_the_frame_still_carries_its_lsn()
    {
        await using var host = await TransportTestHost.StartAsync();
        await using var raw = await SubscribeAsync(host, Viewer, (1, MoverQuery, Zone(1)));

        ulong last;
        using (DeltaLaneHold.Hold(ViewerIdentity))
        {
            Put(host, 7, 70);
            last = Delete(host, 7);
        }

        var frame = Assert.Single(await DeltasThroughAsync(raw, last));
        Assert.Equal(last, frame.Lsn);
        Assert.Empty(frame.Updates);
    }

    [Fact]
    public async Task Every_row_in_a_merged_frame_shows_its_state_as_of_the_frame_lsn()
    {
        await using var host = await TransportTestHost.StartAsync();
        await using var raw = await SubscribeAsync(host, Viewer, (1, MoverQuery, Zone(1)));

        var committed = new List<ulong>();
        using (DeltaLaneHold.Hold(ViewerIdentity))
        {
            for (var step = 0; step < 20; step++)
                committed.Add(Put(host, step % 4, step));
        }

        var frame = Assert.Single(await DeltasThroughAsync(raw, committed[^1]));
        Assert.Equal(committed[^1], frame.Lsn);

        // As of the frame's LSN, row r holds the last x written to it: 16 + r.
        var ops = Assert.Single(frame.Updates).Ops;
        Assert.Equal(4, ops.Count);
        foreach (var op in ops)
        {
            Assert.Equal(RowOpKind.Insert, op.Kind);
            Assert.Equal(16 + (int)IdOf(op), XOf(op));
            Assert.True(host.Engine.CommittedView.Find<Mover>(IdOf(op)) is { } row && row.X == XOf(op));
        }
    }

    [Fact]
    public async Task A_callers_own_commits_are_never_merged()
    {
        await using var host = await TransportTestHost.StartAsync();
        Put(host, 1, 10);
        await using var raw = await SubscribeAsync(host, Viewer, (1, MoverQuery, Zone(1)));

        ulong other, own1, own2, after;
        using (DeltaLaneHold.Hold(ViewerIdentity))
        {
            other = Put(host, 1, 11);                       // someone else's: opens an entry
            own1 = Put(host, 1, 12, caller: ViewerIdentity); // the viewer's own: closes it, goes alone
            own2 = Delete(host, 1, caller: ViewerIdentity);  // own again: not composed with own1
            after = Put(host, 1, 13);                       // someone else's: a new entry
        }

        var frames = await DeltasThroughAsync(raw, after);
        Assert.Equal([other, own1, own2, after], frames.Select(static f => f.Lsn));
        var ownUpdate = Assert.Single(Assert.Single(frames[1].Updates).Ops);
        Assert.Equal(RowOpKind.Update, ownUpdate.Kind);
        Assert.Equal(12, XOf(ownUpdate));
        Assert.Equal(RowOpKind.Delete, Assert.Single(Assert.Single(frames[2].Updates).Ops).Kind);
        Assert.Equal(RowOpKind.Insert, Assert.Single(Assert.Single(frames[3].Updates).Ops).Kind);
    }

    [Fact]
    public async Task A_table_that_does_not_conflate_keeps_one_frame_per_commit()
    {
        await using var host = await TransportTestHost.StartAsync();
        await using var raw = await SubscribeAsync(host, Viewer, (1, "SELECT * FROM Chunk", null), (2, MoverQuery, Zone(1)));

        var lsns = new List<ulong>();
        using (DeltaLaneHold.Hold(ViewerIdentity))
        {
            lsns.Add(host.Reducers.Call("SetChunk", Writer, [1L, 1L, new byte[] { 1 }]));
            lsns.Add(host.Reducers.Call("SetChunk", Writer, [1L, 1L, new byte[] { 2 }]));
            lsns.Add(Put(host, 1, 1));                                                     // opens an entry
            lsns.Add(Put(host, 1, 2));                                                     // merges into it
            lsns.Add(host.Reducers.Call("PutMoverAndChunk", Writer, [1L, 1, 3, 1L]));      // touches Chunk: closes it, goes alone
            lsns.Add(host.Reducers.Call("SetChunk", Writer, [1L, 1L, new byte[] { 4 }]));
        }

        var frames = await DeltasThroughAsync(raw, lsns[^1]);
        Assert.Equal([lsns[0], lsns[1], lsns[3], lsns[4], lsns[5]], frames.Select(static f => f.Lsn));

        // The Chunk frames are exactly what an unconflated build sends: one op each, at their commit.
        foreach (var index in (int[])[0, 1, 4])
        {
            var update = Assert.Single(frames[index].Updates);
            Assert.Equal(1u, update.SubscriptionId);
            Assert.Single(update.Ops);
        }

        // The mixed commit carries both subscriptions' ops for that commit only.
        Assert.Equal([1u, 2u], frames[3].Updates.Select(static u => u.SubscriptionId).Order());
        Assert.Equal(3, XOf(Assert.Single(frames[3].Updates.Single(static u => u.SubscriptionId == 2).Ops)));
    }

    [Fact]
    public async Task A_change_to_the_subscription_set_closes_the_entry_so_registrations_never_compose()
    {
        await using var host = await TransportTestHost.StartAsync();
        Put(host, 1, 10);
        await using var raw = await SubscribeAsync(host, Viewer, (1, MoverQuery, Zone(1)));

        ulong before, after;
        SubscriptionAppliedFrame reapplied;
        using (DeltaLaneHold.Hold(ViewerIdentity))
        {
            before = Put(host, 1, 11);

            // Unsubscribe and subscribe again under the same id: a new registration, a new anchor.
            await raw.SendAsync(new UnsubscribeFrame(1) { Channel = MelangeChannels.Data }, Ct);
            await raw.ReceiveUntilAsync<UnsubscribedFrame>(Ct);
            await raw.SendAsync(new SubscribeFrame(1, MoverQuery, Zone(1)) { Channel = MelangeChannels.Data }, Ct);
            reapplied = await raw.ReceiveUntilAsync<SubscriptionAppliedFrame>(Ct, static f => f.IsLast);
            after = Delete(host, 1);
        }

        // The old registration's op stays in its own frame below the new anchor, where a client
        // drops it; merged, it would ride the new frame's LSN above the anchor and be applied.
        var frames = await DeltasThroughAsync(raw, after);
        Assert.Equal([before, after], frames.Select(static f => f.Lsn));
        Assert.True(frames[0].Lsn <= reapplied.AnchorLsn);
        Assert.True(frames[1].Lsn > reapplied.AnchorLsn);
        Assert.Equal(RowOpKind.Delete, Assert.Single(Assert.Single(frames[1].Updates).Ops).Kind);
    }

    [Fact]
    public async Task A_rescope_closes_the_entry_and_its_diff_goes_out_between()
    {
        await using var host = await TransportTestHost.StartAsync();
        Put(host, 1, 10);
        await using var raw = await SubscribeAsync(host, Viewer, (1, MoverQuery, Zone(1)));

        ulong before, after;
        using (DeltaLaneHold.Hold(ViewerIdentity))
        {
            before = Put(host, 1, 11);
            await raw.SendAsync(new SubscribeFrame(1, MoverQuery, Zone(2)) { Channel = MelangeChannels.Data }, Ct);

            // Frames are handled in order, so the pong says the rescope ran (its diff is held).
            await raw.SendAsync(new PingFrame(37), Ct);
            await raw.ReceiveUntilAsync<PongFrame>(Ct, static p => p.Id == 37);
            after = host.Reducers.Call("PutMover", Writer, [9L, 2, 90]);
        }

        var frames = new List<TransactionUpdateFrame>();
        while (frames.Count == 0 || frames[^1].Lsn < after)
            frames.Add(await raw.ReceiveUntilAsync<TransactionUpdateFrame>(Ct));

        // The pre-rescope update, then the LSN-0 diff (row 1 leaves zone 1's scope, row 9 is in
        // zone 2), then the post-rescope commits merged on their own.
        Assert.Equal(before, frames[0].Lsn);
        Assert.Equal(0ul, frames[1].Lsn);
        Assert.Equal(after, frames[^1].Lsn);
        Assert.Equal(3, frames.Count);
    }

    [Fact]
    public async Task A_client_behind_on_a_conflated_table_stays_under_the_buffer_bound()
    {
        // 300 updates of one row: 300 frames unconflated, well past a 4 KiB bound.
        var settings = new Dictionary<string, string?> { ["MelangeDb:Subscriptions:MaxBufferedBytes"] = "4096" };
        await using var host = await TransportTestHost.StartAsync(settings);
        Put(host, 1, 0);
        await using var raw = await SubscribeAsync(host, Viewer, (1, MoverQuery, Zone(1)));

        ulong last = 0;
        using (DeltaLaneHold.Hold(ViewerIdentity))
        {
            for (var x = 1; x <= 300; x++)
                last = Put(host, 1, x);
        }

        // One frame, no overflow_resync anywhere before it.
        var next = await raw.ReceiveAsync(Ct);
        while (next is PingFrame)
            next = await raw.ReceiveAsync(Ct);
        var frame = Assert.IsType<TransactionUpdateFrame>(next);
        Assert.Equal(last, frame.Lsn);
        Assert.Equal(300, XOf(Assert.Single(Assert.Single(frame.Updates).Ops)));
    }

    [Fact]
    public async Task Drop_and_resync_with_an_open_entry_still_converges()
    {
        var settings = new Dictionary<string, string?> { ["MelangeDb:Subscriptions:MaxBufferedBytes"] = "4096" };
        await using var host = await TransportTestHost.StartAsync(settings);
        await using var client = host.CreateClient(options => options.Token = TestTokens.For(Viewer));
        await client.ConnectAsync(Ct);
        var errors = new List<string>();
        client.OnError += error => errors.Add(error.Code);
        var subscription = await client.SubscribeAsync(MoverQuery, Zone(1), Ct);

        using (DeltaLaneHold.Hold(ViewerIdentity))
        {
            // Distinct rows do not compose: the open entry grows past the bound and the drop
            // discards it with the queue.
            for (var id = 0; id < 400; id++)
                Put(host, id, id);
            await TransportTestHost.WaitUntilAsync(() => errors.Contains(MelangeErrorCodes.OverflowResync), "the overflow_resync");
        }

        // The client re-subscribed by itself; its fresh set, and the merged deltas after it, end
        // where the server is.
        var last = Put(host, 399, -1);
        await TransportTestHost.WaitUntilAsync(
            () => subscription.Count == 400 && subscription.Rows.Any(r => (long)r.Columns["Id"]! == 399 && (int)r.Columns["X"]! == -1),
            "the re-established subscription to converge");
        Assert.True(client.LastAckedLsn >= last);
        Assert.Equal(0, subscription.Inconsistencies);
    }

    [Fact]
    public async Task The_client_cache_after_a_merged_frame_equals_the_server_with_no_inconsistency()
    {
        await using var host = await TransportTestHost.StartAsync();
        for (var id = 0; id < 5; id++)
            Put(host, id, id);
        await using var client = host.CreateClient(options => options.Token = TestTokens.For(Viewer));
        await client.ConnectAsync(Ct);
        var subscription = await client.SubscribeAsync(MoverQuery, Zone(1), Ct);
        var events = new List<string>();
        subscription.OnInsert += row => events.Add($"insert {row.Columns["Id"]}");
        subscription.OnUpdate += (_, row) => events.Add($"update {row.Columns["Id"]}");
        subscription.OnDelete += row => events.Add($"delete {row.Columns["Id"]}");

        ulong last;
        using (DeltaLaneHold.Hold(ViewerIdentity))
        {
            Put(host, 0, 100);
            Put(host, 0, 101);
            Delete(host, 1);
            Put(host, 9, 9);
            Put(host, 9, 99);
            Put(host, 8, 8);
            Delete(host, 8);
            Delete(host, 2);
            last = Put(host, 2, 222);
        }

        await TransportTestHost.WaitUntilAsync(() => client.LastAckedLsn >= last, "the merged frame");
        Assert.Equal(["update 0", "delete 1", "insert 9", "update 2"], events);
        Assert.Equal(0, subscription.Inconsistencies);
        var server = host.Engine.CommittedView.Scan<Mover>().OrderBy(static m => m.Id).Select(static m => (m.Id, m.X)).ToList();
        var cached = subscription.Rows.Select(static r => ((long)r.Columns["Id"]!, (int)r.Columns["X"]!)).OrderBy(static r => r.Item1).ToList();
        Assert.Equal(server, cached);
    }
}
