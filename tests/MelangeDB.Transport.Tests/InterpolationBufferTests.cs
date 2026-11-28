using MelangeDB.Client;
using MelangeDB.Testing;
using Xunit;

namespace MelangeDB.Transport.Tests;

/// <summary>
/// The client's interpolation buffer (road-to-0.6 phase 37): a delay line that answers with the two
/// states around render time and leaves the curve to the caller. On a manual clock, so every time
/// below is exact.
/// </summary>
public class InterpolationBufferTests
{
    private static readonly TimeSpan Delay = TimeSpan.FromMilliseconds(100);

    private static (InterpolationBuffer<int, int> Buffer, ManualClock Clock) Create(int maxStatesPerRow = 32)
    {
        var clock = new ManualClock();
        return (new InterpolationBuffer<int, int>(Delay, clock, maxStatesPerRow), clock);
    }

    private static TimeSpan Ms(double ms) => TimeSpan.FromMilliseconds(ms);

    private static void At(ManualClock clock, InterpolationBuffer<int, int> buffer, double ms)
    {
        var target = Ms(ms);
        if (target > buffer.Now)
            clock.Advance(target - buffer.Now);
    }

    [Fact]
    public void Render_time_runs_a_delay_behind_and_falls_between_two_states()
    {
        var (buffer, clock) = Create();
        buffer.Push(1, 10);
        At(clock, buffer, 50);
        buffer.Push(1, 20);
        At(clock, buffer, 100);
        buffer.Push(1, 30);

        // Now 175: render time 75, between the states at 50 and 100.
        At(clock, buffer, 175);
        Assert.True(buffer.TrySample(1, out var sample));
        Assert.Equal(Ms(75), sample.RenderTime);
        Assert.Equal((20, Ms(50)), (sample.From.Row, sample.From.At));
        Assert.Equal((30, Ms(100)), (sample.To.Row, sample.To.At));
        Assert.Equal(0.5, sample.Fraction, 6);
        Assert.False(sample.IsPastNewest);
    }

    [Fact]
    public void A_gap_longer_than_the_delay_answers_with_the_two_newest_states_and_a_fraction_past_one()
    {
        var (buffer, clock) = Create();
        buffer.Push(1, 10);
        At(clock, buffer, 50);
        buffer.Push(1, 20);

        // Now 200: render time 100, past the newest state (50) by one gap.
        At(clock, buffer, 200);
        Assert.True(buffer.TrySample(1, out var sample));
        Assert.Equal(10, sample.From.Row);
        Assert.Equal(20, sample.To.Row);
        Assert.True(sample.IsPastNewest);
        Assert.Equal(2.0, sample.Fraction, 6);
    }

    [Fact]
    public void One_state_is_both_ends_with_a_fraction_of_zero()
    {
        var (buffer, clock) = Create();
        buffer.Push(1, 10);
        At(clock, buffer, 500);
        Assert.True(buffer.TrySample(1, out var sample));
        Assert.Equal(sample.From, sample.To);
        Assert.Equal(0, sample.Fraction);
    }

    [Fact]
    public void A_row_younger_than_the_delay_is_not_shown_yet()
    {
        var (buffer, clock) = Create();
        At(clock, buffer, 1_000);
        buffer.Push(1, 10);
        At(clock, buffer, 1_099);
        Assert.False(buffer.TrySample(1, out _));
        At(clock, buffer, 1_100);
        Assert.True(buffer.TrySample(1, out var sample));
        Assert.Equal(10, sample.From.Row);
    }

    [Fact]
    public void A_deleted_row_is_shown_until_render_time_reaches_its_deletion_then_forgotten()
    {
        var (buffer, clock) = Create();
        buffer.Push(1, 10);
        At(clock, buffer, 50);
        buffer.Push(1, 20);
        At(clock, buffer, 80);
        buffer.Remove(1);

        // Render time 60: still shown, and with nothing newer present it holds the two newest.
        At(clock, buffer, 160);
        Assert.True(buffer.TrySample(1, out var before));
        Assert.Equal((10, 20), (before.From.Row, before.To.Row));

        // Render time 80: deleted.
        At(clock, buffer, 180);
        Assert.False(buffer.TrySample(1, out _));
        Assert.Equal(0, buffer.Count);
    }

    [Fact]
    public void A_row_deleted_and_inserted_again_is_absent_between()
    {
        var (buffer, clock) = Create();
        buffer.Push(1, 10);
        At(clock, buffer, 50);
        buffer.Remove(1);
        At(clock, buffer, 70);
        buffer.Push(1, 99);

        Assert.True(buffer.TrySample(1, Ms(40), out _));
        Assert.False(buffer.TrySample(1, Ms(60), out _));
        Assert.True(buffer.TrySample(1, Ms(80), out var after));
        Assert.Equal((99, 99), (after.From.Row, after.To.Row));
    }

    [Fact]
    public void States_no_later_sample_can_need_are_pruned_and_the_cap_bounds_the_rest()
    {
        var (buffer, clock) = Create();
        for (var step = 0; step < 50; step++)
        {
            At(clock, buffer, step * 10);
            buffer.Push(1, step);
        }

        // Render time 390: the states at 390 and 400 bracket it, and the one before (380) is kept
        // for a gap; everything older is gone.
        Assert.True(buffer.TrySample(1, out var sample));
        Assert.Equal((39, 40), (sample.From.Row, sample.To.Row));
        Assert.Equal(0, sample.Fraction);
        Assert.True(buffer.TrySample(1, Ms(385), out _));
        Assert.False(buffer.TrySample(1, Ms(375), out _));

        // Never sampled, a row still holds no more than the cap.
        var (unsampled, _) = Create(maxStatesPerRow: 4);
        for (var step = 0; step < 50; step++)
            unsampled.Push(2, step, Ms(10_000 + step));
        Assert.True(unsampled.TrySample(2, Ms(10_046), out var capped));
        Assert.Equal(46, capped.From.Row);
        Assert.False(unsampled.TrySample(2, Ms(10_045), out _));
    }

    [Fact]
    public void A_time_behind_the_newest_state_counts_as_the_newest()
    {
        var (buffer, _) = Create();
        buffer.Push(1, 10, Ms(100));
        buffer.Push(1, 20, Ms(50));
        Assert.True(buffer.TrySample(1, Ms(100), out var sample));
        Assert.Equal((10, 20), (sample.From.Row, sample.To.Row));
        Assert.Equal(sample.From.At, sample.To.At);
    }

    [Fact]
    public async Task Fed_from_a_typed_cache_it_records_every_state_the_cache_reaches()
    {
        await using var host = await TransportTestHost.StartAsync();
        host.Call("PutMover", 1L, 1, 10);
        await using var client = host.CreateClient();
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var conn = new MelangeDB.Types.MelangeConnection(client);
        Assert.True(conn.Db.Mover.Conflated);
        var clock = new ManualClock();
        var buffer = new InterpolationBuffer<long, MelangeDB.Types.Mover>(Delay, clock);
        using var feed = buffer.FeedFrom(conn.Db.Mover.Cache, static m => m.Id);
        await conn.Db.Mover.Zone.SubscribeAsync(1, TestContext.Current.CancellationToken);

        // The initial set's row arrives through the cache's insert.
        await TransportTestHost.WaitUntilAsync(() => buffer.Count == 1, "the initial row");
        clock.Advance(Ms(50));
        host.Call("PutMover", 1L, 1, 20);
        await TransportTestHost.WaitUntilAsync(() => buffer.TrySample(1, buffer.Now, out var s) && s.To.Row.X == 20, "the update");
        clock.Advance(Ms(75));

        // Render time 25 after the update: between the two states.
        Assert.True(buffer.TrySample(1, out var sample));
        Assert.Equal((10, 20), (sample.From.Row.X, sample.To.Row.X));

        host.Call("DeleteMover", 1L);
        await TransportTestHost.WaitUntilAsync(() => !buffer.TrySample(1, buffer.Now, out _), "the delete");
        feed.Dispose();
        host.Call("PutMover", 1L, 1, 30);
        await Task.Delay(200, TestContext.Current.CancellationToken);
        Assert.False(buffer.TrySample(1, buffer.Now + Delay, out _));
    }
}
