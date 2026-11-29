namespace MelangeDB.Client;

/// <summary>One state of a row in an <see cref="InterpolationBuffer{TKey, TRow}"/>: the row, and when it arrived.</summary>
/// <param name="Row">The row as it arrived.</param>
/// <param name="At">When it arrived, on the buffer's clock (<see cref="InterpolationBuffer{TKey, TRow}.Now"/>).</param>
public readonly record struct BufferedState<TRow>(TRow Row, TimeSpan At);

/// <summary>
/// The answer to "where is this row at my render time": the two states around it, and how far
/// render time is between them. The buffer does not interpolate. The curve, what to do across a gap,
/// and when to snap instead of blend are the caller's.
/// </summary>
/// <param name="From">The newest state at or before render time; or, past the newest state, the one before it.</param>
/// <param name="To">The next state after <paramref name="From"/>; the same state when the row has only one.</param>
/// <param name="RenderTime">Now minus the buffer's delay, unless the caller named another time.</param>
public readonly record struct InterpolationSample<TRow>(BufferedState<TRow> From, BufferedState<TRow> To, TimeSpan RenderTime)
{
    /// <summary>
    /// (render time − From.At) / (To.At − From.At), unclamped: in [0, 1) while render time is between
    /// the two states, above 1 when nothing newer than <see cref="To"/> has arrived for longer than
    /// the delay (extrapolate, hold, or snap: the caller decides), and 0 when there is one state.
    /// </summary>
    public double Fraction => To.At == From.At ? 0 : (RenderTime - From.At) / (To.At - From.At);

    /// <summary>Whether render time is past the newest state: a gap longer than the delay.</summary>
    public bool IsPastNewest => RenderTime > To.At;
}

/// <summary>
/// A delay line over row states (road-to-0.6 phase 37): each state a row reaches is recorded with
/// the time it arrived, and <see cref="TrySample(TKey, out InterpolationSample{TRow})"/> answers with
/// the two states around the render time, which is now minus <see cref="Delay"/>. Showing rows a
/// fixed delay behind the wire is what lets a game move them smoothly between updates that arrive
/// at uneven times, and conflation (a slow client receiving each row's newest state rather than
/// every intermediate one) makes those updates fewer and more uneven still.
/// <para>
/// Deliberately not an interpolator: it never blends values, so it knows nothing about which
/// columns are positions or how a genre wants motion to look. A row that appeared less than a delay
/// ago is not shown yet, and a deleted row is shown until render time reaches its deletion, so
/// appearances and removals stay in step with movement.
/// </para>
/// <para>
/// Feed it with <see cref="Push(TKey, TRow)"/> and <see cref="Remove(TKey)"/>, or attach it to a
/// typed cache or an untyped subscription with <c>FeedFrom</c>. Thread-safe: a cache raises its
/// events on the receive loop or in <c>FrameTick</c>, and the game samples on its own thread. Times
/// come from <see cref="TimeProvider"/>'s monotonic timestamp.
/// </para>
/// </summary>
public sealed class InterpolationBuffer<TKey, TRow>
    where TKey : notnull
{
    private readonly Lock _lock = new();
    private readonly Dictionary<TKey, List<State>> _rows;
    private readonly TimeProvider _time;
    private readonly long _started;
    private readonly int _maxStatesPerRow;

    /// <param name="delay">How far behind arrival rows are shown: a little more than the gap between updates you expect.</param>
    /// <param name="timeProvider">The clock; the system clock when null.</param>
    /// <param name="maxStatesPerRow">The most states kept per row, however rarely the buffer is sampled. At least 2.</param>
    /// <param name="comparer">Compares keys; the default comparer when null.</param>
    public InterpolationBuffer(TimeSpan delay, TimeProvider? timeProvider = null, int maxStatesPerRow = 32, IEqualityComparer<TKey>? comparer = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(delay, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxStatesPerRow, 2);
        Delay = delay;
        _time = timeProvider ?? TimeProvider.System;
        _started = _time.GetTimestamp();
        _maxStatesPerRow = maxStatesPerRow;
        _rows = new Dictionary<TKey, List<State>>(comparer);
    }

    /// <summary>How far behind arrival rows are shown.</summary>
    public TimeSpan Delay { get; }

    /// <summary>The buffer's clock: time since it was created.</summary>
    public TimeSpan Now => _time.GetElapsedTime(_started);

    /// <summary>The rows the buffer holds states for, deleted rows not yet past render time included.</summary>
    public int Count
    {
        get
        {
            lock (_lock)
            {
                return _rows.Count;
            }
        }
    }

    /// <summary>The keys the buffer holds states for.</summary>
    public IReadOnlyList<TKey> Keys
    {
        get
        {
            lock (_lock)
            {
                return [.. _rows.Keys];
            }
        }
    }

    /// <summary>Records <paramref name="row"/> as <paramref name="key"/>'s state from now.</summary>
    public void Push(TKey key, TRow row) => Push(key, row, Now);

    /// <summary>Records <paramref name="row"/> as <paramref name="key"/>'s state from <paramref name="at"/>; a time before the row's newest state counts as that state's.</summary>
    public void Push(TKey key, TRow row, TimeSpan at) => Record(key, new State(row, at, Present: true));

    /// <summary>Records that <paramref name="key"/>'s row is gone from now.</summary>
    public void Remove(TKey key) => Remove(key, Now);

    /// <summary>Records that <paramref name="key"/>'s row is gone from <paramref name="at"/>.</summary>
    public void Remove(TKey key, TimeSpan at)
    {
        lock (_lock)
        {
            if (_rows.ContainsKey(key))
                RecordLocked(key, new State(default!, at, Present: false));
        }
    }

    /// <summary>The two states around now minus <see cref="Delay"/>; false when the row is not shown at that time.</summary>
    public bool TrySample(TKey key, out InterpolationSample<TRow> sample) => TrySample(key, Now - Delay, out sample);

    /// <summary>
    /// The two states around <paramref name="renderTime"/>; false when the row has no state at or
    /// before it (it appeared later) or was deleted at or before it. States no sample at a later
    /// time can need are dropped.
    /// </summary>
    public bool TrySample(TKey key, TimeSpan renderTime, out InterpolationSample<TRow> sample)
    {
        lock (_lock)
        {
            sample = default;
            if (!_rows.TryGetValue(key, out var states))
                return false;
            Prune(key, states, renderTime);
            if (!_rows.ContainsKey(key))
                return false;

            var at = LastAtOrBefore(states, renderTime);
            if (at < 0 || !states[at].Present)
                return false;

            var from = states[at];
            if (at + 1 < states.Count && states[at + 1].Present)
            {
                sample = new InterpolationSample<TRow>(from.ToBuffered(), states[at + 1].ToBuffered(), renderTime);
                return true;
            }

            // Nothing newer has arrived (or the row is deleted ahead of render time): the two most
            // recent states, so the fraction says how far past the newest render time has run.
            sample = at > 0 && states[at - 1].Present
                ? new InterpolationSample<TRow>(states[at - 1].ToBuffered(), from.ToBuffered(), renderTime)
                : new InterpolationSample<TRow>(from.ToBuffered(), from.ToBuffered(), renderTime);
            return true;
        }
    }

    /// <summary>Forgets every row.</summary>
    public void Clear()
    {
        lock (_lock)
        {
            _rows.Clear();
        }
    }

    private void Record(TKey key, State state)
    {
        lock (_lock)
        {
            RecordLocked(key, state);
        }
    }

    private void RecordLocked(TKey key, State state)
    {
        if (!_rows.TryGetValue(key, out var states))
            _rows[key] = states = [];

        // Arrival order is the order of states; a time behind the newest is that time.
        if (states.Count > 0 && state.At < states[^1].At)
            state = state with { At = states[^1].At };
        states.Add(state);
        if (states.Count > _maxStatesPerRow)
            states.RemoveRange(0, states.Count - _maxStatesPerRow);
        Prune(key, states, Now - Delay);
    }

    /// <summary>
    /// Drops states older than the one before the newest at or before <paramref name="renderTime"/>:
    /// no sample at that time or later reads them. A row whose newest state is its deletion, already
    /// at or before render time, is forgotten.
    /// </summary>
    private void Prune(TKey key, List<State> states, TimeSpan renderTime)
    {
        var at = LastAtOrBefore(states, renderTime);
        if (at > 1)
            states.RemoveRange(0, at - 1);
        if (states.Count > 0 && !states[^1].Present && states[^1].At <= renderTime)
            _rows.Remove(key);
    }

    private static int LastAtOrBefore(List<State> states, TimeSpan time)
    {
        for (var i = states.Count - 1; i >= 0; i--)
        {
            if (states[i].At <= time)
                return i;
        }

        return -1;
    }

    private readonly record struct State(TRow Row, TimeSpan At, bool Present)
    {
        public BufferedState<TRow> ToBuffered() => new(Row, At);
    }
}

/// <summary>Attaches an <see cref="InterpolationBuffer{TKey, TRow}"/> to the rows a client already maintains.</summary>
public static class InterpolationBufferFeeds
{
    /// <summary>
    /// Feeds <paramref name="buffer"/> from a typed cache: every row it holds now, then each insert,
    /// update and delete as the cache raises it. Dispose the result to detach.
    /// </summary>
    public static IDisposable FeedFrom<TKey, TRow>(this InterpolationBuffer<TKey, TRow> buffer, ClientCache<TRow> cache, Func<TRow, TKey> keyOf)
        where TKey : notnull
        where TRow : struct
    {
        ArgumentNullException.ThrowIfNull(buffer);
        ArgumentNullException.ThrowIfNull(cache);
        ArgumentNullException.ThrowIfNull(keyOf);
        void Inserted(TRow row) => buffer.Push(keyOf(row), row);
        void Updated(TRow previous, TRow current) => buffer.Push(keyOf(current), current);
        void Deleted(TRow row) => buffer.Remove(keyOf(row));
        cache.OnInsert += Inserted;
        cache.OnUpdate += Updated;
        cache.OnDelete += Deleted;
        foreach (var row in cache.Rows)
            buffer.Push(keyOf(row), row);
        return new Detach(() =>
        {
            cache.OnInsert -= Inserted;
            cache.OnUpdate -= Updated;
            cache.OnDelete -= Deleted;
        });
    }

    /// <summary>
    /// Feeds <paramref name="buffer"/> from an untyped subscription: every row it holds now, then each
    /// insert, update and delete it raises. Dispose the result to detach.
    /// </summary>
    public static IDisposable FeedFrom<TKey>(this InterpolationBuffer<TKey, MelangeRow> buffer, MelangeSubscription subscription, Func<MelangeRow, TKey> keyOf)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(buffer);
        ArgumentNullException.ThrowIfNull(subscription);
        ArgumentNullException.ThrowIfNull(keyOf);
        void Inserted(MelangeRow row) => buffer.Push(keyOf(row), row);
        void Updated(MelangeRow previous, MelangeRow current) => buffer.Push(keyOf(current), current);
        void Deleted(MelangeRow row) => buffer.Remove(keyOf(row));
        subscription.OnInsert += Inserted;
        subscription.OnUpdate += Updated;
        subscription.OnDelete += Deleted;
        foreach (var row in subscription.Rows)
            buffer.Push(keyOf(row), row);
        return new Detach(() =>
        {
            subscription.OnInsert -= Inserted;
            subscription.OnUpdate -= Updated;
            subscription.OnDelete -= Deleted;
        });
    }

    private sealed class Detach(Action detach) : IDisposable
    {
        private Action? _detach = detach;

        public void Dispose() => Interlocked.Exchange(ref _detach, null)?.Invoke();
    }
}
