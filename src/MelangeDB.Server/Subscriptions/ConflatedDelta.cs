using MelangeDB.Protocol;

namespace MelangeDB.Server;

/// <summary>
/// A connection's newest queued delta while it can still absorb later commits: the merge state of
/// conflation (road-to-0.6 phase 37, docs/road-to-0.6/plan-phase-37.md).
/// <para>
/// It starts as one commit's frame, untouched, shared encoded ops included. A later commit whose
/// frame carries only conflated subscriptions' ops merges into it while the connection's send loop
/// has not taken it: a subscription the entry already holds has its ops composed per row key, and
/// any other subscription's update is added as it came. The entry's LSN becomes the newest
/// merged commit's, and because only the queue's tail is ever open, the entry holds every commit
/// for this connection between its first and its last, so each row in it shows its state as of
/// that LSN.
/// </para>
/// <para>
/// Composition follows the client cache: the first op on a key says whether the client held the
/// row before the entry (an update or delete: yes; an insert: no), the last says whether and how it
/// holds it after. Absent then present is an insert of the last row, present then present an
/// update to it, present then absent a delete, absent then absent nothing. Every insert and update
/// carries the whole visible row, so the last op's row is the row's state.
/// </para>
/// <para>
/// <see cref="Length"/> is always exactly what <see cref="Take"/>'s frame encodes to: the
/// backpressure ledger is credited with it under the write lock and debited by it on the send loop,
/// so it is maintained op by op rather than by walking the frame on every merge.
/// </para>
/// </summary>
internal sealed class ConflatedDelta
{
    private readonly Lock _gate = new();
    private readonly int _channel;
    private TransactionUpdateFrame _frame;
    private List<Slot>? _slots;
    private Dictionary<uint, Slot>? _bySubscription;
    private ulong _lsn;
    private bool _taken;

    public ConflatedDelta(TransactionUpdateFrame frame, int length)
    {
        _frame = frame;
        _channel = frame.Channel;
        _lsn = frame.Lsn;
        Length = length;
    }

    /// <summary>The exact encoded length of the frame <see cref="Take"/> would build now.</summary>
    public int Length { get; private set; }

    /// <summary>The LSN of the newest commit merged in.</summary>
    public ulong Lsn
    {
        get
        {
            lock (_gate)
            {
                return _lsn;
            }
        }
    }

    /// <summary>
    /// Whether <paramref name="frame"/> may merge into an entry at all: a committed frame (not a
    /// re-scope's LSN-0 diff) whose every update is a conflated subscription's.
    /// </summary>
    public static bool IsMergeable(TransactionUpdateFrame frame)
    {
        if (frame.Lsn == 0 || frame.Updates.Count == 0)
            return false;
        foreach (var update in frame.Updates)
        {
            if (!update.Conflated)
                return false;
        }

        return true;
    }

    /// <summary>
    /// Merges <paramref name="frame"/> (which <see cref="IsMergeable"/> accepted) into this entry,
    /// unless the send loop already took it. <paramref name="lengthChange"/> is how much
    /// <see cref="Length"/> moved, for the ledger; <paramref name="composedAway"/> receives, per
    /// subscription id, how many ops composition removed.
    /// </summary>
    public bool TryMerge(TransactionUpdateFrame frame, out int lengthChange, Action<uint, int>? composedAway = null)
    {
        lock (_gate)
        {
            lengthChange = 0;
            if (_taken)
                return false;

            if (_slots is null)
            {
                _slots = new List<Slot>(_frame.Updates.Count + frame.Updates.Count);
                _bySubscription = new Dictionary<uint, Slot>(_frame.Updates.Count + frame.Updates.Count);
                foreach (var update in _frame.Updates)
                    AddVerbatim(update);
            }

            foreach (var update in frame.Updates)
            {
                if (!_bySubscription!.TryGetValue(update.SubscriptionId, out var slot))
                {
                    AddVerbatim(update);
                    continue;
                }

                slot.Compose ??= ComposedOps.From(slot.Verbatim!);
                slot.Verbatim = null;
                var before = slot.Compose.Count;
                foreach (var op in update.Ops)
                    slot.Compose.Fold(op);
                var away = before + update.Ops.Count - slot.Compose.Count;
                if (away > 0)
                    composedAway?.Invoke(update.SubscriptionId, away);
            }

            _lsn = frame.Lsn;
            var length = MeasureLocked();
            lengthChange = length - Length;
            Length = length;
            return true;
        }
    }

    /// <summary>
    /// Closes the entry for the send loop: nothing merges into it afterwards. Returns the frame to
    /// send and the length the ledger was credited with.
    /// </summary>
    public (TransactionUpdateFrame Frame, int Length) Take()
    {
        lock (_gate)
        {
            _taken = true;
            if (_slots is null)
                return (_frame, Length);

            var updates = new List<SubscriptionUpdate>(_slots.Count);
            foreach (var slot in _slots)
            {
                if (slot.Verbatim is { } verbatim)
                    updates.Add(verbatim);
                else if (slot.Compose!.Count > 0)
                    updates.Add(new SubscriptionUpdate(slot.SubscriptionId, slot.Compose.Build()) { Conflated = true });
            }

            _frame = new TransactionUpdateFrame(_lsn, updates) { Channel = _channel };
            _slots = null;
            _bySubscription = null;
            return (_frame, Length);
        }
    }

    private void AddVerbatim(SubscriptionUpdate update)
    {
        var slot = new Slot(update.SubscriptionId) { Verbatim = update, VerbatimLength = MessagePackFrameSerializer.MeasureUpdate(update) };
        _slots!.Add(slot);
        _bySubscription![update.SubscriptionId] = slot;
    }

    private int MeasureLocked()
    {
        var updates = 0;
        var body = 0;
        foreach (var slot in _slots!)
        {
            if (slot.Verbatim is not null)
            {
                updates++;
                body += slot.VerbatimLength;
            }
            else if (slot.Compose!.Count > 0)
            {
                updates++;
                body += MessagePackFrameSerializer.MeasureUpdateHeader(slot.SubscriptionId, slot.Compose.Count) + slot.Compose.OpBytes;
            }
        }

        return MessagePackFrameSerializer.MeasureTransactionHeader(_lsn, _channel, updates) + body;
    }

    /// <summary>One subscription's place in the entry: its update as it came, until a second one composes it.</summary>
    private sealed class Slot(uint subscriptionId)
    {
        public uint SubscriptionId { get; } = subscriptionId;

        public SubscriptionUpdate? Verbatim { get; set; }

        public int VerbatimLength { get; init; }

        public ComposedOps? Compose { get; set; }
    }

    /// <summary>One subscription's ops composed per key, in first-appearance order, with their encoded length.</summary>
    private sealed class ComposedOps
    {
        private readonly List<KeyState> _keys = [];
        private readonly Dictionary<byte[], KeyState> _byKey = new(KeyComparer.Instance);

        /// <summary>How many ops <see cref="Build"/> emits now.</summary>
        public int Count { get; private set; }

        /// <summary>The encoded length of those ops.</summary>
        public int OpBytes { get; private set; }

        public static ComposedOps From(SubscriptionUpdate update)
        {
            var composed = new ComposedOps();
            foreach (var op in update.Ops)
                composed.Fold(op);
            return composed;
        }

        public void Fold(in WireRowOp op)
        {
            if (_byKey.TryGetValue(op.Key, out var state))
            {
                if (state.Emitted is not null)
                {
                    Count--;
                    OpBytes -= state.EmittedBytes;
                }
            }
            else
            {
                state = new KeyState(op.Key, presentBefore: op.Kind != RowOpKind.Insert);
                _byKey[op.Key] = state;
                _keys.Add(state);
            }

            state.Emitted = Emit(state.PresentBefore, op);
            if (state.Emitted is { } emitted)
            {
                state.EmittedBytes = MessagePackFrameSerializer.MeasureOp(emitted);
                Count++;
                OpBytes += state.EmittedBytes;
            }
            else
            {
                state.EmittedBytes = 0;
            }
        }

        public List<WireRowOp> Build()
        {
            var ops = new List<WireRowOp>(Count);
            foreach (var state in _keys)
            {
                if (state.Emitted is { } emitted)
                    ops.Add(emitted);
            }

            return ops;
        }

        /// <summary>The one op that takes a client from the state before the entry to the state after <paramref name="last"/>.</summary>
        private static WireRowOp? Emit(bool presentBefore, in WireRowOp last)
        {
            var presentAfter = last.Kind != RowOpKind.Delete;
            return (presentBefore, presentAfter) switch
            {
                (false, true) => last with { Kind = RowOpKind.Insert },
                (true, true) => last with { Kind = RowOpKind.Update },
                (true, false) => new WireRowOp(RowOpKind.Delete, last.Key, default, default),
                _ => null,
            };
        }
    }

    private sealed class KeyState(byte[] key, bool presentBefore)
    {
        public byte[] Key { get; } = key;

        public bool PresentBefore { get; } = presentBefore;

        public WireRowOp? Emitted { get; set; }

        public int EmittedBytes { get; set; }
    }

    /// <summary>Encoded primary keys compared as bytes (C5.1): equal bytes are the same row.</summary>
    private sealed class KeyComparer : IEqualityComparer<byte[]>
    {
        public static readonly KeyComparer Instance = new();

        public bool Equals(byte[]? x, byte[]? y) =>
            ReferenceEquals(x, y) || (x is not null && y is not null && x.AsSpan().SequenceEqual(y));

        public int GetHashCode(byte[] obj)
        {
            var hash = new HashCode();
            hash.AddBytes(obj);
            return hash.ToHashCode();
        }
    }
}
