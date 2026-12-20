using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net.WebSockets;
using MelangeDB.Core;
using MelangeDB.Protocol;
using Microsoft.Extensions.Logging;

namespace MelangeDB.Server;

/// <summary>
/// One client socket: the versioned handshake, the frame read loop, the lane-based sender that
/// interleaves bulk initial sets with interactive traffic, the heartbeat, and the per-connection
/// subscription set. Every connection authenticates — by upgrade-request header, by connect
/// ticket, or by a token in Hello — and is bound to that one identity for its lifetime:
/// <c>Reauthenticate</c> refreshes the token but a different identity closes the connection,
/// because every delta already sent was filtered under the current identity's policies. Frames
/// from the client are processed strictly in order; outbound ordering is guaranteed only within a
/// channel, which is exactly what the protocol promises.
/// </summary>
internal sealed class MelangeSocketConnection : IDeltaSink
{
    private readonly WebSocket _socket;
    private readonly MelangeTransport _transport;
    private readonly string _httpProtocol;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;
    private readonly IMelangeSerializer _serializer;

    private readonly ConcurrentQueue<byte[]> _priority = new();
    private readonly ConcurrentQueue<PendingDelta> _delta = new();
    private readonly List<BulkStream> _bulk = [];
    private readonly SemaphoreSlim _sendSignal = new(0);
    private readonly CancellationTokenSource _closed = new();
    private readonly Dictionary<uint, ServerSubscription> _subscriptions = [];
    private readonly List<TransactionUpdateFrame> _resumeBuffer = [];

    private AuthResult? _session;
    private PolicyContext? _policyContext;
    private bool _slotReserved;
    private long _bufferedDeltaBytes;
    private bool _resumeBuffering;
    private ConflatedDelta? _openDelta; // Under the engine's write lock: the queue's tail while it may still merge (phase 37).
    private byte[]? _heldDelta; // Sender-loop only: a delta held back behind a fresh stream's first chunk.

    // Sender-loop only, under CommitLog:AsyncCommit: a delta taken from the lane and held at the
    // durability gate while the loop awaits its LSN (road-to-0.7 phase 41).
    private (TransactionUpdateFrame Frame, int Length)? _gatedDelta;
    private long _lastReceivedTicks;
    private uint _nextPingId;
    private volatile bool _pingSolicited; // A ping went out after the last inbound frame; only then may silence convict.
    private ITimer? _heartbeat;
    private bool _handshaken;
    private int _protocolVersion;
    private int _producerCallsInFlight;
    private bool _lifecycleConnected;
    private volatile bool _senderBusy;
    private int _terminated;

    public MelangeSocketConnection(
        WebSocket socket,
        MelangeTransport transport,
        string httpProtocol,
        AuthResult? preAuthenticated = null,
        bool slotReserved = false)
    {
        _socket = socket;
        _transport = transport;
        _httpProtocol = httpProtocol;
        _time = transport.Time;
        _logger = transport.Logger;
        _serializer = transport.Serializer;
        ConnectionId = ConnectionId.New();
        _session = preAuthenticated;
        _slotReserved = slotReserved;
        if (preAuthenticated is not null)
            _policyContext = new PolicyContext(preAuthenticated.Identity, preAuthenticated.IsGuest, transport.Engine.CommittedView);
        _lastReceivedTicks = _time.GetUtcNow().UtcTicks;
    }

    public ConnectionId ConnectionId { get; }

    /// <summary>The connection's identity — <see cref="Identity.None"/> until authenticated.</summary>
    public Identity Caller => _session?.Identity ?? Identity.None;

    public async Task RunAsync(CancellationToken requestAborted)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(requestAborted, _closed.Token, _transport.Stopping);
        var sender = Task.Run(() => SendLoopAsync(linked.Token), CancellationToken.None);
        StartHeartbeat();
        var protocolFault = false;
        try
        {
            await ReadLoopAsync(linked.Token).ConfigureAwait(false);
        }
        catch (MelangeProtocolException)
        {
            // Garbage on the wire ends the connection — but the explanatory error frame already
            // queued on the priority lane must reach the client first, or the failure is mute.
            protocolFault = true;
        }
        catch (Exception exception) when (exception is OperationCanceledException or WebSocketException)
        {
            // An aborted socket or a heartbeat kill; nothing left to say to anyone.
        }
        finally
        {
            if (protocolFault)
                await DrainPriorityLaneAsync().ConfigureAwait(false);
            _heartbeat?.Dispose();
            await _closed.CancelAsync().ConfigureAwait(false);
            UnregisterAllSubscriptions();

            // The session ended — by close frame, aborted socket, or heartbeat-detected drop
            // alike; ClientDisconnected pairs with the ClientConnected the handshake fired.
            if (_lifecycleConnected)
                _transport.FireClientDisconnected(Caller, ConnectionId, _session?.CapturedClaims);
            if (_slotReserved)
            {
                _transport.ReleaseConnectionSlot(Caller);
                _slotReserved = false;
            }

            _transport.OnConnectionClosed(this);
            try
            {
                await sender.ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is OperationCanceledException or WebSocketException or ObjectDisposedException)
            {
                // The sender tripped over the same dead socket the read loop did — an abort
                // mid-send (a gateway dropping a retired shard attachment, a heartbeat kill).
                // Nothing left to say to anyone, and letting it escape here would surface as an
                // unhandled-exception error in Kestrel's log for an ordinary teardown.
            }

            if (protocolFault && _socket.State == WebSocketState.Open)
            {
                try
                {
                    using var closeTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                    await _socket.CloseAsync(WebSocketCloseStatus.PolicyViolation, "protocol error", closeTimeout.Token).ConfigureAwait(false);
                }
                catch (Exception exception) when (exception is OperationCanceledException or WebSocketException or ObjectDisposedException)
                {
                }
            }
        }
    }

    /// <summary>
    /// Closes this connection from outside the read loop — the terminate-sessions path. The error
    /// frame is queued first so the close is not mute; returns false if already closing.
    /// </summary>
    public bool Terminate()
    {
        if (Interlocked.Exchange(ref _terminated, 1) != 0 || _closed.IsCancellationRequested)
            return false;
        EnqueuePriority(new ErrorFrame(
            MelangeErrorCodes.Unauthorized,
            "This identity's sessions were terminated by the server."));
        _ = CloseAfterPriorityDrainAsync();
        return true;
    }

    /// <summary>
    /// Ends the connection <em>after</em> the queued explanation reaches the peer: an immediate
    /// abort would RST the socket and discard the client's unread buffer, making the close mute.
    /// The close frame flushes behind the error frame, the read loop then observes the peer's
    /// answer (or its drop), and a real-time backstop ends things for a peer that never reacts.
    /// </summary>
    private async Task CloseAfterPriorityDrainAsync()
    {
        await DrainPriorityLaneAsync().ConfigureAwait(false);
        try
        {
            if (_socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                await _socket.CloseOutputAsync(WebSocketCloseStatus.PolicyViolation, "session closed", timeout.Token).ConfigureAwait(false);
            }
        }
        catch (Exception exception) when (exception is OperationCanceledException or WebSocketException or ObjectDisposedException or InvalidOperationException)
        {
        }

        await Task.Delay(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        if (!_closed.IsCancellationRequested)
            await _closed.CancelAsync().ConfigureAwait(false);
    }

    /// <summary>Waits briefly for the priority lane — error frames included — to hit the socket.</summary>
    private async Task DrainPriorityLaneAsync()
    {
        for (var i = 0; i < 400 && (!_priority.IsEmpty || _senderBusy); i++)
            await Task.Delay(5).ConfigureAwait(false);
    }

    /// <summary>
    /// Queues one transaction's deltas. Called under the engine's write lock, in LSN order.
    /// <para>
    /// The frame is measured here and encoded on the sender. Measuring is what backpressure needs
    /// — and it has to happen here, because the drop is synchronous under the engine lock and must
    /// stay that way: a deferred sweep raced a client's re-subscribe and left it silently dead.
    /// Encoding is what the client needs, and nothing about it belongs on the engine thread, where
    /// every byte written is a byte the next reducer waits behind.
    /// </para>
    /// </summary>
    public void EnqueueDelta(TransactionUpdateFrame frame)
    {
        if (QueueDelta(frame))
            _sendSignal.Release();
    }

    /// <summary>
    /// <see cref="EnqueueDelta"/> minus the wake-up, which the fan-out sends from the thread pool
    /// once per commit (<see cref="Wake"/>). Measuring and the backpressure verdict stay here,
    /// under the lock, for the reason above.
    /// </summary>
    public void EnqueueDeltaQuietly(TransactionUpdateFrame frame) => QueueDelta(frame);

    /// <summary>
    /// A commit carrying a conflated table's ops (road-to-0.6 phase 37). It may merge into the
    /// queue's open tail, unless it is this connection's own client's commit: a reducer's own
    /// result is never conflated away, so that frame closes the tail and goes out as computed, at
    /// its own LSN. See docs/road-to-0.6/plan-phase-37.md.
    /// </summary>
    public void EnqueueCommitQuietly(TransactionUpdateFrame frame, Identity caller) =>
        QueueDelta(frame, mayMerge: caller != Caller && ConflatedDelta.IsMergeable(frame));

    public void Wake() => _sendSignal.Release();

    /// <summary>
    /// Queues a delta, or applies backpressure; true when the sender has a new frame to send.
    /// <para>
    /// Conflation (road-to-0.6 phase 37): a frame of only conflated subscriptions' ops merges into
    /// the newest queued entry while the send loop has not taken it, and otherwise opens a new
    /// entry that later ones may merge into. Any other frame closes the open entry first, so a
    /// non-conflated table's frames, the caller's own commits and re-scope diffs are queued exactly
    /// as they always were. The ledger is credited by the merge's change in length, which can be
    /// negative, and the backpressure verdict is taken here, under the lock, either way.
    /// </para>
    /// </summary>
    private bool QueueDelta(TransactionUpdateFrame frame, bool mayMerge = false)
    {
        if (_resumeBuffering)
        {
            _resumeBuffer.Add(frame);
            return false;
        }

        var limits = _transport.Options.Subscriptions;
        if (!mayMerge)
        {
            _openDelta = null;
        }
        else if (_openDelta is { } open && open.TryMerge(frame, out var change, RecordComposedAway))
        {
            var merged = Interlocked.Add(ref _bufferedDeltaBytes, change);
            if (merged > limits.MaxBufferedBytes && limits.BackpressurePolicy != BackpressurePolicy.Buffer)
                ApplyBackpressure(limits.BackpressurePolicy);

            // The entry was already queued; its sender's wake-up is the fan-out's, as for any frame.
            return false;
        }

        var length = _serializer.Measure(frame);
        var buffered = Interlocked.Add(ref _bufferedDeltaBytes, length);
        if (buffered > limits.MaxBufferedBytes && limits.BackpressurePolicy != BackpressurePolicy.Buffer)
        {
            ApplyBackpressure(limits.BackpressurePolicy);
            return false;
        }

        if (mayMerge)
        {
            var entry = new ConflatedDelta(frame, length);
            _openDelta = entry;
            _delta.Enqueue(new PendingDelta(frame, length, entry));
        }
        else
        {
            _delta.Enqueue(new PendingDelta(frame, length));
        }

        return true;
    }

    /// <summary>Counts the ops a merge composed away, by table. Under the engine's write lock.</summary>
    private void RecordComposedAway(uint subscriptionId, int rows)
    {
        if (_transport.Telemetry is { } telemetry && _subscriptions.TryGetValue(subscriptionId, out var subscription))
            telemetry.RecordConflatedRows(subscription.Schema.Name, rows);
    }

    /// <summary>
    /// Closes the open conflation entry: later commits start a new one. Called under the engine's
    /// write lock whenever this connection's subscription set changes, so that inside one entry a
    /// subscription id names one registration and an entry's LSN never crosses an anchor.
    /// </summary>
    private void CloseOpenDelta() => _openDelta = null;

    /// <summary>
    /// A queued delta: the frame as computed under the engine's write lock, plus the exact number
    /// of bytes it will occupy once the sender encodes it. The length rides along because the
    /// backpressure ledger is debited on dequeue and must be debited by what it was credited.
    /// <see cref="Conflated"/> is set when the entry may still merge later commits; the sender then
    /// takes the frame and its length from it instead.
    /// </summary>
    private readonly record struct PendingDelta(TransactionUpdateFrame Frame, int Length, ConflatedDelta? Conflated = null);

    /// <summary>
    /// Queues a delta and credits the backpressure ledger, without encoding it. The resume paths
    /// use this: replaying a long gap would otherwise build every frame's bytes up front and hold
    /// them all while the socket drains one at a time.
    /// </summary>
    private void EnqueueMeasured(TransactionUpdateFrame frame)
    {
        _openDelta = null;
        var length = _serializer.Measure(frame);
        Interlocked.Add(ref _bufferedDeltaBytes, length);
        _delta.Enqueue(new PendingDelta(frame, length));
    }

    private void ApplyBackpressure(BackpressurePolicy policy)
    {
        if (policy == BackpressurePolicy.Disconnect)
        {
            _socket.Abort();
            return;
        }

        // DropAndResync: the client on a too-slow link loses its delta stream, not its connection.
        // Queued deltas are discarded, the server forgets its subscriptions, and one small error
        // frame tells the client to re-establish them — the same convergence path a rejected
        // Resume uses. The forgetting is synchronous: the caller already holds the engine lock
        // (fan-out reaches a sink only after it finished iterating the per-table registries, and
        // the re-scope diff enqueues under ReadConsistent), so the drop completes before the
        // error frame even exists, and a prompt re-subscribe always finds a clean slate. The
        // deferred sweep this replaces raced that re-subscribe: the stale registration made it
        // re-scope — no initial set — and the sweep then unregistered the replacement, leaving a
        // silently dead subscription (a wedged DropAndResync under CPU starvation).
        while (_delta.TryDequeue(out _))
        {
        }

        _resumeBuffer.Clear();
        _openDelta = null;
        Interlocked.Exchange(ref _bufferedDeltaBytes, 0);
        UnregisterAllSubscriptionsUnderLock();
        EnqueuePriority(new ErrorFrame(
            MelangeErrorCodes.OverflowResync,
            "The connection fell behind its delta stream (Subscriptions:MaxBufferedBytes); re-establish subscriptions.")
        { Channel = MelangeChannels.Control });
    }

    private void EnqueuePriority(Frame frame)
    {
        _priority.Enqueue(_serializer.Serialize(frame));
        _sendSignal.Release();
    }

    private async Task ReadLoopAsync(CancellationToken ct)
    {
        var buffer = new byte[64 * 1024];
        using var message = new MemoryStream();
        while (!ct.IsCancellationRequested)
        {
            message.SetLength(0);
            while (true)
            {
                var result = await _socket.ReceiveAsync(buffer, ct).ConfigureAwait(false);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    if (_socket.State == WebSocketState.CloseReceived)
                    {
                        await _socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, ct).ConfigureAwait(false);
                    }

                    return;
                }

                message.Write(buffer, 0, result.Count);
                if (message.Length > _transport.Options.Transport.MaxMessageBytes)
                {
                    EnqueuePriority(new ErrorFrame(
                        MelangeErrorCodes.MessageTooLarge,
                        $"Inbound frame exceeds Transport:MaxMessageBytes ({_transport.Options.Transport.MaxMessageBytes})."));
                    throw new MelangeProtocolException("Inbound frame too large.");
                }

                if (result.EndOfMessage)
                    break;
            }

            _lastReceivedTicks = _time.GetUtcNow().UtcTicks;
            _pingSolicited = false;
            var frame = _serializer.Deserialize(message.GetBuffer().AsSpan(0, (int)message.Length));
            await HandleFrameAsync(frame).ConfigureAwait(false);
        }
    }

    private async Task HandleFrameAsync(Frame frame)
    {
        if (!_handshaken)
        {
            if (frame is not HelloFrame hello)
                throw new MelangeProtocolException("The first frame must be Hello.");
            await HandleHelloAsync(hello).ConfigureAwait(false);
            return;
        }

        switch (frame)
        {
            case HelloFrame:
                throw new MelangeProtocolException("Hello may only be sent once.");
            case CallReducerFrame call:
                // Awaited, so the receive loop reads the next frame only once this call has its
                // reply: a session's calls run one at a time, in order, on either path.
                if (_transport.Engine.AsyncCommit)
                    await HandleCallReducerAsync(call).ConfigureAwait(false);
                else
                    HandleCallReducer(call);
                break;
            case CallProducerFrame call:
                HandleCallProducer(call);
                break;
            case SubscribeFrame subscribe:
                await HandleSubscribeAsync(subscribe).ConfigureAwait(false);
                break;
            case UnsubscribeFrame unsubscribe:
                HandleUnsubscribe(unsubscribe);
                break;
            case ResumeFrame resume:
                await HandleResumeAsync(resume).ConfigureAwait(false);
                break;
            case ReauthenticateFrame reauthenticate:
                await HandleReauthenticateAsync(reauthenticate).ConfigureAwait(false);
                break;
            case PingFrame ping:
                EnqueuePriority(new PongFrame(ping.Id));
                break;
            case PongFrame:
                break;
            default:
                throw new MelangeProtocolException($"Frame {frame.Type} is not valid client-to-server.");
        }
    }

    private async Task HandleHelloAsync(HelloFrame hello)
    {
        if (MessagePackFrameSerializer.Negotiate(hello.MinVersion, hello.MaxVersion) is not { } version)
        {
            EnqueuePriority(new ErrorFrame(
                MelangeErrorCodes.UnsupportedVersion,
                MessagePackFrameSerializer.Refusal("server", hello.MinVersion, hello.MaxVersion)));
            throw new MelangeProtocolException("No common protocol version.");
        }

        _protocolVersion = version;

        if (_session is null)
        {
            // Header and ticket connections arrive pre-authenticated; everyone else presents a
            // token here. No token, no connection — the IdP is the gate.
            switch (await _transport.Authenticator.ValidateAsync(hello.Token).ConfigureAwait(false))
            {
                case AuthFailure failure:
                    EnqueuePriority(new ErrorFrame(MelangeErrorCodes.Unauthorized, failure.Reason));
                    throw new MelangeProtocolException("Handshake authentication failed.");
                case AuthResult session:
                    if (_transport.Sessions.IsRevoked(session.Identity))
                    {
                        EnqueuePriority(new ErrorFrame(MelangeErrorCodes.Unauthorized, "This identity is revoked."));
                        throw new MelangeProtocolException("Revoked identity.");
                    }

                    // Internal (gateway) sessions bypass the per-identity cap: the identity's real
                    // client connections are capped at the gateway, and one client may fan out to
                    // several upstream node sessions.
                    if (!session.IsInternal)
                    {
                        if (!_transport.TryReserveConnectionSlot(session.Identity))
                        {
                            EnqueuePriority(new ErrorFrame(
                                MelangeErrorCodes.ConnectionCap,
                                $"This identity already holds Auth:MaxConnectionsPerIdentity ({_transport.Options.Auth.MaxConnectionsPerIdentity}) connections."));
                            throw new MelangeProtocolException("Connection cap exceeded.");
                        }

                        _slotReserved = true;
                    }

                    _session = session;
                    _policyContext = new PolicyContext(session.Identity, session.IsGuest, _transport.Engine.CommittedView);
                    break;
            }
        }

        _handshaken = true;
        EnqueuePriority(new WelcomeFrame(
            _protocolVersion,
            ConnectionId.Value,
            _transport.Engine.Log.EpochId,
            _transport.Engine.Log.HeadLsn,
            _httpProtocol,
            Caller));

        // A completed handshake is a session start — the thing an admin query is not. Firing on
        // the read loop, before any further frame is processed, means a client's first Subscribe
        // already sees whatever state ClientConnected committed. Gateway-internal sessions fire
        // only when their assertion says they represent the client's real session (the hub
        // attachment) — shard attachments are plumbing, and firing there would double-count.
        if (_session is null || !_session.IsInternal || _session.FiresLifecycle)
        {
            _transport.FireClientConnected(Caller, ConnectionId, _session?.CapturedClaims);
            _lifecycleConnected = true;
        }
    }

    /// <summary>
    /// The invariant that makes re-auth safe: a fresh token may extend the session but must never
    /// change its identity. Every initial set and delta on this connection was filtered under the
    /// current identity's policies, so an in-place switch would deliver A's rows to B — the
    /// connection closes instead, and the client reconnects as whoever it now is.
    /// </summary>
    private async Task HandleReauthenticateAsync(ReauthenticateFrame reauthenticate)
    {
        switch (await _transport.Authenticator.ValidateAsync(reauthenticate.Token).ConfigureAwait(false))
        {
            case AuthFailure failure:
                // An invalid refresh is not fatal by itself: the session lives until the current
                // token's expiry plus the grace window, and the client may try again.
                EnqueuePriority(new ReauthenticateResultFrame(false, failure.Reason));
                return;
            case AuthResult next:
                if (next.Identity != Caller)
                {
                    EnqueuePriority(new ErrorFrame(
                        MelangeErrorCodes.IdentityChanged,
                        "Reauthenticate presented a token for a different identity; a connection is bound to one identity for its lifetime. Reconnect."));
                    throw new MelangeProtocolException("Reauthentication with a different identity.");
                }

                if (_transport.Sessions.IsRevoked(next.Identity))
                {
                    EnqueuePriority(new ReauthenticateResultFrame(false, "This identity is revoked."));
                    throw new MelangeProtocolException("Reauthentication for a revoked identity.");
                }

                _session = next;

                // Same identity, possibly new claims (guest conversion). The context is replaced
                // under the write lock so no fan-out observes a half-swapped caller.
                var context = new PolicyContext(next.Identity, next.IsGuest, _transport.Engine.CommittedView);
                _transport.Engine.ReadConsistent(_ =>
                {
                    _policyContext = context;
                    foreach (var subscription in _subscriptions.Values)
                        subscription.Context = context;
                });
                EnqueuePriority(new ReauthenticateResultFrame(true, null));
                break;
        }
    }

    private void HandleCallReducer(CallReducerFrame call)
    {
        ulong lsn;
        try
        {
            lsn = _transport.Reducers.Call(
                call.Reducer,
                Caller,
                ConnectionId,
                call.Arguments,
                CallParentContext(call),
                CallSource.Client(_session?.IsGuest ?? false),
                // Read off the session rather than the frame: claims are what the IdP said at
                // authentication, and a client must not be able to assert its own.
                _session?.CapturedClaims);
        }
        catch (Exception exception)
        {
            ReplyCallFailed(call, exception);
            return;
        }

        EnqueuePriority(new ReducerResultFrame(call.RequestId, true, lsn, null, null) { Channel = MelangeChannels.Calls });
    }

    /// <summary>
    /// <see cref="HandleCallReducer"/> under <c>CommitLog:AsyncCommit</c> (road-to-0.7 phase 41):
    /// the same call, reply and error mapping, with the durability wait awaited rather than held.
    /// </summary>
    private async Task HandleCallReducerAsync(CallReducerFrame call)
    {
        ulong lsn;
        try
        {
            lsn = await _transport.Reducers.CallAsync(
                call.Reducer,
                Caller,
                ConnectionId,
                call.Arguments,
                CallParentContext(call),
                CallSource.Client(_session?.IsGuest ?? false),
                _session?.CapturedClaims).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            ReplyCallFailed(call, exception);
            return;
        }

        EnqueuePriority(new ReducerResultFrame(call.RequestId, true, lsn, null, null) { Channel = MelangeChannels.Calls });
    }

    private static ActivityContext CallParentContext(CallReducerFrame call)
    {
        var parentContext = default(ActivityContext);
        if (call.TraceParent is { } traceparent)
            ActivityContext.TryParse(traceparent, null, isRemote: true, out parentContext);
        return parentContext;
    }

    private void ReplyCallFailed(CallReducerFrame call, Exception exception)
    {
        var (code, message) = exception switch
        {
            ReducerArgumentException => (MelangeErrorCodes.InvalidArguments, exception.Message),
            RejectedException => (MelangeErrorCodes.Rejected, exception.Message),
            // Expected, self-clearing conditions (handoff freezes, border-copy routing, a
            // fenced node): the precise reason goes to the client, and nothing is logged —
            // a seam walker crossing shards is the product working, not an error per crossing.
            TransientRejectionException => (MelangeErrorCodes.Transient, exception.Message),
            CommitOutcomeUnknownException => (MelangeErrorCodes.OutcomeUnknown, exception.Message),
            RateLimitedException => (MelangeErrorCodes.RateLimited, exception.Message),
            ReducerDeniedException => (MelangeErrorCodes.Denied, exception.Message),
            // Only a name that did not resolve is "unknown". An ArgumentException escaping a
            // reducer's *body* — an ArgumentOutOfRangeException from a row decode, say — is the
            // reducer failing, and saying it is not registered sends debugging somewhere there
            // is nothing to find.
            UnknownReducerException => (MelangeErrorCodes.UnknownReducer, exception.Message),
            _ => (MelangeErrorCodes.Internal, "The reducer failed; see the server logs."),
        };
        if (code == MelangeErrorCodes.Internal)
            LogMessages.ReducerCallFailed(_logger, call.Reducer, exception);
        EnqueuePriority(new ReducerResultFrame(call.RequestId, false, 0, code, message) { Channel = MelangeChannels.Calls });
    }

    /// <summary>
    /// Starts a producer call off the read loop — a producer may await I/O, and the loop must keep
    /// reading meanwhile. The connection's close token cancels every call in flight, and
    /// <c>Producers:MaxConcurrentPerConnection</c> bounds how many pinned views one client holds.
    /// </summary>
    private void HandleCallProducer(CallProducerFrame call)
    {
        if (_transport.Producers is not { } producers)
        {
            ReplyProducer(new ProducerResultFrame(
                call.RequestId, false, 0, ReadOnlyMemory<byte>.Empty, MelangeErrorCodes.UnknownProducer, $"No producer named '{call.Producer}' is registered."));
            return;
        }

        var limit = _transport.Options.Producers.MaxConcurrentPerConnection;
        if (Interlocked.Increment(ref _producerCallsInFlight) > limit)
        {
            Interlocked.Decrement(ref _producerCallsInFlight);
            ReplyProducer(new ProducerResultFrame(
                call.RequestId, false, 0, ReadOnlyMemory<byte>.Empty, MelangeErrorCodes.RateLimited,
                $"This connection already has Producers:MaxConcurrentPerConnection ({limit}) producer calls in flight."));
            return;
        }

        _ = RunProducerAsync(call, producers);
    }

    private async Task RunProducerAsync(CallProducerFrame call, MelangeProducerHost producers)
    {
        try
        {
            var parentContext = default(ActivityContext);
            if (call.TraceParent is { } traceparent)
                ActivityContext.TryParse(traceparent, null, isRemote: true, out parentContext);

            var result = await producers.CallAsync(
                call.Producer,
                Caller,
                ConnectionId,
                call.Arguments,
                parentContext,
                CallSource.Client(_session?.IsGuest ?? false),
                _session?.CapturedClaims,
                _closed.Token).ConfigureAwait(false);
            ReplyProducer(new ProducerResultFrame(call.RequestId, true, result.Lsn, result.Payload, null, null));
        }
        catch (OperationCanceledException) when (_closed.IsCancellationRequested)
        {
            // The connection is gone; there is no one to answer.
        }
        catch (Exception exception)
        {
            var (code, _, message) = ProducerCalls.Classify(exception, call.Producer, _logger);
            ReplyProducer(new ProducerResultFrame(call.RequestId, false, 0, ReadOnlyMemory<byte>.Empty, code, message));
        }
        finally
        {
            Interlocked.Decrement(ref _producerCallsInFlight);
        }
    }

    private void ReplyProducer(ProducerResultFrame frame)
    {
        // A call can outlive its connection; once the socket is closing there is no one to answer.
        if (_closed.IsCancellationRequested)
            return;
        try
        {
            EnqueuePriority(frame with { Channel = MelangeChannels.Calls });
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private async Task HandleSubscribeAsync(SubscribeFrame subscribe)
    {
        try
        {
            var query = SqlSubsetParser.Parse(subscribe.Query, subscribe.Parameters) with { ContractParameters = subscribe.Parameters };
            var limits = _transport.Options.Subscriptions;

            // The live-or-fresh decision runs under the engine lock because a backpressure drop —
            // which forgets this connection's subscriptions — fires on a committing thread:
            // decided outside the lock, a just-dropped id could still look live here, and the
            // client's re-establishing subscribe would re-scope a registration the drop removed.
            var rescoped = _transport.Engine.ReadConsistent(_ =>
            {
                if (!_subscriptions.TryGetValue(subscribe.SubscriptionId, out var existing))
                    return false;

                // Re-scope: the moving-range pattern. The diff rides the data channel under the
                // engine lock, so it cannot interleave incorrectly with commit deltas. It is
                // synthetic rather than commit-tied, so it carries LSN 0, which a client applies
                // unconditionally instead of judging against its anchor.
                var started = Stopwatch.GetTimestamp();
                CloseOpenDelta();
                var ops = _transport.Subscriptions.Rescope(existing, query, limits);
                if (ops.Count > 0)
                    EnqueueDelta(new TransactionUpdateFrame(0, [new SubscriptionUpdate(existing.Id, ops)]) { Channel = MelangeChannels.Data });
                _transport.Telemetry?.RecordRescope(query.Table, Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                return true;
            });
            if (rescoped)
                return;

            if (_subscriptions.Count >= limits.MaxPerConnection)
            {
                throw new SubscriptionRejectedException(
                    MelangeErrorCodes.TooManySubscriptions,
                    $"This connection already holds Subscriptions:MaxPerConnection ({limits.MaxPerConnection}) subscriptions.");
            }

            if (await TrySubscribeOffLockAsync(subscribe.SubscriptionId, query, limits).ConfigureAwait(false))
                return;

            using var activity = _transport.Telemetry?.StartInitialSet(query.Table);
            var initialSet = _transport.Engine.ReadConsistent(head =>
            {
                var registered = _transport.Subscriptions.Register(
                    this, subscribe.SubscriptionId, query, limits, head, computeInitialSet: true, _transport.Policies, _policyContext);
                CloseOpenDelta();
                _subscriptions[subscribe.SubscriptionId] = registered.Subscription;

                // The bulk stream is listed under the same lock hold as the registration, so any
                // commit fanning out after this block finds the stream already present — the
                // sender's first-chunk rule (see TryDequeueNext) depends on exactly that.
                lock (_bulk)
                {
                    _bulk.Add(new BulkStream(registered.Subscription, registered.InitialSet));
                }

                return registered.InitialSet;
            });

            // The set's anchor names an LSN the client will judge every subsequent delta against,
            // so it must be durable before the first chunk leaves — the same untellable-LSN rule
            // as the delta gate in TryDequeueNext.
            await WaitEgressDurableAsync(initialSet.AnchorLsn).ConfigureAwait(false);
            ServerTelemetry.CompleteInitialSet(activity, initialSet.Rows.Count, initialSet.Bytes);
            _sendSignal.Release();
        }
        catch (SqlParseException parse)
        {
            _transport.Telemetry?.RecordRejected(MelangeErrorCodes.ParseError);
            EnqueuePriority(new ErrorFrame(MelangeErrorCodes.ParseError, parse.Message, SubscriptionId: subscribe.SubscriptionId));
        }
        catch (SubscriptionRejectedException rejected)
        {
            _transport.Telemetry?.RecordRejected(rejected.Code);
            EnqueuePriority(new ErrorFrame(rejected.Code, rejected.Message, SubscriptionId: subscribe.SubscriptionId));
        }
    }

    /// <summary>
    /// Subscribes with the initial set read off the engine's write lock (#213). The set is
    /// collected from a view pinned at head <c>h1</c>, while the subscription engine records every
    /// commit after it. Then, under one short lock hold at head <c>h2</c>, those commits are
    /// applied to the set, the subscription registers, and its bulk stream is listed. The set the
    /// client receives is anchored at <c>h2</c>, the same LSN the live fan-out starts after, so it
    /// is exactly what the locked path would have produced, and the data channel stays in LSN
    /// order (a client's resume cursor is the highest LSN it has seen, so a gap frame below it
    /// would be lost on reconnect).
    /// <para>
    /// Returns false, having registered nothing, when the locked path must run instead: the store
    /// cannot pin a view, the table has row or column policies (they may read other tables, which
    /// off the lock would be live state rather than the pin), or a reauthentication swapped the
    /// connection's policy context meanwhile. A ceiling breach throws, as on the locked path.
    /// </para>
    /// </summary>
    private async Task<bool> TrySubscribeOffLockAsync(uint subscriptionId, SubscriptionQuery query, SubscriptionsOptions limits)
    {
        var engine = _transport.Engine;
        var subscriptions = _transport.Subscriptions;
        if (!engine.SupportsReadViews)
            return false;

        var context = _policyContext;
        var subscription = subscriptions.Compile(this, subscriptionId, query, limits, _transport.Policies, context);
        if (subscription.Evaluator is not null)
            return false;

        using var activity = _transport.Telemetry?.StartInitialSet(query.Table);
        SubscriptionEngine.CatchUp? catchUp = null;
        InitialSet? registered;
        try
        {
            var collected = engine.ReadAtHead(
                (head, store) => subscriptions.CollectInitialSet(subscription, limits, store, head),
                atPin: _ => catchUp = subscriptions.BeginCatchUp());

            registered = engine.ReadConsistent(head =>
            {
                var recorded = catchUp!;
                subscriptions.EndCatchUp(recorded);
                catchUp = null;
                if (!ReferenceEquals(context, _policyContext))
                    return null;

                var current = subscriptions.CatchUpInitialSet(subscription, limits, collected, recorded, head);
                subscriptions.Add(subscription);
                CloseOpenDelta();
                _subscriptions[subscriptionId] = subscription;

                // Listed under the registration's lock hold, as on the locked path: the sender's
                // first-chunk rule depends on it (see TryDequeueNext).
                lock (_bulk)
                {
                    _bulk.Add(new BulkStream(subscription, current));
                }

                return current;
            });
        }
        finally
        {
            if (catchUp is { } abandoned)
                engine.ReadConsistent(_ => subscriptions.EndCatchUp(abandoned));
        }

        if (registered is null)
            return false;

        // The anchor must be durable before the first chunk leaves; see HandleSubscribeAsync.
        await WaitEgressDurableAsync(registered.AnchorLsn).ConfigureAwait(false);
        ServerTelemetry.CompleteInitialSet(activity, registered.Rows.Count, registered.Bytes);
        _sendSignal.Release();
        return true;
    }

    /// <summary>
    /// An egress gate on the receive loop (a subscription's anchor, a resume's head): blocks as it
    /// always did, or under <c>CommitLog:AsyncCommit</c> awaits without holding the thread
    /// (road-to-0.7 phase 41).
    /// </summary>
    private ValueTask WaitEgressDurableAsync(ulong lsn)
    {
        var engine = _transport.Engine;
        if (engine.AsyncCommit)
            return engine.Log.WaitDurableAsync(lsn);
        engine.Log.WaitDurable(lsn);
        return default;
    }

    private void HandleUnsubscribe(UnsubscribeFrame unsubscribe)
    {
        // The lookup rides inside the lock for the same reason the subscribe path's does: a
        // backpressure drop mutates this connection's registrations from a committing thread.
        _transport.Engine.ReadConsistent(_ =>
        {
            if (_subscriptions.Remove(unsubscribe.SubscriptionId, out var subscription))
                _transport.Subscriptions.Unregister(subscription);
            CloseOpenDelta();
        });
        lock (_bulk)
        {
            _bulk.RemoveAll(stream => stream.Subscription.Id == unsubscribe.SubscriptionId);
        }

        EnqueuePriority(new UnsubscribedFrame(unsubscribe.SubscriptionId));
    }

    private async Task HandleResumeAsync(ResumeFrame resume)
    {
        if (_subscriptions.Count > 0)
        {
            EnqueuePriority(new ResumeResultFrame(false, "Resume must precede any subscription on the connection."));
            return;
        }

        var engine = _transport.Engine;
        if (resume.EpochId != engine.Log.EpochId)
        {
            // A stale or unknown epoch is an explicit failure: the cursor counts against a log
            // this server does not have, so the only correct answer is a full resync.
            EnqueuePriority(new ResumeResultFrame(false, "Unknown or stale log epoch; a full resync is required."));
            return;
        }

        if (resume.LastAckedLsn > engine.Log.HeadLsn)
        {
            EnqueuePriority(new ResumeResultFrame(false, "The resume cursor is beyond this log's head; a full resync is required."));
            return;
        }

        if (resume.LastAckedLsn < engine.Log.HeadLsn)
        {
            var oldestMissed = engine.Log.ReadFrom(resume.LastAckedLsn + 1).FirstOrDefault();
            var window = TimeSpan.FromSeconds(_transport.Options.Resume.RetentionWindowSeconds);
            if (oldestMissed is not null
                && _time.GetUtcNow() - oldestMissed.Timestamp.ToDateTimeOffset() > window)
            {
                EnqueuePriority(new ResumeResultFrame(
                    false,
                    $"The gap is older than Resume:RetentionWindowSeconds ({_transport.Options.Resume.RetentionWindowSeconds}s); a full resync is required."));
                return;
            }
        }

        if (TableReshapedSince(resume) is { } reshaped)
        {
            // The client decodes with descriptors from before a migration that changed this
            // table's columns, and a resume sends none: every row after an inserted column would
            // be misread with no error. A full resync hands it fresh descriptors.
            EnqueuePriority(new ResumeResultFrame(
                false,
                $"The columns of '{reshaped}' changed in a migration after the resume cursor; a full resync is required."));
            return;
        }

        ulong resumeHead = 0;
        var registered = new List<ServerSubscription>(resume.Subscriptions.Count);
        try
        {
            engine.ReadConsistent(head =>
            {
                resumeHead = head;
                CloseOpenDelta();
                _resumeBuffering = true;
                foreach (var request in resume.Subscriptions)
                {
                    var query = SqlSubsetParser.Parse(request.Query, request.Parameters) with { ContractParameters = request.Parameters };
                    var (subscription, _) = _transport.Subscriptions.Register(
                        this, request.SubscriptionId, query, _transport.Options.Subscriptions, head,
                        computeInitialSet: false, _transport.Policies, _policyContext);
                    _subscriptions[request.SubscriptionId] = subscription;
                    registered.Add(subscription);
                }
            });
        }
        catch (Exception exception) when (exception is SqlParseException or SubscriptionRejectedException)
        {
            engine.ReadConsistent(_ =>
            {
                UnregisterAllSubscriptionsUnderLock();
                _resumeBuffering = false;
                _resumeBuffer.Clear();
            });
            EnqueuePriority(new ResumeResultFrame(false, $"A resumed subscription failed validation: {exception.Message}"));
            return;
        }

        EnqueuePriority(new ResumeResultFrame(true, null));

        // The gap runs up to resumeHead, and the log serves nothing beyond its durable watermark
        // — records still waiting on their group fsync would silently fall out of the replay and
        // never reach this client (the buffered frames below only cover LSNs above resumeHead).
        // Waiting here closes the hole; it is bounded by one flush, like every durability gate.
        await WaitEgressDurableAsync(resumeHead).ConfigureAwait(false);

        // Serve the gap from the log, then release live deltas buffered while replaying. The
        // buffered frames all carry LSNs above resumeHead, so the data channel stays in LSN order.
        foreach (var record in engine.Log.ReadFrom(resume.LastAckedLsn + 1))
        {
            if (record.Lsn > resumeHead)
                break;

            // A cursor from before an additive schema migration replays records whose rows carry
            // the old column order; the wire descriptor these subscriptions declared is the new
            // one, so the rows are re-encoded first — a pass-through LSN compare after the reign.
            var replay = engine.TransformToCurrentShape(record);
            var updates = SubscriptionEngine.ComputeReplayUpdates(registered, replay);
            if (updates.Count == 0)
                continue;
            EnqueueMeasured(new TransactionUpdateFrame(record.Lsn, updates) { Channel = MelangeChannels.Data });
            _sendSignal.Release();
        }

        engine.ReadConsistent(_ =>
        {
            foreach (var frame in _resumeBuffer)
                EnqueueMeasured(frame);

            _resumeBuffer.Clear();
            _resumeBuffering = false;
        });
        _sendSignal.Release();
    }

    /// <summary>
    /// The first table a resumed subscription reads whose columns changed after the cursor, or
    /// null. Shapes change only at boot, so this needs no lock. A query that does not parse is
    /// left for the registration below to refuse with its own message.
    /// </summary>
    private string? TableReshapedSince(ResumeFrame resume)
    {
        var engine = _transport.Engine;
        foreach (var request in resume.Subscriptions)
        {
            SubscriptionQuery query;
            try
            {
                query = SqlSubsetParser.Parse(request.Query, request.Parameters);
            }
            catch (SqlParseException)
            {
                continue;
            }

            // Public tables only: a private one is refused at registration with the same message
            // as an unknown name, and this answer must not reveal that it exists.
            if (engine.Schema.TryGetByName(query.Table, out var schema)
                && schema.IsPublic
                && engine.TableShapeChangedSince(resume.LastAckedLsn, schema.Id))
            {
                return schema.Name;
            }
        }

        return null;
    }

    private void StartHeartbeat()
    {
        var interval = TimeSpan.FromMilliseconds(_transport.Options.Transport.HeartbeatIntervalMs);
        _heartbeat = _time.CreateTimer(_ => HeartbeatTick(), null, interval, Timeout.InfiniteTimeSpan);
    }

    private void HeartbeatTick()
    {
        try
        {
            var options = _transport.Options;
            if (TokenExpiryExceeded(options.Auth))
            {
                // The token expired and the grace window passed with no successful re-auth: a
                // revoked or expired credential must not keep working indefinitely.
                EnqueuePriority(new ErrorFrame(
                    MelangeErrorCodes.TokenExpired,
                    $"The session token expired and Auth:ReauthGraceSeconds ({options.Auth.ReauthGraceSeconds}s) passed without Reauthenticate."));
                _ = CloseAfterPriorityDrainAsync();
                return;
            }

            var silence = _time.GetUtcNow() - new DateTimeOffset(Interlocked.Read(ref _lastReceivedTicks), TimeSpan.Zero);
            if (silence > TimeSpan.FromMilliseconds(options.Transport.HeartbeatTimeoutMs) && _pingSolicited)
            {
                // No close frame arrived and nothing answered a ping this connection actually
                // sent since it last heard from the peer: an ungraceful drop. Abort so the read
                // loop observes the death instead of waiting forever. The solicited check is what
                // makes the detector honest: a tick that fires late — the timer thread starved on
                // an overloaded host, a long GC pause, a frozen VM — sees a silence that measures
                // this server's own absence, not the client's. Convicting on it would drop every
                // quiet-but-healthy client in one sweep the moment the process resumes (a
                // subscriber that only reads is a legitimate profile; its only upstream traffic
                // is answering our pings). Probe first; judge one interval later.
                LogMessages.HeartbeatTimeout(_logger, ConnectionId.ToString(), options.Transport.HeartbeatTimeoutMs);
                _socket.Abort();
                return;
            }

            EnqueuePriority(new PingFrame(_nextPingId++));
            _pingSolicited = true;
            _heartbeat?.Change(TimeSpan.FromMilliseconds(options.Transport.HeartbeatIntervalMs), Timeout.InfiniteTimeSpan);
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private bool TokenExpiryExceeded(AuthOptions options) =>
        _session is { TokenExpiresAt: var expires }
        && expires != DateTimeOffset.MaxValue
        && _time.GetUtcNow() > expires.AddSeconds(options.ReauthGraceSeconds);

    private async Task SendLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            await _sendSignal.WaitAsync(ct).ConfigureAwait(false);
            _senderBusy = true;
            try
            {
                while (true)
                {
                    ulong durableWait;
                    while (TryDequeueNext(out var bytes, out durableWait))
                    {
                        await _socket.SendAsync(bytes, WebSocketMessageType.Binary, endOfMessage: true, ct).ConfigureAwait(false);
                    }

                    // The delta lane's durability gate, awaited (road-to-0.7 phase 41): the head
                    // delta is held until its LSN is durable, and the loop holds no thread meanwhile.
                    if (durableWait == 0)
                        break;
                    await _transport.Engine.Log.WaitDurableAsync(durableWait, ct).ConfigureAwait(false);
                }
            }
            finally
            {
                _senderBusy = false;
            }
        }
    }

    /// <summary>
    /// Lane priority: control and call results first, then one committed delta, then one bulk
    /// chunk — so a 30MB initial set never delays a reducer response by more than one chunk. One
    /// exception outranks a delta: the first chunk of a not-yet-started initial set. Until that
    /// chunk is on the wire the client may still be live on the subscription's previous anchor (a
    /// gateway swap re-issues a subscription on the destination node under an id the client
    /// already holds, and that anchor counts against another log), and a delta arriving ahead of
    /// the chunk would be judged against the wrong log's anchor and silently dropped. The first
    /// chunk is what flips the client to buffering; behind it, every delta replays against the
    /// anchor the set actually names. Deltas for such a subscription exist only after it
    /// registered, and registration lists the bulk stream under the same engine-lock hold, so a
    /// successfully dequeued delta is proof the stream is already visible here.
    /// </summary>
    private bool TryDequeueNext(out byte[] bytes, out ulong durableWait)
    {
        durableWait = 0;
        if (_priority.TryDequeue(out bytes!))
            return true;
        var delta = _heldDelta;
        (TransactionUpdateFrame Frame, int Length)? taken = null;
        if (delta is null && _gatedDelta is { } gated)
        {
            // Taken on an earlier pass and held at the gate below; whatever was dequeued behind
            // it waits behind it, so the lane stays in LSN order.
            taken = gated;
            _gatedDelta = null;
        }
        else if (delta is null && !_delta.IsEmpty && !DeltaLaneHold.IsHeld(this) && _delta.TryDequeue(out var queued))
        {
            // An entry that could still merge is closed now (road-to-0.6 phase 37): its frame and
            // length are final from here, so the LSN the durability gate waits on is the one sent.
            taken = queued.Conflated is { } open ? open.Take() : (queued.Frame, queued.Length);
        }

        if (taken is var (frame, length))
        {
            // The durability gate (road-to-0.2 phase 17): fan-out enqueued this frame under the
            // write lock, possibly before its record's group fsync completed, and a client must
            // never apply an LSN a crash could untell — recovery truncates the torn tail without
            // minting an epoch, re-mints the same LSNs for different records, and a cursor acked
            // on the untold record would then silently diverge. The wait is bounded by one flush:
            // the record's own committer is parked on the same fsync. Synthetic re-scope frames
            // carry LSN 0 and gate on nothing. Under CommitLog:AsyncCommit the frame is held here
            // and the send loop awaits its durability instead of this thread blocking on it.
            if (frame.Lsn > 0)
            {
                var log = _transport.Engine.Log;
                if (!_transport.Engine.AsyncCommit)
                {
                    log.WaitDurable(frame.Lsn);
                }
                else if (frame.Lsn > log.DurableLsn)
                {
                    _gatedDelta = (frame, length);
                    durableWait = frame.Lsn;
                    bytes = null!;
                    return false;
                }
            }

            // The encode the engine thread did not do. Off the lock, on the connection that
            // actually wants these bytes.
            Interlocked.Add(ref _bufferedDeltaBytes, -length);
            delta = _serializer.Serialize(frame);
        }

        if (delta is not null)
        {
            if (TryBuildFirstChunk(out bytes!))
            {
                _heldDelta = delta;
                return true;
            }

            _heldDelta = null;
            bytes = delta;
            return true;
        }

        return TryBuildBulkChunk(out bytes!);
    }

    /// <summary>Builds the first chunk of a stream that has not started, if any; see <see cref="TryDequeueNext"/>.</summary>
    private bool TryBuildFirstChunk(out byte[]? bytes)
    {
        BulkStream? fresh;
        lock (_bulk)
        {
            fresh = _bulk.Find(static stream => !stream.Started);
        }

        if (fresh is null)
        {
            bytes = null;
            return false;
        }

        bytes = BuildChunk(fresh);
        return true;
    }

    private bool TryBuildBulkChunk(out byte[]? bytes)
    {
        BulkStream? stream;
        lock (_bulk)
        {
            stream = _bulk.Count > 0 ? _bulk[0] : null;
        }

        if (stream is null)
        {
            bytes = null;
            return false;
        }

        bytes = BuildChunk(stream);
        return true;
    }

    private byte[] BuildChunk(BulkStream stream)
    {
        var chunkBudget = _transport.Options.Transport.MaxInitialSetChunkBytes;
        var frame = stream.NextChunk(chunkBudget);
        var bytes = _serializer.Serialize(frame);
        if (frame.IsLast)
        {
            lock (_bulk)
            {
                _bulk.Remove(stream);
            }
        }
        else
        {
            _sendSignal.Release();
        }

        return bytes;
    }

    private void UnregisterAllSubscriptions() =>
        _transport.Engine.ReadConsistent(_ => UnregisterAllSubscriptionsUnderLock());

    private void UnregisterAllSubscriptionsUnderLock()
    {
        _openDelta = null;
        foreach (var subscription in _subscriptions.Values)
            _transport.Subscriptions.Unregister(subscription);
        _subscriptions.Clear();
        lock (_bulk)
        {
            _bulk.Clear();
        }
    }

    /// <summary>One subscription's initial set being streamed as chunks on its bulk channel.</summary>
    private sealed class BulkStream(ServerSubscription subscription, InitialSet initialSet)
    {
        private int _index;
        private uint _chunk;

        public ServerSubscription Subscription { get; } = subscription;

        /// <summary>Whether the first chunk has been built — read and advanced by the sender loop only.</summary>
        public bool Started => _chunk > 0;

        public SubscriptionAppliedFrame NextChunk(int chunkBudget)
        {
            var rows = new List<WireRow>();
            long budget = 0;
            while (_index < initialSet.Rows.Count && (budget == 0 || budget < chunkBudget))
            {
                var (key, row) = initialSet.Rows[_index];

                // Per-row column sets were mask-evaluated under the write lock at the anchor;
                // static wire columns already exclude [ServerOnly].
                var columns = initialSet.RowColumns is { } perRow ? perRow[_index] : Subscription.StaticWireColumns;
                _index++;
                rows.Add(new WireRow(
                    key.ToArray(),
                    RowWire.Project(Subscription.Schema, row, columns),
                    Subscription.MaskFor(columns)));
                budget += key.Length + row.Length;
            }

            // The descriptor rides on chunk 0 and nowhere else: it describes the subscription, and
            // repeating it per chunk would put back a slice of exactly what v2 removed.
            var first = _chunk == 0;
            return new SubscriptionAppliedFrame(
                Subscription.Id,
                initialSet.AnchorLsn,
                _chunk++,
                IsLast: _index >= initialSet.Rows.Count,
                rows,
                first ? Subscription.Descriptor : null)
            { Channel = MelangeChannels.BulkFor(Subscription.Id) };
        }
    }

    private static class LogMessages
    {
        private static readonly Action<ILogger, string, Exception?> ReducerCallFailedMessage =
            LoggerMessage.Define<string>(
                LogLevel.Error,
                new EventId(1204, "ReducerCallFailed"),
                "Reducer '{Reducer}' threw an unexpected exception during a transport call.");

        public static void ReducerCallFailed(ILogger logger, string reducer, Exception failure) =>
            ReducerCallFailedMessage(logger, reducer, failure);

        private static readonly Action<ILogger, string, int, Exception?> HeartbeatTimeoutMessage =
            LoggerMessage.Define<string, int>(
                LogLevel.Information,
                new EventId(1203, "HeartbeatTimeout"),
                "Connection {ConnectionId} exceeded Transport:HeartbeatTimeoutMs ({TimeoutMs}ms) of silence; aborting the socket.");

        public static void HeartbeatTimeout(ILogger logger, string connectionId, int timeoutMs) =>
            HeartbeatTimeoutMessage(logger, connectionId, timeoutMs, null);
    }
}
