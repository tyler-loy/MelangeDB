using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;

namespace MelangeDB.Compat;

/// <summary>
/// A TCP relay between one shard node and the hub's node-link listener, reading every frame that
/// crosses it. A node link is a run of frames, each a little-endian int32 length and a payload; a
/// JSON frame's payload starts with <c>{</c>, a binary one with <c>0xB1</c>, then the JSON's length
/// and the JSON (docs: LinkCodec). The relay records what each end offered at authentication
/// (<c>AuthRequest.LinkFormat</c>, <c>AuthReply.LinkFormat</c>) and how every later frame was
/// encoded, so the suite can say from the wire, not from either version's own account, whether a
/// mixed pair negotiated binary frames. It forwards bytes unchanged.
/// </summary>
internal sealed class LinkRelay : IDisposable
{
    private readonly string _node;
    private readonly int _hubPort;
    private readonly TcpListener _listener;
    private readonly CancellationTokenSource _stop = new();
    private readonly Lock _lock = new();
    private readonly List<LinkSession> _sessions = [];

    public LinkRelay(string node, int hubPort)
    {
        _node = node;
        _hubPort = hubPort;
        _listener = new TcpListener(IPAddress.Loopback, 0);
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _ = AcceptLoopAsync();
    }

    public int Port { get; }

    /// <summary>The newest link through this relay: the node's current connection to the hub.</summary>
    public LinkSession? Current
    {
        get
        {
            lock (_lock)
                return _sessions.LastOrDefault(static s => s.Authenticated);
        }
    }

    private async Task AcceptLoopAsync()
    {
        while (!_stop.IsCancellationRequested)
        {
            TcpClient inbound;
            try
            {
                inbound = await _listener.AcceptTcpClientAsync(_stop.Token).ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is OperationCanceledException or ObjectDisposedException or SocketException)
            {
                return;
            }

            _ = RelayAsync(inbound);
        }
    }

    private async Task RelayAsync(TcpClient inbound)
    {
        using (inbound)
        {
            using var outbound = new TcpClient();
            try
            {
                await outbound.ConnectAsync(IPAddress.Loopback, _hubPort, _stop.Token).ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is SocketException or OperationCanceledException)
            {
                return; // The hub is down (mid-upgrade); the node retries, and so does the relay.
            }

            var session = new LinkSession(_node);
            lock (_lock)
                _sessions.Add(session);
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
            var up = PumpAsync(inbound.GetStream(), outbound.GetStream(), session, LinkDirection.NodeToHub, linked.Token);
            var down = PumpAsync(outbound.GetStream(), inbound.GetStream(), session, LinkDirection.HubToNode, linked.Token);
            await Task.WhenAny(up, down).ConfigureAwait(false);
            await linked.CancelAsync().ConfigureAwait(false);
            session.Closed = true;
        }
    }

    private static async Task PumpAsync(NetworkStream from, NetworkStream to, LinkSession session, LinkDirection direction, CancellationToken ct)
    {
        var header = new byte[4];
        try
        {
            while (!ct.IsCancellationRequested)
            {
                await from.ReadExactlyAsync(header, ct).ConfigureAwait(false);
                var length = BinaryPrimitives.ReadInt32LittleEndian(header);
                if (length is <= 0 or > 64 * 1024 * 1024)
                {
                    session.Malformed = $"{direction} frame length {length}";
                    return;
                }

                var payload = new byte[length];
                await from.ReadExactlyAsync(payload, ct).ConfigureAwait(false);
                session.Observe(direction, payload);
                await to.WriteAsync(header, ct).ConfigureAwait(false);
                await to.WriteAsync(payload, ct).ConfigureAwait(false);
            }
        }
        catch (Exception exception) when (exception is IOException or OperationCanceledException or ObjectDisposedException or EndOfStreamException or SocketException)
        {
        }
    }

    public void Dispose()
    {
        _stop.Cancel();
        _listener.Stop();
        _stop.Dispose();
    }
}

internal enum LinkDirection
{
    NodeToHub,
    HubToNode,
}

/// <summary>One node link as the relay saw it.</summary>
internal sealed class LinkSession(string node)
{
    private readonly Lock _lock = new();
    private long _authId;
    private readonly Dictionary<string, int> _jsonAfterAuth = [];

    public string Node { get; } = node;

    /// <summary><c>AuthRequest.LinkFormat</c> as the node sent it; null until the auth frame passes (0 when absent).</summary>
    public int? OfferedFormat { get; private set; }

    /// <summary><c>AuthReply.LinkFormat</c> as the hub answered; null until the reply passes.</summary>
    public int? AcceptedFormat { get; private set; }

    public bool Authenticated => AcceptedFormat is not null;

    public bool Closed { get; set; }

    public string? Malformed { get; set; }

    public long BinaryNodeToHub { get; private set; }

    public long BinaryHubToNode { get; private set; }

    public long JsonNodeToHub { get; private set; }

    public long JsonHubToNode { get; private set; }

    /// <summary>Message types that crossed as JSON after authentication, with counts: on a binary link, none.</summary>
    public IReadOnlyDictionary<string, int> JsonTypesAfterAuth
    {
        get
        {
            lock (_lock)
                return new Dictionary<string, int>(_jsonAfterAuth);
        }
    }

    public void Observe(LinkDirection direction, byte[] payload)
    {
        var binary = payload[0] == 0xB1;
        JsonElement envelope;
        try
        {
            envelope = binary
                ? JsonDocument.Parse(payload.AsMemory(5, BinaryPrimitives.ReadInt32LittleEndian(payload.AsSpan(1)))).RootElement
                : JsonDocument.Parse(payload).RootElement;
        }
        catch (Exception exception) when (exception is JsonException or ArgumentOutOfRangeException)
        {
            Malformed = $"{direction} frame did not parse: {exception.Message}";
            return;
        }

        var type = envelope.TryGetProperty("Type", out var t) ? t.GetString() ?? "?" : "?";
        lock (_lock)
        {
            // The handshake: the node's "auth" request, then the hub's reply to it. Frames before
            // the request (the hub's challenge, the request itself) are JSON by design.
            if (direction == LinkDirection.NodeToHub && type == "auth" && OfferedFormat is null)
            {
                _authId = envelope.GetProperty("Id").GetInt64();
                OfferedFormat = envelope.GetProperty("Body").TryGetProperty("LinkFormat", out var format) ? format.GetInt32() : 0;
                return;
            }

            if (direction == LinkDirection.HubToNode && OfferedFormat is not null && AcceptedFormat is null
                && envelope.TryGetProperty("Re", out var re) && re.GetInt64() == _authId)
            {
                AcceptedFormat = envelope.TryGetProperty("Body", out var body) && body.ValueKind == JsonValueKind.Object
                    && body.TryGetProperty("LinkFormat", out var accepted) ? accepted.GetInt32() : 0;
                Count(direction, binary, type);
                return;
            }

            if (OfferedFormat is null || (direction == LinkDirection.HubToNode && AcceptedFormat is null))
                return; // Before the handshake's half in this direction finished.
            Count(direction, binary, type);
        }
    }

    private void Count(LinkDirection direction, bool binary, string type)
    {
        if (binary)
        {
            if (direction == LinkDirection.NodeToHub)
                BinaryNodeToHub++;
            else
                BinaryHubToNode++;
            return;
        }

        if (direction == LinkDirection.NodeToHub)
            JsonNodeToHub++;
        else
            JsonHubToNode++;
        var key = $"{type} ({(direction == LinkDirection.NodeToHub ? "node to hub" : "hub to node")})";
        _jsonAfterAuth[key] = _jsonAfterAuth.GetValueOrDefault(key) + 1;
    }
}
