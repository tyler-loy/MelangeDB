using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using MelangeDB;
using MelangeDB.Client;

// A client agent: one MelangeDB.Client connection, driven by the compatibility suite's driver over
// JSON lines (a request per line on standard input, one answer per request on standard output).
// The TypeScript agent (tools/MelangeDB.Compat/ts-agent/agent.mjs) speaks the same protocol, so the
// driver runs one script against every client release in the window. Every value is rendered as a
// string: an AutoInc id does not fit a double.
var agent = new Agent();
var version = typeof(MelangeClient).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? "unknown";
await Agent.WriteAsync(new JsonObject { ["event"] = "ready", ["client"] = "csharp", ["version"] = version });
while (await Console.In.ReadLineAsync() is { } line)
{
    if (line.Length == 0)
        continue;
    var request = JsonNode.Parse(line)!.AsObject();
    var answer = await agent.HandleAsync(request);
    answer["id"] = request["id"]?.GetValue<int>() ?? 0;
    await Agent.WriteAsync(answer);
    if (request["op"]?.GetValue<string>() == "close")
        break;
}

await agent.DisposeAsync();
return 0;

internal sealed class Agent : IAsyncDisposable
{
    private static readonly SemaphoreSlim Output = new(1, 1);
    private readonly ConcurrentDictionary<string, MelangeSubscription> _subscriptions = new();
    private readonly ConcurrentQueue<string> _errors = new();
    private MelangeClient? _client;
    private int _disconnects;
    private int _reconnects;
    private int _reconnectFailures;

    public static async Task WriteAsync(JsonObject message)
    {
        await Output.WaitAsync();
        try
        {
            await Console.Out.WriteLineAsync(message.ToJsonString());
            await Console.Out.FlushAsync();
        }
        finally
        {
            Output.Release();
        }
    }

    public async Task<JsonObject> HandleAsync(JsonObject request)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(request["timeoutMs"]?.GetValue<int>() / 1000.0 ?? 30));
        try
        {
            return request["op"]!.GetValue<string>() switch
            {
                "connect" => await ConnectAsync(request, timeout.Token),
                "call" => await CallAsync(request, timeout.Token),
                "producer" => await ProducerAsync(request, timeout.Token),
                "subscribe" => await SubscribeAsync(request, timeout.Token),
                "rows" => Rows(request),
                "status" => Status(),
                "reconnect" => new JsonObject { ["ok"] = true, ["resumed"] = await Client.ReconnectAsync(timeout.Token) },
                "close" => new JsonObject { ["ok"] = true },
                var op => Failure("bad_request", $"Unknown op '{op}'."),
            };
        }
        catch (MelangeCallException call)
        {
            return Failure(call.Code, call.Message);
        }
        catch (MelangeSubscriptionException subscription)
        {
            return Failure(subscription.Code, subscription.Message);
        }
        catch (OperationCanceledException)
        {
            return Failure("agent_timeout", "The request did not complete in time.");
        }
        catch (Exception exception)
        {
            return Failure("agent_exception", $"{exception.GetType().Name}: {exception.Message}");
        }
    }

    private MelangeClient Client => _client ?? throw new InvalidOperationException("Not connected.");

    private async Task<JsonObject> ConnectAsync(JsonObject request, CancellationToken ct)
    {
        var options = new MelangeClientOptions
        {
            Uri = new Uri(request["url"]!.GetValue<string>()),
            Token = request["token"]!.GetValue<string>(),
        };
        if (request["reconnect"]?.GetValue<bool>() == true)
        {
            options.Reconnect = new ReconnectPolicy
            {
                InitialDelay = TimeSpan.FromMilliseconds(200),
                MaxDelay = TimeSpan.FromSeconds(2),
            };
        }

        _client = new MelangeClient(options);
        _client.OnDisconnected += () => Interlocked.Increment(ref _disconnects);
        _client.OnReconnected += _ => Interlocked.Increment(ref _reconnects);
        _client.OnReconnectFailed += _ => Interlocked.Increment(ref _reconnectFailures);
        _client.OnError += error => _errors.Enqueue($"{error.Code}: {error.Message}");
        await _client.ConnectAsync(ct);
        return new JsonObject
        {
            ["ok"] = true,
            ["protocol"] = _client.ProtocolVersion,
            ["identity"] = _client.Identity.ToString(),
        };
    }

    private async Task<JsonObject> CallAsync(JsonObject request, CancellationToken ct)
    {
        var lsn = await Client.CallReducerAsync(request["reducer"]!.GetValue<string>(), Arguments(request), ct);
        return new JsonObject { ["ok"] = true, ["lsn"] = lsn.ToString(CultureInfo.InvariantCulture) };
    }

    private async Task<JsonObject> ProducerAsync(JsonObject request, CancellationToken ct)
    {
        var reply = await Client.CallProducerAsync(request["name"]!.GetValue<string>(), Arguments(request), ct);

        // One tagged value: 2 is Int64, 3 is UInt64, each eight bytes little-endian.
        var payload = reply.Payload.Span;
        var value = payload.Length == 9 && payload[0] is 2 or 3
            ? BinaryPrimitives.ReadInt64LittleEndian(payload[1..]).ToString(CultureInfo.InvariantCulture)
            : Convert.ToHexStringLower(payload);
        return new JsonObject { ["ok"] = true, ["value"] = value };
    }

    private async Task<JsonObject> SubscribeAsync(JsonObject request, CancellationToken ct)
    {
        var subscription = await Client.SubscribeAsync(request["sql"]!.GetValue<string>(), parameters: null, ct);
        _subscriptions[request["name"]!.GetValue<string>()] = subscription;
        return new JsonObject { ["ok"] = true, ["count"] = subscription.Count };
    }

    private JsonObject Rows(JsonObject request)
    {
        var subscription = _subscriptions[request["name"]!.GetValue<string>()];
        var rows = new JsonArray();
        foreach (var row in subscription.Rows)
        {
            var columns = new JsonObject();
            foreach (var (column, value) in row.Columns)
                columns[column] = Render(value);
            rows.Add(columns);
        }

        return new JsonObject { ["ok"] = true, ["rows"] = rows, ["inconsistencies"] = subscription.Inconsistencies };
    }

    private JsonObject Status() => new()
    {
        ["ok"] = true,
        ["connected"] = _client?.IsConnected ?? false,
        ["reconnecting"] = _client?.IsReconnecting ?? false,
        ["disconnects"] = Volatile.Read(ref _disconnects),
        ["reconnects"] = Volatile.Read(ref _reconnects),
        ["reconnectFailures"] = Volatile.Read(ref _reconnectFailures),
        ["errors"] = new JsonArray([.. _errors.Select(static code => JsonValue.Create(code))]),
    };

    /// <summary>Arguments as <c>{"i": "5"}</c> (signed), <c>{"u": "5"}</c> (unsigned) or <c>{"s": "text"}</c>.</summary>
    private static object?[] Arguments(JsonObject request) =>
        [.. (request["args"]?.AsArray() ?? []).Select(static node =>
        {
            var arg = node!.AsObject();
            if (arg["i"] is { } signed)
                return (object?)long.Parse(signed.GetValue<string>(), CultureInfo.InvariantCulture);
            if (arg["u"] is { } unsigned)
                return ulong.Parse(unsigned.GetValue<string>(), CultureInfo.InvariantCulture);
            return arg["s"]!.GetValue<string>();
        })];

    private static string? Render(object? value) => value switch
    {
        null => null,
        string text => text,
        bool flag => flag ? "true" : "false",
        byte[] bytes => Convert.ToHexStringLower(bytes),
        IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString(),
    };

    private static JsonObject Failure(string code, string message) =>
        new() { ["ok"] = false, ["code"] = code, ["message"] = message };

    public async ValueTask DisposeAsync()
    {
        if (_client is not null)
            await _client.DisposeAsync();
    }
}
