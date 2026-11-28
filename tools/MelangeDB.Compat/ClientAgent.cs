using System.Collections.Concurrent;
using System.Text.Json.Nodes;

namespace MelangeDB.Compat;

/// <summary>Which client a <see cref="ClientAgent"/> runs: a runtime and a release (null: the current build).</summary>
internal sealed record ClientKind(string Runtime, string? Version)
{
    public string Label => $"{(Runtime == "csharp" ? "C#" : "TypeScript")} {Version ?? "current"}";
}

/// <summary>
/// One client agent process: a C# or TypeScript client of some release, answering JSON-line
/// requests (tools/MelangeDB.Compat.Client/Program.cs, ts-agent/agent.mjs).
/// </summary>
internal sealed class ClientAgent : IAsyncDisposable
{
    private readonly ManagedProcess _process;
    private readonly ConcurrentDictionary<int, TaskCompletionSource<JsonObject>> _pending = new();
    private int _nextId;

    private ClientAgent(string name, ClientKind kind, ManagedProcess process)
    {
        Name = name;
        Kind = kind;
        _process = process;
        _process.Line += OnLine;
    }

    public string Name { get; }

    public ClientKind Kind { get; }

    public string Label => $"{Kind.Label} {Name}";

    /// <summary>The identity the server welcomed this agent as (lowercase hex).</summary>
    public string Identity { get; private set; } = string.Empty;

    public int Protocol { get; private set; }

    /// <summary>The client release the agent reported it loaded.</summary>
    public string LoadedVersion { get; private set; } = string.Empty;

    public static async Task<ClientAgent> StartAsync(Workspace workspace, ClientKind kind, string name, string logDirectory)
    {
        var (file, args) = kind.Runtime == "csharp" ? workspace.CSharpAgent(kind.Version) : workspace.TypeScriptAgent(kind.Version!);
        var process = ManagedProcess.Start($"client {kind.Label} {name}", file, args, Path.Combine(logDirectory, $"client-{name}.log"));
        var agent = new ClientAgent(name, kind, process);
        var ready = await process.WaitForLineAsync(static l => l.StartsWith("{\"event\":\"ready\"", StringComparison.Ordinal), Waits.Seconds(30), "ready").ConfigureAwait(false);
        agent.LoadedVersion = JsonNode.Parse(ready)!["version"]!.GetValue<string>();
        return agent;
    }

    private void OnLine(string line)
    {
        if (!line.StartsWith('{'))
            return;
        JsonObject message;
        try
        {
            message = JsonNode.Parse(line)!.AsObject();
        }
        catch (System.Text.Json.JsonException)
        {
            return;
        }

        if (message["id"] is { } id && _pending.TryRemove(id.GetValue<int>(), out var waiter))
            waiter.TrySetResult(message);
    }

    /// <summary>Sends one request and returns the agent's answer; <c>ok</c> false carries <c>code</c> and <c>message</c>.</summary>
    public async Task<JsonObject> RequestAsync(JsonObject request, TimeSpan? timeout = null)
    {
        var limit = timeout ?? Waits.Seconds(30);
        var id = Interlocked.Increment(ref _nextId);
        request["id"] = id;
        request["timeoutMs"] = (int)limit.TotalMilliseconds;
        var waiter = new TaskCompletionSource<JsonObject>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pending[id] = waiter;
        await _process.WriteLineAsync(request.ToJsonString()).ConfigureAwait(false);
        var winner = await Task.WhenAny(waiter.Task, Task.Delay(limit + TimeSpan.FromSeconds(5))).ConfigureAwait(false);
        if (winner != waiter.Task)
        {
            _pending.TryRemove(id, out _);
            return new JsonObject { ["ok"] = false, ["code"] = "agent_unresponsive", ["message"] = $"{Label} did not answer.{Environment.NewLine}{_process.Tail(10)}" };
        }

        return await waiter.Task.ConfigureAwait(false);
    }

    public async Task ConnectAsync(string url, string subject, bool reconnect)
    {
        var answer = await RequestAsync(new JsonObject
        {
            ["op"] = "connect",
            ["url"] = url,
            ["token"] = Tokens.For(subject),
            ["reconnect"] = reconnect,
        }).ConfigureAwait(false);
        Ensure(answer, "connect");
        Identity = answer["identity"]!.GetValue<string>();
        Protocol = answer["protocol"]!.GetValue<int>();
    }

    public Task<JsonObject> CallAsync(string reducer, params JsonObject[] args) =>
        RequestAsync(new JsonObject { ["op"] = "call", ["reducer"] = reducer, ["args"] = new JsonArray([.. args.Select(static a => a.DeepClone())]) });

    public Task<JsonObject> ProducerAsync(string producer, params JsonObject[] args) =>
        RequestAsync(new JsonObject { ["op"] = "producer", ["name"] = producer, ["args"] = new JsonArray([.. args.Select(static a => a.DeepClone())]) });

    public async Task SubscribeAsync(string name, string sql) =>
        Ensure(await RequestAsync(new JsonObject { ["op"] = "subscribe", ["name"] = name, ["sql"] = sql }).ConfigureAwait(false), $"subscribe {sql}");

    /// <summary>The subscription's cached rows, each column rendered as a string, and its inconsistency count.</summary>
    public async Task<(List<Dictionary<string, string?>> Rows, long Inconsistencies)> RowsAsync(string name)
    {
        var answer = await RequestAsync(new JsonObject { ["op"] = "rows", ["name"] = name }).ConfigureAwait(false);
        Ensure(answer, $"rows of {name}");
        var rows = answer["rows"]!.AsArray()
            .Select(static row => row!.AsObject().ToDictionary(static p => p.Key, static p => p.Value?.GetValue<string>()))
            .ToList();
        return (rows, answer["inconsistencies"]!.GetValue<long>());
    }

    public async Task<JsonObject> StatusAsync() => await RequestAsync(new JsonObject { ["op"] = "status" }).ConfigureAwait(false);

    public static JsonObject I(long value) => new() { ["i"] = value.ToString(System.Globalization.CultureInfo.InvariantCulture) };

    public static JsonObject U(ulong value) => new() { ["u"] = value.ToString(System.Globalization.CultureInfo.InvariantCulture) };

    public static JsonObject S(string value) => new() { ["s"] = value };

    private void Ensure(JsonObject answer, string what)
    {
        if (answer["ok"]?.GetValue<bool>() != true)
            throw new InvalidOperationException($"{Label}: {what} failed: {Describe(answer)}");
    }

    public static string Describe(JsonObject answer) =>
        $"{answer["code"]?.GetValue<string>() ?? "?"}: {answer["message"]?.GetValue<string>() ?? answer.ToJsonString()}";

    public async ValueTask DisposeAsync()
    {
        try
        {
            if (!_process.HasExited)
                await RequestAsync(new JsonObject { ["op"] = "close" }, TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        }
        catch (IOException)
        {
        }

        await _process.DisposeAsync().ConfigureAwait(false);
    }
}
