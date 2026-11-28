using System.Globalization;
using System.Text.Json.Nodes;
using MelangeDB.Server;

namespace MelangeDB.Conformance.Harness;

/// <summary>
/// Road-to-0.6 phase 37: a conflated table's merged frames (C7.4), and the interpolation buffer the
/// shipped clients put over them (C7.5).
/// </summary>
public static partial class ConformanceSuite
{
    private static JsonObject MoverRow(long id, int zone, int x) => new()
    {
        ["Id"] = id.ToString(CultureInfo.InvariantCulture),
        ["Zone"] = zone,
        ["X"] = x,
    };

    /// <summary>
    /// The client's frames are held on the server while another identity commits to the conflated
    /// table, so they merge; released, the one merged frame must apply like any other: one event
    /// per composed op, and the cache where the server is.
    /// </summary>
    private static async Task ConflationAsync(SuiteContext context)
    {
        const int zone = 500;
        context.Server.CallAsWriter("PutMover", 5001L, zone, 10);
        context.Server.CallAsWriter("PutMover", 5002L, zone, 20);
        await context.ConnectAsync().ConfigureAwait(false);
        await context.SubscribeAsync("Mover", "SELECT * FROM Mover WHERE Zone = :z", Parameters(("z", Tagged.Int64(zone)))).ConfigureAwait(false);
        context.Adapter.TakeEvents();

        ulong last;
        using (DeltaLaneHold.Hold(ConformanceServer.Caller))
        {
            context.Server.CallAsWriter("PutMover", 5001L, zone, 11);
            context.Server.CallAsWriter("PutMover", 5003L, zone, 30);
            context.Server.CallAsWriter("PutMover", 5001L, zone, 12);
            context.Server.CallAsWriter("DeleteMover", 5002L);
            context.Server.CallAsWriter("PutMover", 5004L, zone, 40);
            context.Server.CallAsWriter("PutMover", 5003L, zone, 31);
            last = context.Server.CallAsWriter("DeleteMover", 5004L);
        }

        await context.Adapter.MustAsync("sync", new JsonObject { ["lsn"] = CorpusJson.U64(last) }).ConfigureAwait(false);
        CheckEvents(
            context.Adapter.TakeEvents(),
            [
                Update("Mover", MoverRow(5001, zone, 10), MoverRow(5001, zone, 12)),
                Insert("Mover", MoverRow(5003, zone, 31)),
                Delete("Mover", MoverRow(5002, zone, 20)),
            ],
            ordered: false,
            "Seven commits merged into one frame must raise one event per row's net change, and none for a row inserted and deleted in it");
        await CheckCacheAsync(context, "Mover", [MoverRow(5001, zone, 12), MoverRow(5003, zone, 31)], static row => (string)row["Id"]! is "5001" or "5002" or "5003" or "5004").ConfigureAwait(false);
    }

    /// <summary>
    /// The interpolation buffer over the Mover cache, on a clock the adapter owns: render time is a
    /// delay behind, the sample is the two states around it (or the two newest past a gap, with a
    /// fraction above 1), a new row waits a delay before it shows, and a deleted one shows until
    /// render time reaches its deletion.
    /// </summary>
    private static async Task InterpolationBufferAsync(SuiteContext context)
    {
        const int zone = 600;
        await context.ConnectAsync().ConfigureAwait(false);
        await context.SubscribeAsync("Mover", "SELECT * FROM Mover WHERE Zone = :z", Parameters(("z", Tagged.Int64(zone)))).ConfigureAwait(false);
        await Clock(context, 0).ConfigureAwait(false);
        var buffer = (int)(await context.Adapter.MustAsync("bufferCreate", new JsonObject { ["table"] = "Mover", ["delayMs"] = 100 }).ConfigureAwait(false))["buffer"]!;
        var first = CorpusJson.Hex(MelangeDB.KeyCodec.EncodeInt64(6001).Span);
        var second = CorpusJson.Hex(MelangeDB.KeyCodec.EncodeInt64(6002).Span);

        await context.WriteAndSyncAsync("PutMover", 6001L, zone, 10).ConfigureAwait(false);
        await Clock(context, 50).ConfigureAwait(false);
        await context.WriteAndSyncAsync("PutMover", 6001L, zone, 20).ConfigureAwait(false);
        await Clock(context, 100).ConfigureAwait(false);
        await context.WriteAndSyncAsync("PutMover", 6001L, zone, 30).ConfigureAwait(false);

        await Clock(context, 175).ConfigureAwait(false);
        await ExpectSampleAsync(context, buffer, first, (MoverRow(6001, zone, 20), 50), (MoverRow(6001, zone, 30), 100), 75, 0.5, "Between two states").ConfigureAwait(false);

        await Clock(context, 300).ConfigureAwait(false);
        await ExpectSampleAsync(context, buffer, first, (MoverRow(6001, zone, 20), 50), (MoverRow(6001, zone, 30), 100), 200, 3, "Past the newest state, the two newest").ConfigureAwait(false);

        await context.WriteAndSyncAsync("DeleteMover", 6001L).ConfigureAwait(false);
        await Clock(context, 350).ConfigureAwait(false);
        await ExpectSampleAsync(context, buffer, first, (MoverRow(6001, zone, 20), 50), (MoverRow(6001, zone, 30), 100), 250, 4, "Deleted at 300, still shown at render time 250").ConfigureAwait(false);
        await Clock(context, 400).ConfigureAwait(false);
        await ExpectAbsentAsync(context, buffer, first, "Deleted at 300, gone at render time 300").ConfigureAwait(false);

        await context.WriteAndSyncAsync("PutMover", 6002L, zone, 5).ConfigureAwait(false);
        await Clock(context, 450).ConfigureAwait(false);
        await ExpectAbsentAsync(context, buffer, second, "Inserted at 400, not shown at render time 350").ConfigureAwait(false);
        await Clock(context, 500).ConfigureAwait(false);
        await ExpectSampleAsync(context, buffer, second, (MoverRow(6002, zone, 5), 400), (MoverRow(6002, zone, 5), 400), 400, 0, "One state is both ends").ConfigureAwait(false);
    }

    private static Task Clock(SuiteContext context, double ms) =>
        context.Adapter.MustAsync("bufferClock", new JsonObject { ["ms"] = ms });

    private static async Task ExpectSampleAsync(
        SuiteContext context, int buffer, string key, (JsonObject Row, double At) from, (JsonObject Row, double At) to, double renderTime, double fraction, string what)
    {
        var sample = await context.Adapter.MustAsync("bufferSample", new JsonObject { ["buffer"] = buffer, ["key"] = key }).ConfigureAwait(false);
        var expected = new JsonObject
        {
            ["present"] = true,
            ["from"] = new JsonObject { ["row"] = from.Row, ["at"] = from.At },
            ["to"] = new JsonObject { ["row"] = to.Row, ["at"] = to.At },
            ["renderTime"] = renderTime,
            ["fraction"] = fraction,
        };
        sample.Remove("id");
        sample.Remove("ok");
        CheckSame(expected, Rounded(sample), $"The buffer's sample: {what}");
    }

    private static async Task ExpectAbsentAsync(SuiteContext context, int buffer, string key, string what)
    {
        var sample = await context.Adapter.MustAsync("bufferSample", new JsonObject { ["buffer"] = buffer, ["key"] = key }).ConfigureAwait(false);
        Check(sample["present"]?.GetValue<bool>() == false, $"The buffer's sample: {what}; the client answered {sample.ToJsonString()}.");
    }

    /// <summary>Times and fractions to six places, so two runtimes' doubles compare as the same JSON.</summary>
    private static JsonNode Rounded(JsonNode node) => node switch
    {
        JsonObject obj => new JsonObject(obj.Select(p => KeyValuePair.Create(p.Key, p.Value is null ? null : (JsonNode?)Rounded(p.Value)))),
        JsonArray array => new JsonArray([.. array.Select(n => n is null ? null : Rounded(n))]),
        JsonValue value when value.TryGetValue<double>(out var number) && value.GetValueKind() == System.Text.Json.JsonValueKind.Number =>
            JsonValue.Create(Math.Round(number, 6)),
        _ => node.DeepClone(),
    };
}
