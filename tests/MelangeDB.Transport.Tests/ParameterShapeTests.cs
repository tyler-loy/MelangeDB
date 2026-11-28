using System.Net.Http.Json;
using MelangeDB.Client;
using MelangeDB.Core;
using MelangeDB.Protocol;
using MelangeDB.Server;
using Xunit;

namespace MelangeDB.Transport.Tests;

/// <summary>
/// Subscription parameters outside the client contract's closed set of value shapes (C15.2). 0.4
/// and 0.5 coerced them and logged EventId 1207; 0.6 refuses them, as the 0.4 changelog promised 0.5
/// would, with <c>invalid_args</c> and a message naming the table, the column and the shape it takes.
/// </summary>
public sealed class ParameterShapeTests
{
    private static readonly TableSchema Shapes = BuildSchema();

    [Theory]
    [InlineData("Level", 7L)]
    [InlineData("Level", 7UL)]
    [InlineData("Id", 7UL)]
    [InlineData("Id", 7L)]
    [InlineData("At", 1_700_000_000_000_000L)]
    [InlineData("Name", "Ada")]
    [InlineData("Flag", true)]
    public void A_value_in_the_closed_set_compiles(string column, object value)
    {
        Assert.Null(Refusal(column, value));
    }

    [Fact]
    public void Bytes_and_a_32_byte_identity_are_in_the_closed_set()
    {
        Assert.Null(Refusal("Blob", new byte[] { 1, 2, 3 }));
        Assert.Null(Refusal("Owner", new byte[32]));
    }

    /// <summary>Every coercion C15.3 used to describe, and two more shapes no column of the kind takes.</summary>
    [Theory]
    [InlineData("Level", 7.0, "a float", "a MessagePack integer in the column's range")]
    [InlineData("Level", "7", "a string", "a MessagePack integer in the column's range")]
    [InlineData("Level", true, "a bool", "a MessagePack integer in the column's range")]
    [InlineData("Id", 7.5, "a float", "a non-negative MessagePack integer in the column's range")]
    [InlineData("At", "1700000000000000", "a string", "a MessagePack integer of microseconds since the Unix epoch")]
    [InlineData("Blob", "AQID", "a string", "a MessagePack bin")]
    [InlineData("Name", 7L, "an integer", "a MessagePack str")]
    [InlineData("Flag", 1L, "an integer", "a MessagePack bool")]
    public void Each_shape_outside_the_set_is_refused_naming_table_column_and_shape(string column, object value, string sent, string expected)
    {
        var refusal = Assert.IsType<SubscriptionRejectedException>(Refusal(column, value));

        Assert.Equal(MelangeErrorCodes.InvalidArguments, refusal.Code);
        Assert.Contains("Table 'Shapes'", refusal.Message);
        Assert.Contains($"parameter :p for column '{column}'", refusal.Message);
        Assert.Contains($"is {sent}, but", refusal.Message);
        Assert.Contains($"must be {expected}", refusal.Message);
        Assert.Contains("C15.2", refusal.Message);
    }

    [Fact]
    public void An_identity_is_32_bytes_of_bin_not_hex_and_not_any_other_length()
    {
        var hex = Assert.IsType<SubscriptionRejectedException>(Refusal("Owner", new string('a', 64)));
        Assert.Contains("is a string, but a parameter compared against this column must be a MessagePack bin of exactly 32 bytes", hex.Message);

        var short16 = Assert.IsType<SubscriptionRejectedException>(Refusal("Owner", new byte[16]));
        Assert.Contains("is a bin of 16 bytes", short16.Message);
    }

    [Fact]
    public void Literals_in_the_query_text_are_not_parameters()
    {
        var query = SqlSubsetParser.Parse("SELECT * FROM Shapes WHERE Name = 'Ada'", null) with
        {
            ContractParameters = new Dictionary<string, object?>(),
        };

        Assert.Empty(query.ParameterNames);
        Assert.Null(Compile(query));
    }

    [Fact]
    public void Both_ends_of_a_range_are_checked()
    {
        var parameters = new Dictionary<string, object?> { ["lo"] = 1L, ["hi"] = 9.5 };
        var query = SqlSubsetParser.Parse("SELECT * FROM Shapes WHERE Level BETWEEN :lo AND :hi", parameters) with
        {
            ContractParameters = parameters,
        };

        Assert.Equal(["lo", "hi"], query.ParameterNames);
        var refusal = Assert.IsType<SubscriptionRejectedException>(Compile(query));
        Assert.Contains("parameter :hi", refusal.Message);
    }

    /// <summary>Ad-hoc SQL binds JSON, which has no bin; it is not held to the wire's set and still coerces.</summary>
    [Fact]
    public void A_query_not_from_the_wire_keeps_its_coercion()
    {
        var parameters = new Dictionary<string, object?> { ["p"] = "AQID" };
        var query = SqlSubsetParser.Parse("SELECT * FROM Shapes WHERE Blob = :p", parameters);

        Assert.Null(query.ContractParameters);
        Assert.Null(Compile(query));
    }

    [Fact]
    public async Task Out_of_contract_parameters_are_refused_over_the_wire_and_in_contract_ones_still_deliver()
    {
        await using var host = await TransportTestHost.StartAsync();
        host.Call("SetChunk", 3L, 4L, new byte[] { 1 });
        var player = TestTokens.IdentityOf("parameter-shapes");
        host.Engine.Invoke("Spawn", player, ctx => ctx.Db.Insert(new PlayerState { Id = player, RoomId = 7, Name = "p", X = 0 }));
        await using var client = host.CreateClient();
        await client.ConnectAsync(TestContext.Current.CancellationToken);

        async Task<MelangeSubscriptionException> Refused(string query, object value) =>
            await Assert.ThrowsAsync<MelangeSubscriptionException>(() => client.SubscribeAsync(
                query, new Dictionary<string, object?> { ["p"] = value }, TestContext.Current.CancellationToken));

        var float64 = await Refused("SELECT * FROM Chunk WHERE Id = :p", 3.0);
        Assert.Equal(MelangeErrorCodes.InvalidArguments, float64.Code);
        Assert.Equal(
            "Table 'Chunk': parameter :p for column 'Id' (Int64) is a float, but a parameter compared against this column must be " +
            "a MessagePack integer in the column's range (C15.2 in docs/CLIENT-CONFORMANCE.md). MelangeDB 0.4 and 0.5 coerced this shape; " +
            "0.6 refuses it.",
            float64.Message);

        var decimalString = await Refused("SELECT * FROM Chunk WHERE X = :p", "4");
        Assert.Equal(MelangeErrorCodes.InvalidArguments, decimalString.Code);
        Assert.Contains("'Chunk'", decimalString.Message);
        Assert.Contains("column 'X' (Int64) is a string", decimalString.Message);

        var hex = await Refused("SELECT * FROM PlayerState WHERE Id = :p", Convert.ToHexString(player.ToByteArray()));
        Assert.Equal(MelangeErrorCodes.InvalidArguments, hex.Code);
        Assert.Contains("column 'Id' (Identity) is a string, but a parameter compared against this column must be a MessagePack bin of exactly 32 bytes", hex.Message);

        var shortBin = await Refused("SELECT * FROM PlayerState WHERE Id = :p", new byte[16]);
        Assert.Contains("is a bin of 16 bytes", shortBin.Message);

        var boolean = await Refused("SELECT * FROM PlayerState WHERE RoomId = :p", true);
        Assert.Contains("column 'RoomId' (Int32) is a bool", boolean.Message);

        // Each refusal failed that subscription alone; the connection serves the contract's shapes.
        var chunk = await client.SubscribeAsync(
            "SELECT * FROM Chunk WHERE Id = :p", new Dictionary<string, object?> { ["p"] = 3L }, TestContext.Current.CancellationToken);
        Assert.Single(chunk.Rows);
        var byIdentity = await client.SubscribeAsync(
            "SELECT * FROM PlayerState WHERE Id = :p", new Dictionary<string, object?> { ["p"] = player }, TestContext.Current.CancellationToken);
        Assert.Single(byIdentity.Rows);
        var byRoom = await client.SubscribeAsync(
            "SELECT * FROM PlayerState WHERE RoomId BETWEEN :lo AND :hi",
            new Dictionary<string, object?> { ["lo"] = 6, ["hi"] = 8L },
            TestContext.Current.CancellationToken);
        Assert.Single(byRoom.Rows);
    }

    /// <summary>
    /// An integer of the right shape outside the column kind's range is outside the set too ("in
    /// the kind's range"). It used to escape the subscribe path as an exception, and the subscribe
    /// was never answered; now it is the same subscription-scoped refusal.
    /// </summary>
    [Fact(Timeout = 60_000)]
    public async Task An_integer_outside_the_kind_s_range_is_refused_and_the_connection_lives()
    {
        await using var host = await TransportTestHost.StartAsync();
        host.Call("SetChunk", 3L, 4L, new byte[] { 1 });
        await using var client = host.CreateClient();
        await client.ConnectAsync(TestContext.Current.CancellationToken);

        var refused = await Assert.ThrowsAsync<MelangeSubscriptionException>(() => client.SubscribeAsync(
            "SELECT * FROM PlayerState WHERE RoomId = :p",
            new Dictionary<string, object?> { ["p"] = 1L << 40 },
            TestContext.Current.CancellationToken));
        Assert.Equal(MelangeErrorCodes.InvalidArguments, refused.Code);
        Assert.Contains("RoomId", refused.Message);

        var chunk = await client.SubscribeAsync(
            "SELECT * FROM Chunk WHERE Id = :p", new Dictionary<string, object?> { ["p"] = 3L }, TestContext.Current.CancellationToken);
        Assert.Single(chunk.Rows);
    }

    /// <summary>A re-scope is a Subscribe with a live id: a refused one leaves the subscription on its old range.</summary>
    [Fact]
    public async Task A_refused_rescope_leaves_the_subscription_as_it_was()
    {
        await using var host = await TransportTestHost.StartAsync();
        host.Call("SetChunk", 3L, 4L, new byte[] { 1 });
        await using var raw = new RawSocketClient();
        await raw.ConnectAsync(host.WsUri, TestContext.Current.CancellationToken);

        await raw.SendAsync(
            new SubscribeFrame(1, "SELECT * FROM Chunk WHERE X = :p", new Dictionary<string, object?> { ["p"] = 4L }) { Channel = MelangeChannels.Data },
            TestContext.Current.CancellationToken);
        await raw.ReceiveUntilAsync<SubscriptionAppliedFrame>(TestContext.Current.CancellationToken, static f => f.IsLast);

        await raw.SendAsync(
            new SubscribeFrame(1, "SELECT * FROM Chunk WHERE X = :p", new Dictionary<string, object?> { ["p"] = 9.0 }) { Channel = MelangeChannels.Data },
            TestContext.Current.CancellationToken);
        var error = await raw.ReceiveUntilAsync<ErrorFrame>(TestContext.Current.CancellationToken);
        Assert.Equal((MelangeErrorCodes.InvalidArguments, 1u), (error.Code, error.SubscriptionId));

        // Still on X = 4: a write there arrives as a delta for subscription 1.
        host.Call("SetChunk", 3L, 4L, new byte[] { 2 });
        var update = await raw.ReceiveUntilAsync<TransactionUpdateFrame>(TestContext.Current.CancellationToken);
        Assert.Contains(update.Updates, static u => u.SubscriptionId == 1);
    }

    [Fact]
    public async Task Ad_hoc_sql_still_coerces_its_json_parameters()
    {
        await using var host = await TransportTestHost.StartAsync(new Dictionary<string, string?> { ["MelangeDb:Sql:AdHocEnabled"] = "true" });
        host.Call("SetChunk", 3L, 4L, new byte[] { 1 });
        using var http = host.CreateHttp();

        var response = await http.PostAsJsonAsync(
            "/melange/sql",
            new { query = "SELECT * FROM Chunk WHERE Id = :p", @params = new { p = "3" } },
            TestContext.Current.CancellationToken);

        Assert.True(response.IsSuccessStatusCode, await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
    }

    private static SubscriptionRejectedException? Refusal(string column, object value)
    {
        var parameters = new Dictionary<string, object?> { ["p"] = value };
        var query = SqlSubsetParser.Parse($"SELECT * FROM Shapes WHERE {column} = :p", parameters) with
        {
            ContractParameters = parameters,
        };
        return Compile(query);
    }

    private static SubscriptionRejectedException? Compile(SubscriptionQuery query)
    {
        var registry = new SchemaRegistry([Shapes]);
        try
        {
            ServerSubscription.Compile(MelangeHttpEndpoints.NullSink.Instance, 1, query, registry, new SubscriptionsOptions());
            return null;
        }
        catch (SubscriptionRejectedException refused) when (refused.Code == MelangeErrorCodes.InvalidArguments)
        {
            return refused;
        }
    }

    private static TableSchema BuildSchema()
    {
        ColumnSchema Column(string name, ColumnKind kind, Type type, bool key = false) => new()
        {
            Name = name,
            ClrType = type,
            Kind = kind,
            IsPrimaryKey = key,
            IsIndexed = !key,
            GetValue = static _ => null,
            SetValue = static (_, _) => { },
        };

        return new TableSchema(
            typeof(object),
            "Shapes",
            [
                Column("Id", ColumnKind.UInt64, typeof(ulong), key: true),
                Column("Level", ColumnKind.Int32, typeof(int)),
                Column("At", ColumnKind.Timestamp, typeof(Timestamp)),
                Column("Name", ColumnKind.String, typeof(string)),
                Column("Flag", ColumnKind.Bool, typeof(bool)),
                Column("Blob", ColumnKind.Bytes, typeof(byte[])),
                Column("Owner", ColumnKind.Identity, typeof(Identity)),
            ],
            isPublic: true);
    }
}
