using MelangeDB.Core;
using MelangeDB.Protocol;

namespace MelangeDB.Server;

/// <summary>
/// The client contract's closed set of subscription parameter shapes (C15.2), held to every
/// parameter a <c>Subscribe</c> or <c>Resume</c> frame binds. 0.4 and 0.5 coerced wider shapes (a
/// float rounded into an integer column, a decimal string read as an integer, base64 read as
/// bytes, hex read as an identity) and logged a warning; 0.6 refuses them, as the 0.4 changelog
/// said 0.5 would.
/// </summary>
internal static class ParameterShapes
{
    /// <summary>
    /// Refuses, with <see cref="MelangeErrorCodes.InvalidArguments"/>, the first parameter the query
    /// bound whose value is outside the closed set for <paramref name="column"/>. Does nothing for
    /// a query whose operands are not held to the contract (ad-hoc SQL binds JSON, which has no
    /// <c>bin</c>), and for literals in the query text, which are not parameters. A null value is
    /// left for the operand encoder, which refuses it as <c>parse</c> (C15.2).
    /// </summary>
    public static void Require(TableSchema schema, ColumnSchema column, SubscriptionQuery query)
    {
        if (query.ContractParameters is not { } parameters || query.ParameterNames.Count == 0)
            return;

        foreach (var name in query.ParameterNames)
        {
            if (!parameters.TryGetValue(name, out var value) || value is null || InClosedSet(column.Kind, value))
                continue;
            throw new SubscriptionRejectedException(
                MelangeErrorCodes.InvalidArguments,
                $"Table '{schema.Name}': parameter :{name} for column '{column.Name}' ({column.Kind}) is {ShapeOf(value)}, " +
                $"but a parameter compared against this column must be {ExpectedShape(column.Kind)} " +
                "(C15.2 in docs/CLIENT-CONFORMANCE.md). MelangeDB 0.4 and 0.5 coerced this shape; 0.6 refuses it.");
        }
    }

    internal static bool InClosedSet(ColumnKind kind, object value) => kind switch
    {
        ColumnKind.Bool => value is bool,
        ColumnKind.Int8 or ColumnKind.Int16 or ColumnKind.Int32 or ColumnKind.Int64
            or ColumnKind.UInt8 or ColumnKind.UInt16 or ColumnKind.UInt32 or ColumnKind.UInt64
            or ColumnKind.Timestamp => value is long or ulong,
        ColumnKind.String => value is string,
        ColumnKind.Bytes => value is byte[],
        ColumnKind.Identity => value is byte[] { Length: 32 },

        // Floats and ScheduleAt cannot be indexed, so no predicate compares against them; the
        // compiler refuses those queries on its own terms.
        _ => true,
    };

    /// <summary>What C15.2 says a parameter compared against <paramref name="kind"/> is.</summary>
    internal static string ExpectedShape(ColumnKind kind) => kind switch
    {
        ColumnKind.Bool => "a MessagePack bool",
        ColumnKind.Int8 or ColumnKind.Int16 or ColumnKind.Int32 or ColumnKind.Int64 => "a MessagePack integer in the column's range",
        ColumnKind.UInt8 or ColumnKind.UInt16 or ColumnKind.UInt32 or ColumnKind.UInt64 => "a non-negative MessagePack integer in the column's range",
        ColumnKind.Timestamp => "a MessagePack integer of microseconds since the Unix epoch",
        ColumnKind.String => "a MessagePack str",
        ColumnKind.Bytes => "a MessagePack bin",
        ColumnKind.Identity => "a MessagePack bin of exactly 32 bytes",
        _ => "a value of the column's own shape",
    };

    internal static string ShapeOf(object value) => value switch
    {
        bool => "a bool",
        long or ulong => "an integer",
        float or double => "a float",
        string => "a string",
        byte[] bytes => $"a bin of {bytes.Length} bytes",
        _ => $"a {value.GetType().Name}",
    };
}
