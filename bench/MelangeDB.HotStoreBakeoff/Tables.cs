using System.Reflection;
using MelangeDB.Core;

namespace MelangeDB.HotStoreBakeoff;

// Rows the bake-off drives through the store. Declared here so the source generator emits their
// codecs: the store decodes rows to maintain secondary indexes and to split out-of-line payloads,
// and the generated codec is the one the server runs.
#pragma warning disable CS0649

/// <summary>A game entity: the update-heavy shape (positions change every tick), with an indexed chunk.</summary>
[Table]
internal struct Entity
{
    [PrimaryKey]
    public ulong Id;

    [Index]
    public int ChunkId;

    public float X;
    public float Y;
    public float Z;
    public int Health;
    public string Name;
}

/// <summary>A terrain chunk: one large bytes column, which the store keeps out of line (the blob space).</summary>
[Table]
internal struct Terrain
{
    [PrimaryKey]
    public ulong Id;

    public byte[] Data;
}

/// <summary>A row keyed by a long string, for <c>--long-key-bytes</c> (#307): the key is what is under test.</summary>
[Table]
internal struct Keyed
{
    [PrimaryKey]
    public string Key;

    public int Version;

    public long Value;
}

#pragma warning restore CS0649

internal static class BakeoffSchema
{
    /// <summary>
    /// The registry of the given tables only, so each store holds exactly the tables its phases use:
    /// the main phases' store is the same with or without the long-key table.
    /// </summary>
    public static SchemaRegistry Load(params Type[] tables)
    {
        var attribute = typeof(BakeoffSchema).Assembly.GetCustomAttribute<MelangeGeneratedModelAttribute>()
            ?? throw new InvalidOperationException("No generated model: the CodeGen analyzer reference is missing.");
        return new SchemaRegistry(((IMelangeModel)Activator.CreateInstance(attribute.ModelType)!).Tables()
            .Where(table => tables.Contains(table.RowType)));
    }
}
