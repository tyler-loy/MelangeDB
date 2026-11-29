using Microsoft.CodeAnalysis;

namespace MelangeDB.CodeGen;

/// <summary>
/// Every diagnostic MelangeDB reports at compile time. Ids are stable public API: MELANGE0001
/// through MELANGE0027, never renumbered, each with a fires-test and a compiles-clean test.
/// </summary>
public static class Diagnostics
{
    private const string Category = "MelangeDB";

    public static readonly DiagnosticDescriptor NoPrimaryKey = new(
        "MELANGE0001",
        "Table must declare exactly one [PrimaryKey] column",
        "Table '{0}' declares {1} [PrimaryKey] column(s); exactly one is required — the primary key is a row's identity",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor AutoIncNotInteger = new(
        "MELANGE0002",
        "[AutoInc] requires a long or ulong column",
        "Table '{0}': [AutoInc] column '{1}' is {2}; AutoInc ids are 64-bit originator-prefixed values and require long or ulong",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor UniqueOnPartitionedTable = new(
        "MELANGE0003",
        "[Unique] on a Partitioned table cannot be enforced across shards",
        "Table '{0}': [Unique] column '{1}' declares a single-writer guarantee, but the table's Placement is Partitioned — " +
        "one writer per shard means no node can see every row (see docs/CLUSTERING.md). Use Placement.Global or Placement.Replicated, or drop [Unique].",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor UnserializableReducerParameter = new(
        "MELANGE0004",
        "Reducer parameter type is not serializable",
        "Reducer '{0}': parameter '{1}' of type {2} cannot be decoded from a client call. " +
        "Supported: bool, integers, floats, string, byte[], Identity, Timestamp, enums, and single-dimension arrays of these.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor AmbientTimeInReducer = new(
        "MELANGE0005",
        "Reducer bodies must read time from ctx.Timestamp",
        "Reducer '{0}' reads {1}; use ctx.Timestamp so the transaction stays deterministic and replayable",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor AmbientRandomInReducer = new(
        "MELANGE0006",
        "Reducer bodies must draw randomness from ctx.Random",
        "Reducer '{0}' constructs a new Random; use ctx.Random, which is seeded per transaction, so the transaction stays deterministic and testable",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor ServerOnlyOnPrivateTable = new(
        "MELANGE0007",
        "[ServerOnly] declares subscription visibility the table does not have",
        "Table '{0}': column '{1}' is [ServerOnly], which masks a column on a subscription-visible table — but the table is not Public, " +
        "so no client ever sees any of it. Mark the table Public = true or remove [ServerOnly].",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor AsyncReducer = new(
        "MELANGE0008",
        "Reducers are synchronous",
        "Reducer '{0}' is async. A reducer body is a synchronous critical section — the transaction commits by one atomic log append, " +
        "and awaiting invites exactly the I/O the design forbids. Do the asynchronous work outside and pass its result in as arguments.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor InvalidReducerSignature = new(
        "MELANGE0009",
        "Reducer signature is invalid",
        "Reducer '{0}' {1}. A reducer is an ordinary instance method: void return, ReducerContext first, then its client-visible parameters.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor IoTypeInReducer = new(
        "MELANGE0010",
        "Reducer bodies must perform no I/O",
        "Reducer '{0}' uses {1}, which performs I/O or blocks. A reducer runs inside the transaction's critical section; " +
        "move the I/O outside the reducer and pass its result in as arguments.",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor UnsupportedColumnType = new(
        "MELANGE0011",
        "Column type is not supported",
        "Table '{0}': column '{1}' has unsupported type {2}. Supported: bool, integers, floats, string, byte[], Identity, Timestamp, enums.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor DuplicateTableName = new(
        "MELANGE0013",
        "Table names must be unique within a compilation",
        "Table '{0}' (struct {1}) collides with another table in this compilation. " +
        "The TableId derives from the table name and generated type names derive from the struct name, so both must be unique; rename one of them.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor KeyColumnNotEncodable = new(
        "MELANGE0012",
        "Column type cannot serve as a key",
        "Table '{0}': column '{1}' of type {2} cannot be a primary key or index — the type has no order-preserving byte encoding",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor ScheduledReducerMissing = new(
        "MELANGE0014",
        "Scheduled table names a reducer that does not exist",
        "Table '{0}' declares Scheduled = \"{1}\", but no reducer named '{1}' exists in this compilation. " +
        "Declare [Reducer] public void {1}(ReducerContext ctx, {0} timer) on a reducer class.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor ScheduledReducerSignature = new(
        "MELANGE0015",
        "Scheduled reducer signature is invalid",
        "Reducer '{0}' {1}",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor ScheduleAtColumnMisplaced = new(
        "MELANGE0016",
        "ScheduleAt column placement is invalid",
        "Table '{0}' {1}",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor ShardByIsPrimaryKey = new(
        "MELANGE0018",
        "ShardBy must not be the primary key",
        "Table '{0}': ShardBy = \"{1}\" names the [PrimaryKey] column. Handoff re-homes a row by rewriting its ShardBy " +
        "column while the stored row key — the encoded primary key — stays fixed, so a primary-key shard column would " +
        "silently diverge from its key on the first transfer. Give the shard id its own column.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor AmbiguousClientEnumName = new(
        "MELANGE0019",
        "Client-visible enums must have unique names",
        "Enum name '{0}' is used by more than one enum on the client-visible surface. The schema manifest carries enums " +
        "by simple name — that is the name the generated client bindings declare — so two public-facing enums cannot share one. Rename one of them.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor InvalidManifest = new(
        "MELANGE0020",
        "Schema manifest is invalid",
        "The schema manifest at '{0}' cannot be read: {1}. Re-export it with `melange schema` (the MelangeDB.Cli tool) from the module build (or its dev server); no bindings were generated.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor MultipleManifests = new(
        "MELANGE0021",
        "One project generates from one schema manifest",
        "This compilation carries several melange-schema.json AdditionalFiles ({0}). The bindings share one MelangeDB.Types namespace and one connection wrapper, so one project binds one module; split consumers of different modules into separate projects.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor ScheduledTablePlacement = new(
        "MELANGE0022",
        "Scheduled tables are always Placement.Local",
        "Table '{0}' declares Scheduled and {1}, which is discarded. A scheduled table holds timer rows and is always " +
        "Placement.Local — and Local is per-shard, not one-per-cluster: a shard node runs one engine per shard it owns, " +
        "and timers are rows in that engine's own log, so one declared timer table is one independent timer set per " +
        "shard, firing on whichever node owns it (docs/CLUSTERING.md). Drop the declaration; seed each shard's rows " +
        "from a [Reducer(ReducerKind.Init)] reducer.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor ScheduledTablePublic = new(
        "MELANGE0032",
        "Scheduled tables cannot be Public",
        "Table '{0}' declares Scheduled and Public. A scheduled table holds timer rows and is always private, so no " +
        "client would ever see it, and a ScheduleAt column is never sent. To let clients see the state the timer " +
        "drives, put it in a public table of its own beside the timer table, created and deleted with the timer row.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor SnapshotReadModifyWrite = new(
        "MELANGE0023",
        "Read-modify-write inside a snapshot-isolated reducer",
        "Reducer '{0}' declares Isolation.Snapshot but updates a '{1}' row it read with Find — a read-modify-write. " +
        "The body runs outside the write lock against a view pinned at one LSN, so a transaction that committed to " +
        "this row after the pin is silently overwritten when the write-back lands; reconcile fixes op shape, never " +
        "op value. Recompute the row from the reducer's own inputs, or leave the reducer Serialized.",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor ArchiveTablePublic = new(
        "MELANGE0024",
        "Archive tables cannot be Public",
        "Table '{0}' is Tier = Archive and Public. An archive table's rows live only in Postgres, so no subscription " +
        "can serve them: subscriptions read the hot store. Drop Public, and read the table's history outside a reducer " +
        "(see docs/road-to-0.3/plan-phase-25.md).",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor UniqueOnArchiveTable = new(
        "MELANGE0025",
        "[Unique] on an archive table cannot be checked",
        "Table '{0}': [Unique] column '{1}' on an archive table. A reducer cannot read an archive table, so a duplicate " +
        "would first be seen by Postgres, after the transaction committed, and would stall the applier. Drop [Unique]; " +
        "keep the values that must be unique in a hot table, where the reducer can check them.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor ArchiveTableDeclaration = new(
        "MELANGE0026",
        "Archive table declares something only a hot table can honour",
        "Table '{0}' is Tier = Archive and declares {1}, which it cannot honour: {2}. Drop the declaration.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor KeepKeysOnNonArchiveTable = new(
        "MELANGE0027",
        "KeepKeys applies only to archive tables",
        "Table '{0}' declares KeepKeys but is {1}. KeepKeys keeps an archive table's keys in the hot store because its " +
        "rows live only in Postgres; a table in the hot store already has its keys there. Drop KeepKeys, or declare " +
        "Tier = StorageTier.Archive.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor ConflateOnUnsubscribableTable = new(
        "MELANGE0033",
        "Conflate on a table no client can subscribe to",
        "Table '{0}' declares Conflate but is {1}. Conflation merges a subscriber's pending updates to a row before they " +
        "are sent, so on a table no client can subscribe to it does nothing. Drop Conflate, or declare Public = true.",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor InvalidProducerSignature = new(
        "MELANGE0028",
        "Producer signature is invalid",
        "Producer '{0}' {1}. A producer is declared T Name(ProducerContext ctx, ...), Task<T>, or ValueTask<T>, as an " +
        "instance method on a non-generic, public-or-internal class.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor UnserializableProducerResult = new(
        "MELANGE0029",
        "Producer result type is not serializable",
        "Producer '{0}': {1} is {2}, which {3}. A result is built from bool, integers, floats, string, byte[], Identity, " +
        "Timestamp, enums, lists and arrays, and records, classes, or structs of those.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor AmbiguousResultTypeName = new(
        "MELANGE0031",
        "Producer result types must have unique client names",
        "Result type name {0} would be declared twice in the client bindings. The schema manifest carries result types by " +
        "simple name, alongside public table row types, enums, and the scalar kind names, so each must be unique. Rename one.",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor DuplicateCallableName = new(
        "MELANGE0030",
        "Producer names must be unique across producers and reducers",
        "Producer '{0}' shares its name with {1}. A client calls a producer or a reducer by name, so one name means one " +
        "callable; rename one with [Producer(Name = ...)] or [Reducer(Name = ...)].",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor UnindexedScanOnPagedTable = new(
        "MELANGE0017",
        "Full scan over a table that is not Resident",
        "Iter() scans every row of table '{0}', which is not declared Resident — on a paging store that is I/O per page, " +
        "not a memory walk. If the table is small, bounded, and scan-heavy, declare Residency.Resident; if this site " +
        "looks up by a column, add [Index] and use Filter; if it only checks existence, use Any(), Count, or First(). " +
        "An operator can also pin it per deployment via MelangeDb:Residency:{0}.",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true);
}
