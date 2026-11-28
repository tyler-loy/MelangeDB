namespace MelangeDB;

/// <summary>Which storage engine holds a table.</summary>
public enum StorageTier
{
    /// <summary>The in-process log-structured store holding world state. The default.</summary>
    Hot,

    /// <summary>
    /// A hot table with a relational backplane: rows live in the hot store, where reducers read and
    /// write them, and the Postgres applier projects a copy for SQL access. The copy is eventually
    /// consistent with the log by design and can always be rebuilt from it. Requires
    /// <c>AddPostgres(...)</c> for the copy to exist; without it the table is an ordinary hot table.
    /// </summary>
    HotWithRelationalBackplane = 1,

    /// <summary>The 0.2 name for <see cref="HotWithRelationalBackplane"/>; same value, same behaviour.</summary>
    [Obsolete("Renamed to StorageTier.HotWithRelationalBackplane in 0.3: rows live in the hot store and Postgres " +
        "holds a copy. Nothing on disk changes. See docs/MIGRATION.md.", error: true)]
    Relational = 1,

    /// <summary>
    /// Postgres only. Rows ride the commit log like any write and the Postgres applier projects
    /// them, but they never occupy the hot store, a snapshot, or a backup archive — once the log
    /// truncates past a row, Postgres holds the only copy. Reducers can append (<c>Insert</c>) and
    /// delete by key, and cannot read: a reducer body does no I/O. For unbounded history — a wallet
    /// ledger, a trade log — whose recent rows stay in a hot table. Requires <c>AddPostgres(...)</c>.
    /// See docs/road-to-0.3/plan-phase-25.md.
    /// </summary>
    Archive = 2,
}

/// <summary>Whether a table must stay wholly in memory.</summary>
public enum Residency
{
    /// <summary>The table may spill to disk; memory is bounded by working set. The default.</summary>
    Paged,

    /// <summary>The table is pinned wholly in memory. Opt-in, a declared and bounded commitment.</summary>
    Resident,

    /// <summary>Resident while under a configured size threshold, paged beyond it.</summary>
    Auto,
}

/// <summary>Which node in a cluster holds a table. Ignored entirely by single-node deployments.</summary>
public enum Placement
{
    /// <summary>Rows split across shard nodes by shard key. One writer per shard, many readers.</summary>
    Partitioned,

    /// <summary>A full copy on every node, written only by the hub.</summary>
    Replicated,

    /// <summary>The table lives on the hub only.</summary>
    Global,

    /// <summary>The table lives on one node and never leaves it.</summary>
    Local,
}

/// <summary>
/// Declares a <c>partial struct</c> as a MelangeDB table. <see cref="Tier"/>, <see cref="Placement"/>,
/// and <see cref="Residency"/> are three independent axes; conflating any two is a design error.
/// </summary>
[AttributeUsage(AttributeTargets.Struct)]
public sealed class TableAttribute : Attribute
{
    /// <summary>The table name; defaults to the struct name.</summary>
    public string? Name { get; set; }

    /// <summary>
    /// Whether this table may sync to clients at all, subject to policies. Private by default:
    /// a private table is server-internal and no subscription may name it.
    /// </summary>
    public bool Public { get; set; }

    public StorageTier Tier { get; set; } = StorageTier.Hot;

    public Residency Residency { get; set; } = Residency.Paged;

    public Placement Placement { get; set; } = Placement.Partitioned;

    /// <summary>
    /// The column the shard strategy derives this table's shard key from. Never the primary key
    /// (compile error MELANGE0018): handoff re-homes a row by rewriting this column while the
    /// row's stored key stays fixed, so the shard id must be its own column.
    /// </summary>
    public string? ShardBy { get; set; }

    /// <summary>
    /// Names the reducer this table's timer rows fire. Declaring it makes rows of this table
    /// scheduling data, not client data: the table must carry exactly one <see cref="ScheduleAt"/>
    /// column, is implicitly private, and is always <see cref="Placement.Local"/> — declaring any
    /// other <see cref="Placement"/> alongside <c>Scheduled</c> is compile error MELANGE0022.
    /// <para>
    /// <c>Local</c> <em>is</em> the per-shard partitioning docs/CLUSTERING.md describes, because a
    /// shard node runs one engine per shard it owns and timers are rows in that engine's own log:
    /// node-local on a per-shard engine means shard-local, so one declared timer table becomes one
    /// independent set of timers per shard, firing on whichever node owns it. Seed those rows from
    /// a <see cref="ReducerKind.Init"/> reducer — a shard created on first visit starts empty, and
    /// nothing else can reach into its engine to give it timers.
    /// </para>
    /// The named reducer's signature is <c>void Name(ReducerContext ctx, ThisTable timer)</c>, and
    /// it is not client-callable.
    /// </summary>
    public string? Scheduled { get; set; }

    /// <summary>
    /// For an <see cref="StorageTier.Archive"/> table only: keep a key-only set in the hot store,
    /// one key per archived row and no payload. The generated accessor then offers
    /// <c>Contains(key)</c> — so a reducer can ask whether a key was ever archived, which an
    /// idempotency check needs — and an insert refuses a duplicate key before commit instead of
    /// it being dead-lettered in Postgres after. The cost is the key set itself, which grows with
    /// history at the size of a key. Off by default. Must be declared when the table is first
    /// created: turning it on later would start the set without the keys already archived, so boot
    /// refuses it. Declaring it on any other tier is compile error MELANGE0027.
    /// </summary>
    public bool KeepKeys { get; set; }

    /// <summary>
    /// Conflate this table's deltas (road-to-0.6 phase 37), for position-like tables whose rows
    /// change many times a second and whose viewers need only each row's newest state. A
    /// subscriber's pending updates to one row then merge before they are sent: a client that is
    /// behind receives one frame showing every row as of that frame's LSN, with insert then update
    /// arriving as an insert, update then delete as a delete, and insert then delete as nothing,
    /// instead of one frame per commit. A client that keeps up sees no difference, and a client's
    /// own commits are never merged. Tables that do not declare it keep one frame per commit.
    /// The schema manifest and the generated bindings say which tables conflate. Only meaningful on
    /// a <see cref="Public"/> table: elsewhere it is warning MELANGE0033 and ignored.
    /// </summary>
    public bool Conflate { get; set; }
}
