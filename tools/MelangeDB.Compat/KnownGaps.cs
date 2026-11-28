namespace MelangeDB.Compat;

/// <summary>
/// What an earlier release is known to get wrong in a mixed cluster, and that the changelog's
/// Upgrading section tells operators to work around (road-to-0.6 phase 35, decision 3: the window
/// shrinks for that release only). The suite reports such a check as "known" rather than failing
/// it, but only in exactly the configuration the gap describes, so the same check still fails
/// anywhere else. A gap is removed once no release it applies to is in Versions.props.
/// </summary>
internal static class KnownGaps
{
    /// <summary>
    /// Releases up to 0.5.3 do not subscribe to the hub's Replicated stream again on a new hub link,
    /// so a node that keeps its shards open across a hub restart stops receiving Replicated writes
    /// until its shard set next changes. Fixed in the build after 0.5.3 (ShardNodeRuntime resets its
    /// subscription mark on every new link); found by this suite.
    /// </summary>
    public static bool StaleReplicatedAfterHubRestart(string release) => Version.Parse(release) <= new Version(0, 5, 3);

    public const string StaleReplicatedAfterHubRestartText =
        "a node of 0.5.3 or earlier does not re-subscribe to Replicated tables after a hub restart, until its shard set changes " +
        "(CHANGELOG [Unreleased], Upgrading)";
}
