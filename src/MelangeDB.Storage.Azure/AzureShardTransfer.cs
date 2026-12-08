namespace MelangeDB.Storage.Azure;

/// <summary>
/// One shard a push or pull moved: <see cref="AzureBlobShardStorage.Push"/>, <see cref="AzureBlobShardStorage.Pull"/>,
/// <see cref="AzureFilesShardStorage.Push"/> or <see cref="AzureFilesShardStorage.Pull"/>. Beta.
/// </summary>
/// <param name="Shard">The shard key.</param>
/// <param name="Term">The ownership term the shard was last opened under: the next owner opens it under this term or a later one.</param>
/// <param name="HeadLsn">The last LSN of its log.</param>
/// <param name="Originator">Its recorded AutoInc originator, or null when it records none.</param>
/// <param name="Bytes">What was transferred for it.</param>
/// <param name="AlreadyThere">For a push run again: the shard was already in the storage from the run that did not finish.</param>
public sealed record AzureShardTransfer(ulong Shard, long Term, ulong HeadLsn, ushort? Originator, long Bytes, bool AlreadyThere = false);

/// <summary>What <see cref="AzureBlobShardStorage.Push"/> or <see cref="AzureFilesShardStorage.Push"/> wrote. Beta.</summary>
/// <param name="Identity">The storage's identity (<c>{Prefix}/cluster.id</c>), which every node configured for it reads.</param>
/// <param name="Shards">The shards now in the storage, in ascending order.</param>
/// <param name="Skipped">Shard directories with no log, which were left out.</param>
public sealed record AzureShardPushSummary(string Identity, IReadOnlyList<AzureShardTransfer> Shards, IReadOnlyList<string> Skipped);

/// <summary>What <see cref="AzureBlobShardStorage.Pull"/> or <see cref="AzureFilesShardStorage.Pull"/> wrote. Beta.</summary>
/// <param name="Shards">The shards written, in ascending order.</param>
/// <param name="LeftOut">Shards deleted while the pull ran, which were left out.</param>
public sealed record AzureShardPullSummary(IReadOnlyList<AzureShardTransfer> Shards, IReadOnlyList<ulong> LeftOut);

/// <summary>What a push writes as <c>{Prefix}/push.json</c> while it runs, the same in both storage kinds.</summary>
internal sealed record PushMarker(string Push, List<ulong> Shards, DateTimeOffset Started);
