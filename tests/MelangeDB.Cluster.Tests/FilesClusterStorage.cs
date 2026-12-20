using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using Azure;
using Azure.Identity;
using Azure.Storage.Files.Shares;
using Azure.Storage.Files.Shares.Models;
using MelangeDB.Core;
using MelangeDB.Storage.Azure;
using MelangeDB.Storage.Azure.Tests;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// The share the Azure Files cluster tests use: in memory, or a real one for a run by hand. Set
/// <c>MELANGE_TEST_AZURE_FILES_URI</c> to the account's file endpoint (<c>DefaultAzureCredential</c>,
/// with <see cref="ShareTokenIntent.Backup"/>) or <c>MELANGE_TEST_AZURE_FILES_CONNECTION</c> to a
/// connection string, and <c>MELANGE_TEST_AZURE_FILES_SHARE</c> to an SMB share that exists (default
/// <c>melange-tests</c>). On a real share each cluster data root works under a directory of its own,
/// which is left behind.
/// </summary>
internal static class FilesForClusters
{
    private static readonly ConcurrentDictionary<string, IShareFiles> Fakes = new(StringComparer.Ordinal);

    public static string? Endpoint { get; } =
        Environment.GetEnvironmentVariable("MELANGE_TEST_AZURE_FILES_URI") is { Length: > 0 } uri ? uri : null;

    public static string? ConnectionString { get; } =
        Environment.GetEnvironmentVariable("MELANGE_TEST_AZURE_FILES_CONNECTION") is { Length: > 0 } connection ? connection : null;

    public static string ShareName { get; } =
        Environment.GetEnvironmentVariable("MELANGE_TEST_AZURE_FILES_SHARE") is { Length: > 0 } share ? share : "melange-tests";

    public static bool Real => Endpoint is not null || ConnectionString is not null;

    /// <summary>
    /// <c>Cluster:AzureFiles:SegmentBytes</c> for a test cluster: the smallest on a real share, where every
    /// open shard takes its segments' whole size from the share's capacity; the default in memory.
    /// </summary>
    public static string SegmentBytes => (Real ? AzureFilesShardStorage.MinSegmentBytes : new AzureFilesShardStorageOptions().SegmentBytes)
        .ToString(System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>
    /// Removes what a place left: its directory on a real share, its in-memory share otherwise. Call
    /// once no cluster will be started over the place again. Never fails.
    /// </summary>
    public static void Cleanup(string place)
    {
        if (Real)
            ShareCleanup.DeleteTree(CreateReal(), PrefixFor(place));
        else
            Fakes.TryRemove(place, out _);
    }

    /// <summary>
    /// The share for a place: one in-memory share per place, so that a second cluster over the same
    /// place finds the first one's shards; on a real share a client of its own each call.
    /// </summary>
    public static IShareFiles ShareFor(string place) => Real ? CreateReal() : Fakes.GetOrAdd(place, static _ => new FakeShare());

    /// <summary>The directory a place works under: none in memory, where the share is the place's own.</summary>
    public static string PrefixFor(string place) =>
        Real ? "c" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(place)))[..24] + "-" + RunId : "";

    // A real share outlives a run: the same temporary path in another run is another place.
    private static readonly string RunId = Guid.NewGuid().ToString("N")[..8];

    private static ShareFilesClient CreateReal()
    {
        var options = new ShareClientOptions();
        options.Retry.MaxRetries = 0;
        if (Endpoint is not null)
            options.ShareTokenIntent = ShareTokenIntent.Backup;
        var share = Endpoint is not null
            ? new ShareClient(new Uri($"{Endpoint.TrimEnd('/')}/{ShareName}"), new DefaultAzureCredential(), options)
            : new ShareClient(ConnectionString, ShareName, options);
        return new ShareFilesClient(share);
    }

    /// <summary>Registers the storage over <paramref name="share"/>, as <c>UseAzureFilesShardStorage()</c> does over a real client.</summary>
    public static void Register(MelangeDbBuilder melange, IShareFiles share) =>
        melange.Services.TryAddSingleton<IShardStorage>(provider => new AzureFilesShardStorage(
            provider.GetRequiredService<IOptionsMonitor<MelangeDbOptions>>().CurrentValue.Cluster,
            provider.GetService<ILoggerFactory>(),
            share));

    /// <summary>A storage of the place, outside any host, as a test reads it.</summary>
    public static AzureFilesShardStorage Storage(string place) => new(
        new ClusterOptions
        {
            ShardStorage = ShardStorageKind.AzureFiles,
            AzureFiles = { Share = ShareName, Prefix = PrefixFor(place) },
        },
        null,
        ShareFor(place));
}

/// <summary>
/// Shards on Azure Files (road-to-0.6 phase 40), on an in-memory share unless a real one is configured:
/// every node a working directory of its own, and one share (or directory) for each cluster data root,
/// so that a second cluster over the same root finds the first one's shards. <paramref name="wrap"/>, if
/// given, sees each node's share first, as <see cref="InterceptedShare"/> does.
/// </summary>
internal sealed class FilesClusterStorage(Func<IShareFiles, IShareFiles>? wrap = null) : IClusterStorage
{
    private string _root = "";

    public Task PrepareAsync() => Task.CompletedTask;

    public void Configure(string root, string nodeName, IDictionary<string, string?> settings)
    {
        _root = root;
        settings["MelangeDb:Cluster:ShardStorage"] = "AzureFiles";
        settings["MelangeDb:Cluster:AzureFiles:Share"] = FilesForClusters.ShareName;
        settings["MelangeDb:Cluster:AzureFiles:Prefix"] = FilesForClusters.PrefixFor(root);
        settings["MelangeDb:Cluster:AzureFiles:MinAppendIntervalMs"] = "0";
        settings["MelangeDb:Cluster:AzureFiles:SegmentBytes"] = FilesForClusters.SegmentBytes;
        settings["MelangeDb:Cluster:ShardDataPath"] = Path.Combine(root, "work", nodeName);
    }

    public void Register(MelangeDbBuilder melange)
    {
        var share = FilesForClusters.ShareFor(_root);
        FilesForClusters.Register(melange, wrap is null ? share : wrap(share));
    }

    /// <summary>The fixture that owns the root is done with it, and no cluster starts over it again.</summary>
    public void Cleanup(string root) => FilesForClusters.Cleanup(root);
}

/// <summary>
/// A share seen through one node: every call to it passes <see cref="Before"/> first, which may throw
/// as the service or the network would. What an HTTP pipeline policy does for the blob tests.
/// </summary>
internal sealed class InterceptedShare(IShareFiles inner, Action<string, string, string?> before) : IShareFiles
{
    /// <summary>Told of every call: its name, its path, and a rename's destination.</summary>
    public Action<string, string, string?> Before { get; } = before;

    public string ShareName => inner.ShareName;

    public ShareProtocols? GetProtocol(CancellationToken ct) => Call("share", "", null, () => inner.GetProtocol(ct));

    public void CreateDirectory(string path, CancellationToken ct) => Call("mkdir", path, null, () => inner.CreateDirectory(path, ct));

    public void DeleteDirectory(string path, CancellationToken ct) => Call("rmdir", path, null, () => inner.DeleteDirectory(path, ct));

    public IReadOnlyList<ShareEntry> List(string directory, CancellationToken ct) => Call("list", directory, null, () => inner.List(directory, ct));

    public void CreateFile(string path, long size, CancellationToken ct) => Call("create", path, null, () => inner.CreateFile(path, size, ct));

    public void Rename(string source, string destination, CancellationToken ct) =>
        Call("rename", source, destination, () => inner.Rename(source, destination, ct));

    public void Write(string path, long offset, ReadOnlyMemory<byte> data, string? leaseId, CancellationToken ct) =>
        Call("write", path, null, () => inner.Write(path, offset, data, leaseId, ct));

    public void Resize(string path, long size, string leaseId, CancellationToken ct) => Call("resize", path, null, () => inner.Resize(path, size, leaseId, ct));

    public byte[] Read(string path, long offset, int length, CancellationToken ct) => Call("read", path, null, () => inner.Read(path, offset, length, ct));

    public byte[] ReadAll(string path, CancellationToken ct) => Call("read", path, null, () => inner.ReadAll(path, ct));

    public long GetSize(string path, CancellationToken ct) => Call("read", path, null, () => inner.GetSize(path, ct));

    public void Delete(string path, string? leaseId, CancellationToken ct) => Call("delete", path, null, () => inner.Delete(path, leaseId, ct));

    public void AcquireLease(string path, string leaseId, CancellationToken ct) => Call("lease", path, null, () => inner.AcquireLease(path, leaseId, ct));

    public void BreakLease(string path, CancellationToken ct) => Call("lease", path, null, () => inner.BreakLease(path, ct));

    public void ReleaseLease(string path, string leaseId, CancellationToken ct) => Call("lease", path, null, () => inner.ReleaseLease(path, leaseId, ct));

    private void Call(string call, string path, string? destination, Action request)
    {
        Before(call, path, destination);
        request();
    }

    private T Call<T>(string call, string path, string? destination, Func<T> request)
    {
        Before(call, path, destination);
        return request();
    }

    /// <summary>What a refusal for good looks like, as for a credential the service does not accept.</summary>
    public static RequestFailedException Refusal() => new(403, "Not authorized (injected).", "AuthorizationFailure", null);
}
